import json
import os
import unittest

from app.main import run
from app.pubsub import load_jsonl
from app.warehouse import Warehouse, WarehouseUnavailable
from app.worker import Worker

HERE = os.path.dirname(os.path.abspath(__file__))
SPANNER = os.path.join(HERE, "..", "data", "spanner_orders_2026-10-27.jsonl")


class FakeMessage:
    def __init__(self, message_id, change):
        self.message_id = message_id
        self.data = json.dumps(change).encode()
        self.acked = self.nacked = False

    def ack(self):
        self.acked = True

    def nack(self):
        self.nacked = True


class FlakyWarehouse(Warehouse):
    """A warehouse that answers 503 on chosen upcoming writes, like BigQuery being briefly unavailable.

    fail(0) fails the next write, fail(1) lets one write through and fails the one after, and so on.
    """

    def __init__(self):
        super().__init__(":memory:", fail_every=0)
        self._plan = []  # upcoming writes: True means that write fails

    def fail(self, skip=0):
        self._plan = [False] * skip + [True]

    def write(self, sql, params=()):
        if self._plan and self._plan.pop(0):
            raise WarehouseUnavailable("503 Service Unavailable (test)")
        return super().write(sql, params)


def change(order_id, mod_type, commit_ts, status=None, amount_cents=2450):
    data = {} if mod_type == "DELETE" else {"customer_id": "C-001", "status": status, "amount_cents": amount_cents}
    return {"order_id": order_id, "mod_type": mod_type, "commit_ts": commit_ts, "data": data}


class WorkerTest(unittest.TestCase):
    def setUp(self):
        self.warehouse = Warehouse(":memory:", fail_every=0)
        self.worker = Worker(self.warehouse)

    def deliver(self, message_id, body):
        message = FakeMessage(message_id, body)
        self.worker.handle(message)
        return message

    def orders(self):
        return self.warehouse.query("SELECT order_id, status, amount_cents FROM orders ORDER BY order_id")

    def test_insert_creates_the_order(self):
        message = self.deliver("m-1", change("O-1", "INSERT", "2026-10-27T08:00:00.000000Z", "CREATED"))
        self.assertTrue(message.acked)
        self.assertEqual(self.orders(), [("O-1", "CREATED", 2450)])

    def test_updates_change_the_status(self):
        self.deliver("m-1", change("O-1", "INSERT", "2026-10-27T08:00:00.000000Z", "CREATED"))
        self.deliver("m-2", change("O-1", "UPDATE", "2026-10-27T08:01:00.000000Z", "PAID"))
        self.deliver("m-3", change("O-1", "UPDATE", "2026-10-27T08:05:00.000000Z", "SHIPPED"))
        self.assertEqual(self.orders(), [("O-1", "SHIPPED", 2450)])

    def test_orders_are_kept_apart(self):
        self.deliver("m-1", change("O-1", "INSERT", "2026-10-27T08:00:00.000000Z", "CREATED"))
        self.deliver("m-2", change("O-2", "INSERT", "2026-10-27T08:00:01.000000Z", "CREATED", 999))
        self.deliver("m-3", change("O-2", "UPDATE", "2026-10-27T08:02:00.000000Z", "PAID", 999))
        self.assertEqual(self.orders(), [("O-1", "CREATED", 2450), ("O-2", "PAID", 999)])


T1, T2, T3, T4 = (f"2026-10-27T08:0{m}:00.000000Z" for m in range(1, 5))


class DeliveryTest(unittest.TestCase):
    """Pub/Sub delivers at least once, in no guaranteed order, to several instances, and BigQuery can fail."""

    def setUp(self):
        self.warehouse = FlakyWarehouse()
        self.workers = [Worker(self.warehouse, "instance-1"), Worker(self.warehouse, "instance-2")]

    def deliver(self, message_id, body, worker=0):
        message = FakeMessage(message_id, body)
        self.workers[worker].handle(message)
        return message

    def orders(self):
        return self.warehouse.query("SELECT order_id, status, commit_ts FROM orders ORDER BY order_id")

    # 1. Each order appears exactly once.
    def test_same_message_twice_on_one_instance_gives_one_row(self):
        body = change("O-1", "INSERT", T1, "CREATED")
        self.assertTrue(self.deliver("m-1", body).acked)
        self.assertTrue(self.deliver("m-1", body).acked)
        self.assertEqual(self.orders(), [("O-1", "CREATED", T1)])

    def test_same_message_on_two_instances_gives_one_row(self):
        body = change("O-1", "INSERT", T1, "CREATED")
        self.assertTrue(self.deliver("m-1", body, worker=0).acked)
        self.assertTrue(self.deliver("m-1", body, worker=1).acked)
        self.assertEqual(self.orders(), [("O-1", "CREATED", T1)])

    # 2. Each row shows the latest change.
    def test_older_update_arriving_late_does_not_overwrite(self):
        self.deliver("m-1", change("O-1", "INSERT", T1, "CREATED"))
        self.deliver("m-3", change("O-1", "UPDATE", T3, "SHIPPED"))
        self.assertTrue(self.deliver("m-2", change("O-1", "UPDATE", T2, "PAID")).acked)
        self.assertEqual(self.orders(), [("O-1", "SHIPPED", T3)])

    def test_update_arriving_before_its_insert(self):
        self.deliver("m-2", change("O-1", "UPDATE", T2, "PAID"))
        self.deliver("m-1", change("O-1", "INSERT", T1, "CREATED"), worker=1)
        self.assertEqual(self.orders(), [("O-1", "PAID", T2)])

    def test_repeated_old_message_after_newer_ones(self):
        self.deliver("m-1", change("O-1", "INSERT", T1, "CREATED"))
        self.deliver("m-2", change("O-1", "UPDATE", T2, "PAID"))
        self.deliver("m-1", change("O-1", "INSERT", T1, "CREATED"), worker=1)
        self.assertEqual(self.orders(), [("O-1", "PAID", T2)])

    # 3. No change is lost when BigQuery is briefly unavailable.
    def test_failed_write_is_nacked_not_acked(self):
        self.warehouse.fail()
        message = self.deliver("m-1", change("O-1", "INSERT", T1, "CREATED"))
        self.assertTrue(message.nacked)
        self.assertFalse(message.acked)

    def test_failed_write_is_loaded_on_redelivery_to_the_same_instance(self):
        body = change("O-1", "INSERT", T1, "CREATED")
        self.warehouse.fail()
        self.assertTrue(self.deliver("m-1", body).nacked)
        self.assertTrue(self.deliver("m-1", body).acked)
        self.assertEqual(self.orders(), [("O-1", "CREATED", T1)])

    def test_failure_halfway_through_a_change_is_safe_to_retry(self):
        for skip in range(2):  # fail the first write of the change, then (in a fresh order) the second one
            with self.subTest(failing_write=skip + 1):
                self.warehouse.reset()
                self.workers = [Worker(self.warehouse, "instance-1"), Worker(self.warehouse, "instance-2")]
                self.deliver("m-1", change("O-1", "INSERT", T1, "CREATED"))
                body = change("O-1", "UPDATE", T2, "PAID")
                self.warehouse.fail(skip)
                self.assertTrue(self.deliver("m-2", body).nacked)
                self.assertTrue(self.deliver("m-2", body, worker=1).acked)
                self.assertEqual(self.orders(), [("O-1", "PAID", T2)])

    # 4. Deleted orders are not in the table.
    def test_delete_removes_the_order(self):
        self.deliver("m-1", change("O-1", "INSERT", T1, "CREATED"))
        self.deliver("m-2", change("O-2", "INSERT", T1, "CREATED"))
        self.assertTrue(self.deliver("m-3", change("O-1", "DELETE", T2)).acked)
        self.assertEqual(self.orders(), [("O-2", "CREATED", T1)])

    def test_older_changes_arriving_after_the_delete_do_not_bring_it_back(self):
        self.deliver("m-1", change("O-1", "INSERT", T1, "CREATED"))
        self.deliver("m-4", change("O-1", "DELETE", T4))
        self.deliver("m-3", change("O-1", "UPDATE", T3, "SHIPPED"), worker=1)
        self.deliver("m-1", change("O-1", "INSERT", T1, "CREATED"), worker=1)
        self.assertEqual(self.orders(), [])

    def test_delete_arriving_before_the_insert(self):
        self.deliver("m-2", change("O-1", "DELETE", T2))
        self.deliver("m-1", change("O-1", "INSERT", T1, "CREATED"), worker=1)
        self.assertEqual(self.orders(), [])

    def test_failed_delete_is_retried(self):
        self.deliver("m-1", change("O-1", "INSERT", T1, "CREATED"))
        self.warehouse.fail(1)  # the delete is recorded, then removing the row fails
        self.assertTrue(self.deliver("m-2", change("O-1", "DELETE", T2)).nacked)
        self.assertEqual(len(self.orders()), 1)
        self.assertTrue(self.deliver("m-2", change("O-1", "DELETE", T2), worker=1).acked)
        self.assertEqual(self.orders(), [])


class ReplayTest(unittest.TestCase):
    """Replaying 2026-10-27 through the local Pub/Sub must end up exactly like Spanner's export."""

    def test_replay_matches_spanner(self):
        warehouse, subscription = run(db=":memory:")
        rows = warehouse.query("SELECT order_id, customer_id, status, amount_cents, commit_ts FROM orders")
        expected = [(o["order_id"], o["customer_id"], o["status"], o["amount_cents"], o["commit_ts"])
                    for o in load_jsonl(SPANNER)]
        self.assertGreater(subscription.stats["nacked"], 0)  # the replay did hit 503s
        self.assertEqual(sorted(rows), sorted(expected))


if __name__ == "__main__":
    unittest.main()
