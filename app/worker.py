"""The order-sync worker: receives order changes from Pub/Sub and loads them into the `orders` table.

In production each instance of this service runs on Cloud Run and Pub/Sub pushes messages to it.
"""
import logging

from app.changes import parse
from app.warehouse import WarehouseUnavailable

log = logging.getLogger("order_sync")


class Worker:
    def __init__(self, warehouse, name="instance-1"):
        self.warehouse = warehouse
        self.name = name
        self._seen = set()  # message ids this instance already handled

    def handle(self, message):
        if message.message_id in self._seen:  # this instance already loaded it: just confirm again
            message.ack()
            return

        change = parse(message.data)
        try:
            self.load(change)
        except WarehouseUnavailable as error:
            # The write did not happen: ask Pub/Sub to deliver the message again instead of dropping it.
            log.warning("%s: BigQuery unavailable, retrying %s later (%s)", self.name, change.order_id, error)
            message.nack()
            return

        # Only now is the work done: remember it and acknowledge.
        self._seen.add(message.message_id)
        message.ack()

    def load(self, change):
        if change.mod_type == "DELETE":
            self.delete(change)
            return
        d = change.data
        row = (change.order_id, d.get("customer_id"), d.get("status"), d.get("amount_cents"), change.commit_ts)
        # Changes can arrive late or out of order, so a write only lands if it is newer than what is stored.
        # Create the row if the order is not there yet (an UPDATE may arrive before its INSERT)
        # and was not deleted by a newer change...
        self.warehouse.write(
            "INSERT INTO orders (order_id, customer_id, status, amount_cents, commit_ts) "
            "SELECT ?, ?, ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM orders WHERE order_id = ?) "
            "AND NOT EXISTS (SELECT 1 FROM deleted_orders WHERE order_id = ? AND commit_ts >= ?)",
            row + (change.order_id, change.order_id, change.commit_ts))
        # ...otherwise overwrite it only when this change has a newer commit_ts.
        self.warehouse.write(
            "UPDATE orders SET customer_id = ?, status = ?, amount_cents = ?, commit_ts = ? "
            "WHERE order_id = ? AND commit_ts < ?",
            row[1:] + (change.order_id, change.commit_ts))

    def delete(self, change):
        # Remember the delete first, so an older INSERT/UPDATE arriving later cannot bring the order back...
        self.warehouse.write(
            "INSERT INTO deleted_orders (order_id, commit_ts) SELECT ?, ? "
            "WHERE NOT EXISTS (SELECT 1 FROM deleted_orders WHERE order_id = ? AND commit_ts >= ?)",
            (change.order_id, change.commit_ts, change.order_id, change.commit_ts))
        # ...then remove the order, unless the stored row is newer than the delete.
        self.warehouse.write(
            "DELETE FROM orders WHERE order_id = ? AND commit_ts < ?",
            (change.order_id, change.commit_ts))