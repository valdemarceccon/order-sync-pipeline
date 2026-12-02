"""Compare the `orders` table with Spanner's export and repair it from the day's change history.

    python -m app.reconcile

It lists every difference between `orders` and data/spanner_orders_2026-10-27.jsonl:

- missing:    in Spanner, not in `orders`
- extra:      in `orders`, not in Spanner
- duplicated: more than one row for the same order
- outdated:   a row that does not match Spanner

To repair them it loads data/changes_2026-10-27.jsonl into its own table, `reconcile_changes` (rebuilt on
every run, nothing else uses it), and rebuilds every order with a difference from it: the order's latest
change (newest commit_ts) gives its row, or no row if that change is a DELETE. A repair is only written when
the rebuilt result matches Spanner, so the table is never "fixed" with data the change history cannot back
up; those orders are listed as not repaired.

Exits with 1 if any difference was found (even if it was repaired), 0 if `orders` already matched Spanner.
"""
import os
import sys

from app.changes import parse
from app.pubsub import load_jsonl
from app.warehouse import Warehouse, WarehouseUnavailable

HERE = os.path.dirname(os.path.abspath(__file__))
SPANNER = os.path.join(HERE, "..", "data", "spanner_orders_2026-10-27.jsonl")
CHANGES = os.path.join(HERE, "..", "data", "changes_2026-10-27.jsonl")
COLUMNS = ("order_id", "customer_id", "status", "amount_cents", "commit_ts")
RETRIES = 5

CHANGES_TABLE = """
CREATE TABLE reconcile_changes (
    order_id     TEXT NOT NULL,
    mod_type     TEXT NOT NULL,
    customer_id  TEXT,
    status       TEXT,
    amount_cents INTEGER,
    commit_ts    TEXT NOT NULL
)
"""
# Each order's latest change; commit_ts strings sort the same way as the times they encode.
LATEST_CHANGES = """
SELECT c.order_id, c.mod_type, c.customer_id, c.status, c.amount_cents, c.commit_ts
FROM reconcile_changes c
WHERE c.commit_ts = (SELECT MAX(commit_ts) FROM reconcile_changes WHERE order_id = c.order_id)
"""
DELETED = object()  # the order's latest change is a DELETE: it must have no row


def load_spanner(path=SPANNER):
    return {o["order_id"]: tuple(o[c] for c in COLUMNS) for o in load_jsonl(path)}


def load_changes(warehouse, path=CHANGES):
    """(Re)create `reconcile_changes` with every change of the day."""
    with open(path, "rb") as f:
        changes = [parse(line) for line in f if line.strip()]
    rows = [(c.order_id, c.mod_type, c.data.get("customer_id"), c.data.get("status"),
             c.data.get("amount_cents"), c.commit_ts) for c in changes]
    write(warehouse, "DROP TABLE IF EXISTS reconcile_changes", ())
    write(warehouse, CHANGES_TABLE, ())
    if rows:  # one statement, so the table is either fully loaded or empty
        write(warehouse, "INSERT INTO reconcile_changes VALUES " + ", ".join(["(?, ?, ?, ?, ?, ?)"] * len(rows)),
              tuple(value for row in rows for value in row))


def rebuild(warehouse):
    """Return each order's expected row (or DELETED) from `reconcile_changes`."""
    state = {}
    for order_id, mod_type, customer_id, status, amount_cents, commit_ts in warehouse.query(LATEST_CHANGES):
        state[order_id] = DELETED if mod_type == "DELETE" else (order_id, customer_id, status, amount_cents,
                                                                commit_ts)
    return state


def load_orders(warehouse):
    rows = {}
    for row in warehouse.query(f"SELECT {', '.join(COLUMNS)} FROM orders"):
        rows.setdefault(row[0], []).append(row)
    return rows


def compare(spanner, orders):
    return {
        "missing": sorted(set(spanner) - set(orders)),
        "extra": sorted(set(orders) - set(spanner)),
        "duplicated": sorted(k for k, rows in orders.items() if len(rows) > 1),
        "outdated": sorted(k for k, rows in orders.items()
                           if k in spanner and any(row != spanner[k] for row in rows)),
    }


def write(warehouse, sql, params):
    """BigQuery can be briefly unavailable: retry a few times before giving up."""
    for attempt in range(1, RETRIES + 1):
        try:
            return warehouse.write(sql, params)
        except WarehouseUnavailable:
            if attempt == RETRIES:
                raise


def repair(warehouse, order_id, row):
    """Leave exactly `row` for the order (no row at all if row is DELETED). Every step can be re-run safely."""
    if row is DELETED:
        write(warehouse, "DELETE FROM orders WHERE order_id = ?", (order_id,))
        return
    same_row = "customer_id IS ? AND status IS ? AND amount_cents IS ? AND commit_ts = ?"
    # 1. add the right row if it is not there,
    write(warehouse,
          f"INSERT INTO orders ({', '.join(COLUMNS)}) SELECT ?, ?, ?, ?, ? "
          f"WHERE NOT EXISTS (SELECT 1 FROM orders WHERE order_id = ? AND {same_row})",
          row + row)
    # 2. remove every other row for the order,
    write(warehouse, f"DELETE FROM orders WHERE order_id = ? AND NOT ({same_row})", (order_id,) + row[1:])
    # 3. and keep only one copy of the right row.
    write(warehouse,
          "DELETE FROM orders WHERE order_id = ? AND rowid > (SELECT MIN(rowid) FROM orders WHERE order_id = ?)",
          (order_id, order_id))


def report(title, differences):
    print(title)
    for kind, order_ids in differences.items():
        print(f"  {kind:<10} {len(order_ids):>3}  {', '.join(order_ids)}")


def reconcile(warehouse, spanner_path=SPANNER, changes_path=CHANGES):
    spanner = load_spanner(spanner_path)
    found = compare(spanner, load_orders(warehouse))
    report("Differences between orders and Spanner:", found)

    load_changes(warehouse, changes_path)
    history = rebuild(warehouse)
    repaired, unexplained = [], []
    for order_id in sorted(set().union(*found.values())):
        expected = spanner.get(order_id, DELETED)
        if order_id in history and history[order_id] == expected:
            repair(warehouse, order_id, expected)
            repaired.append(order_id)
        else:
            unexplained.append(order_id)
    print(f"Repaired from reconcile_changes: {len(repaired)}  {', '.join(repaired)}")
    if unexplained:
        print(f"Not repaired, reconcile_changes does not match Spanner: {', '.join(unexplained)}")

    remaining = compare(spanner, load_orders(warehouse))
    report("Differences after repair:", remaining)
    return found, remaining


def main():
    found, _ = reconcile(Warehouse())
    sys.exit(1 if any(found.values()) else 0)


if __name__ == "__main__":
    main()
