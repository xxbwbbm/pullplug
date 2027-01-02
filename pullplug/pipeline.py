"""The pipeline under test, in four designs that differ only in how they remember progress.

polling      asks the source for rows with a newer updated_at
ack_first    tells Postgres "received", then writes to the warehouse
write_first  writes to the warehouse, then tells Postgres "received"
checkpoint   like write_first, but stores its position in the same transaction as the data

Run as its own process, so a kill is a real kill.
"""

import argparse
import os
import signal
import time
from collections.abc import Sequence

import duckdb
import psycopg

from .pgoutput import Change, Decoder, Transaction, lsn_text

DESIGNS = ["polling", "ack_first", "write_first", "checkpoint"]
STEPS = ["after_read", "during_write", "after_write", "after_ack"]
SLOT, PUBLICATION = "pullplug", "pullplug"
# Log messages per batch, about 14,000 changes in small transactions. Larger ones are hardly faster,
# see docs/speed.json. Postgres never splits a transaction, so a large one makes a larger batch.
BATCH = 20_000

WAREHOUSE = """
CREATE TABLE IF NOT EXISTS orders (id BIGINT, amount BIGINT, version BIGINT);
CREATE TABLE IF NOT EXISTS events (op VARCHAR, id BIGINT, version BIGINT);
CREATE TABLE IF NOT EXISTS totals (revenue BIGINT);
CREATE TABLE IF NOT EXISTS progress (position BIGINT, watermark VARCHAR);
INSERT INTO totals SELECT 0 WHERE NOT EXISTS (FROM totals);
INSERT INTO progress SELECT 0, '-infinity' WHERE NOT EXISTS (FROM progress);
"""

# Postgres type ids for columns added later. Anything else is kept as text, so nothing is rounded.
TYPES = {16: "BOOLEAN", 20: "BIGINT", 21: "SMALLINT", 23: "INTEGER", 1082: "DATE"}
NOT_COPIED = {"updated_at"}


class Plug:
    """Kills this process at one step of one batch, with no chance to clean up."""

    def __init__(self, step: str | None, batch: int):
        self.step, self.batch, self.count = step, batch, 0

    def at(self, step: str) -> None:
        if step == self.step and self.count == self.batch:
            os.kill(os.getpid(), getattr(signal, "SIGKILL", signal.SIGTERM))


class Pipeline:
    def __init__(self, dsn: str, warehouse: str, design: str, plug: Plug, batch: int = BATCH):
        self.pg = psycopg.connect(dsn, autocommit=True)
        self.wh = duckdb.connect(warehouse)
        self.wh.execute(WAREHOUSE)
        self.design, self.plug, self.batch = design, plug, batch

    def step(self) -> bool:
        """Handle one batch. Returns False when the source had nothing new."""
        return self._poll() if self.design == "polling" else self._stream()

    def _stream(self) -> bool:
        batch = self._read()
        if not batch:
            return False
        self.plug.count += 1
        self.plug.at("after_read")
        if self.design == "ack_first":
            self._ack(batch[-1].end_lsn)
            self._write(batch)
        else:
            self._write(batch)
            self._ack(batch[-1].end_lsn)
        return True

    def _read(self) -> list[Transaction]:
        rows = self.pg.execute(
            "SELECT data FROM pg_logical_slot_peek_binary_changes(%s, NULL, %s, "
            "'proto_version', '1', 'publication_names', %s)",
            (SLOT, self.batch, PUBLICATION),
            binary=True,
        ).fetchall()
        decoder = Decoder()
        return [t for (data,) in rows if (t := decoder.feed(data))]

    def _ack(self, lsn: int) -> None:
        self.pg.execute("SELECT pg_replication_slot_advance(%s, %s)", (SLOT, lsn_text(lsn)))
        self.plug.at("after_ack")

    def _write(self, batch: list[Transaction]) -> None:
        self.wh.execute("BEGIN")
        if self.design == "checkpoint":
            done = self.wh.execute("SELECT position FROM progress").fetchone()[0]
            batch = [t for t in batch if t.end_lsn > done]
        self._apply([change for t in batch for change in t.changes])
        if self.design == "checkpoint" and batch:
            self.wh.execute("UPDATE progress SET position = ?", [batch[-1].end_lsn])
        self.wh.execute("COMMIT")
        self.plug.at("after_write")

    def _apply(self, changes: list[Change]) -> None:
        """Record every change, bring the orders table up to date and move the running total."""
        types, seen = {}, None
        for c in changes:
            if c.types is not seen:  # changes share one dict until the table changes
                seen = c.types
                types |= seen
        columns = add_columns(self.wh, types)
        ops, ids, versions = events = [], [], []
        latest, delta, truncated = {}, 0, False
        for c in changes:
            if c.op == "T":  # nothing before it counts any more, except as an event
                latest, delta, truncated = {}, 0, True
                continue
            row = c.new or c.old
            ops.append(c.op)
            ids.append(int(row["id"]))
            versions.append(int(row["version"]))
            if c.old:  # first, because an update can move a row to another id
                latest[int(c.old["id"])] = None
                delta -= int(c.old["amount"])
            if c.new:
                latest[int(c.new["id"])] = c.new
                delta += int(c.new["amount"])
        self._insert("events", ["op", "id", "version"], events)
        self.plug.at("during_write")
        if truncated:
            self.wh.execute("DELETE FROM orders")
            self.wh.execute("UPDATE totals SET revenue = 0")
        elif latest:
            self.wh.execute("DELETE FROM orders WHERE id IN (SELECT unnest(?))", [list(latest)])
        rows = [row for row in latest.values() if row]
        self._insert("orders", columns, [[row.get(c) for row in rows] for c in columns])
        self.wh.execute("UPDATE totals SET revenue = revenue + ?", [delta])

    def _insert(self, table: str, columns: list[str], values: Sequence[list]) -> None:
        """Takes one list of values per column, far faster than one parameter per value."""
        if values[0]:
            names = ", ".join(_quote(c) for c in columns)
            lists = ", ".join("unnest(?)" for _ in columns)
            self.wh.execute(f"INSERT INTO {table} ({names}) SELECT {lists}", values)

    def _poll(self) -> bool:
        watermark = self.wh.execute("SELECT watermark FROM progress").fetchone()[0]
        rows = self.pg.execute(
            "SELECT id, amount, version, updated_at::text FROM orders "
            "WHERE updated_at > %s::timestamptz ORDER BY updated_at",
            (watermark,),
        ).fetchall()
        if not rows:
            return False
        self.plug.count += 1
        self.plug.at("after_read")
        known = dict(self.wh.execute("SELECT id, amount FROM orders").fetchall())
        changes = []
        for id_, amount, version, _ in rows:
            old = {"id": id_, "amount": known[id_]} if id_ in known else None
            new = {"id": id_, "amount": amount, "version": version}
            changes.append(Change("U" if old else "I", old, new))
        self.wh.execute("BEGIN")
        self._apply(changes)
        self.wh.execute("UPDATE progress SET watermark = ?", [rows[-1][3]])
        self.wh.execute("COMMIT")
        self.plug.at("after_write")
        return True


def add_columns(wh: duckdb.DuckDBPyConnection, types: dict[str, int]) -> list[str]:
    """Add the source columns that the warehouse lacks, and return all warehouse columns.

    `types` maps column names to Postgres type ids. Call this inside the transaction that writes the
    rows, so a crash undoes the new column together with the rows that needed it. Columns dropped in
    the source stay, and are empty from then on. Names that differ only in letter case are an error,
    because DuckDB cannot tell them apart.
    """
    known = [row[0] for row in wh.execute("DESCRIBE orders").fetchall()]
    for name, type_id in types.items():
        if name not in known and name not in NOT_COPIED:
            for other in known:
                if other.encode().lower() == name.encode().lower():  # like DuckDB, only A to Z
                    raise RuntimeError(
                        f"Columns {_quote(other)} and {_quote(name)} differ only in letter case, "
                        "and DuckDB cannot store both"
                    )
            kind = TYPES.get(type_id, "VARCHAR")
            wh.execute(f"ALTER TABLE orders ADD COLUMN {_quote(name)} {kind}")
            known.append(name)
    return known


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dsn", required=True)
    parser.add_argument("--warehouse", required=True)
    parser.add_argument("--design", choices=DESIGNS, required=True)
    parser.add_argument("--batch", type=int, default=BATCH, help="log messages per batch")
    parser.add_argument("--crash-step", choices=STEPS)
    parser.add_argument("--crash-batch", type=int, default=1)
    parser.add_argument("--drain", action="store_true", help="stop once the source has no changes")
    args = parser.parse_args()
    plug = Plug(args.crash_step, args.crash_batch)
    pipeline = Pipeline(args.dsn, args.warehouse, args.design, plug, args.batch)
    while True:
        try:
            busy = pipeline.step()
        except psycopg.errors.ObjectInUse:  # the killed process has not let go of the slot yet
            busy = True
            time.sleep(0.02)
        if not busy:
            if args.drain:
                return
            time.sleep(0.01)


if __name__ == "__main__":
    main()
