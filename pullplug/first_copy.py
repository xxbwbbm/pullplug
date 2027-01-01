"""Copy the rows that already exist, then hand over to the change log.

Orders keep changing during the copy, so the hand-over is where changes go missing or count twice.

copy_then_slot  copies, then starts keeping the log: changes made in between are lost
slot_then_copy  starts keeping the log, then copies: changes made in between count twice
snapshot        starts keeping the log and copies the table exactly as it was at that point

Run as its own process, so a kill is a real kill.
"""

import argparse
import tempfile
from pathlib import Path

import duckdb
import psycopg

from .pipeline import NOT_COPIED, SLOT, WAREHOUSE, Plug, _quote, add_columns

METHODS = ["copy_then_slot", "slot_then_copy", "snapshot"]
COPY_STEPS = ["after_slot", "during_copy", "after_copy"]

# Generated columns are left out because the change log does not send them either.
COLUMNS = """
SELECT attname, atttypid::bigint FROM pg_attribute
WHERE attrelid = 'orders'::regclass AND attnum > 0 AND NOT attisdropped AND attgenerated = ''
ORDER BY attnum
"""
# pg_class is read as the snapshot saw it, the function looks at the table as it is now.
REWRITTEN = """
SELECT relfilenode <> pg_relation_filenode(oid) FROM pg_class WHERE oid = 'orders'::regclass
"""
# Every value is read as text first and converted by the insert, like values from the change log.
# One thread, because a line break inside a value can mislead a reader that starts halfway.
READ_CSV = """
read_csv(?, auto_detect = false, header = false, columns = ?, max_line_size = ?, parallel = false,
         delim = ',', quote = '"', escape = '"', new_line = '\\n', allow_quoted_nulls = false)
"""


class FirstCopy:
    def __init__(self, dsn: str, warehouse: str, method: str, plug: Plug):
        self.dsn, self.method, self.plug = dsn, method, plug
        self.pg = psycopg.connect(dsn, autocommit=True)
        self.wh = duckdb.connect(warehouse)
        self.wh.execute(WAREHOUSE)
        self.wh.execute("CREATE TABLE IF NOT EXISTS first_copy (done BOOLEAN)")

    def run(self) -> None:
        """Safe to call again after a crash: a finished copy is never repeated."""
        if self.method == "copy_then_slot":
            if not self._done():
                self._copy()
            if not self._slot_exists():
                self._create_slot()
        elif not self._done():
            # A slot left by a crashed attempt points at an older moment, so start over.
            if self._slot_exists():
                self.pg.execute("SELECT pg_drop_replication_slot(%s)", (SLOT,))
            if self.method == "slot_then_copy":
                self._create_slot()
                self._copy()
            else:
                self._copy_from_snapshot()

    def _done(self) -> bool:
        return self.wh.execute("SELECT count(*) FROM first_copy").fetchone()[0] > 0

    def _slot_exists(self) -> bool:
        found = self.pg.execute("SELECT 1 FROM pg_replication_slots WHERE slot_name = %s", (SLOT,))
        return found.fetchone() is not None

    def _create_slot(self) -> None:
        self.pg.execute("SELECT pg_create_logical_replication_slot(%s, 'pgoutput')", (SLOT,))
        self.plug.at("after_slot")

    def _copy_from_snapshot(self) -> None:
        # Only the replication protocol can hand out the snapshot that matches a new slot. The
        # snapshot can be used for as long as this connection stays open and idle.
        with psycopg.connect(self.dsn, autocommit=True, replication="database") as replication:
            result = replication.pgconn.exec_(
                f"CREATE_REPLICATION_SLOT {SLOT} LOGICAL pgoutput EXPORT_SNAPSHOT".encode()
            )
            if result.status != psycopg.pq.ExecStatus.TUPLES_OK:
                raise RuntimeError(result.error_message.decode())
            snapshot = result.get_value(0, 2).decode()
            self.plug.at("after_slot")
            self._copy(snapshot)

    def _copy(self, snapshot: str | None = None) -> None:
        with tempfile.TemporaryDirectory() as folder:
            file = Path(folder) / "orders.csv"
            with psycopg.connect(self.dsn, client_encoding="utf8") as con, file.open("wb") as out:
                con.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                if snapshot:
                    con.execute(f"SET TRANSACTION SNAPSHOT '{snapshot}'")
                con.execute("LOCK TABLE orders IN ACCESS SHARE MODE")  # no ALTER TABLE from here on
                if con.execute(REWRITTEN).fetchone()[0]:  # its old rows are out of reach
                    raise RuntimeError("The orders table was rewritten just now. Run the copy again")
                found = con.execute(COLUMNS).fetchall()
                types = {name: type_id for name, type_id in found if name not in NOT_COPIED}
                names = ", ".join(_quote(name) for name in types)
                longest = 0
                # Quoting everything keeps NULL, the only thing without quotes, apart from any text.
                query = f"COPY (SELECT {names} FROM orders) TO STDOUT (FORMAT csv, FORCE_QUOTE *)"
                with con.cursor().copy(query) as rows:
                    for row in rows:  # Postgres sends one row at a time
                        out.write(row)
                        longest = max(longest, len(row))
            # One transaction, so a crash leaves either no copy or a complete one.
            self.wh.execute("BEGIN")
            add_columns(self.wh, types)
            columns = {f"c{i}": "VARCHAR" for i in range(len(types))}
            # Converting inside read_csv would turn a date BC into one AD.
            self.wh.execute(
                f"CREATE TEMP TABLE raw AS FROM {READ_CSV}", [str(file), columns, longest + 1]
            )
            self.wh.execute(f"INSERT INTO orders ({names}) FROM raw")
            self.plug.at("during_copy")
            total = "SELECT coalesce(sum(amount), 0) FROM orders"
            self.wh.execute(f"UPDATE totals SET revenue = ({total})")
            self.wh.execute("INSERT INTO first_copy VALUES (true)")
            self.wh.execute("COMMIT")
        self.plug.at("after_copy")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dsn", required=True)
    parser.add_argument("--warehouse", required=True)
    parser.add_argument("--method", choices=METHODS, required=True)
    parser.add_argument("--crash-step", choices=COPY_STEPS)
    args = parser.parse_args()
    FirstCopy(args.dsn, args.warehouse, args.method, Plug(args.crash_step, 0)).run()


if __name__ == "__main__":
    main()
