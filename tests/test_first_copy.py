"""The first copy must store what the change log would have stored for the same rows."""

import psycopg
import pytest

from pullplug.first_copy import FirstCopy
from pullplug.pipeline import Plug
from pullplug.source import reset

COLUMNS = {
    "note": "text", 'odd "name", 100%s?': "text", "select": "char(4)", "É": "text", "é": "text",
    "price": "numeric", "at": "timestamptz", "data": "jsonb", "paid": "boolean", "day": "date",
    "small": "smallint", "n": "integer", "big": "bigint", "raw": "bytea", "tags": "text[]",
}  # fmt: skip
ROWS = [
    [None] * len(COLUMNS),
    ["", "007", "", "a", "b", "0.10", "2026-01-02 03:04:05.678901+07", '{"a": "x\\ny"}', True,
     "2026-02-28", -32768, 7, 2**63 - 1, b"\x00\xff", ["", None, 'a"b']],
    ["two\nlines\r\n", '"', "é", "\ufeffmark", "\\.", "123456789012345678901234567890.5",
     "infinity", "null", False, "infinity", 0, -1, 0, b"", []],
    ["NULL", ",\r", "\\N", "日本 😀", " ", "NaN", "-infinity", '""', None, "0001-01-01", 1, 1, 1,
     b"\n", ["\n"]],
    ["x\n" * 1_500_000, "'", "a", "\t", "\x01", "-0.000", None, "[1.0, 2]", True, None, 1, 1, 1,
     None, None],
]  # fmt: skip


def fill(pg):
    definitions = ", ".join(f'ADD COLUMN "{n.replace(chr(34), chr(34) * 2)}" {t}'
                            for n, t in COLUMNS.items())  # fmt: skip
    pg.execute(f"ALTER TABLE orders {definitions}")
    for id_, row in enumerate(ROWS, 1):
        marks = ", ".join(["%s"] * len(row))
        pg.execute(f"INSERT INTO orders VALUES ({id_}, {id_ * 10}, 1, now(), {marks})", row)


@pytest.mark.parametrize("crash_step", [None, "during_copy"])
def test_copy_stores_the_same_as_the_change_log(pg, warehouse, tmp_path, crash_step):
    fill(pg)
    assert warehouse.pipeline("--drain").returncode == 0
    columns, rows, _, revenue, _ = warehouse.everything()
    assert [c[:2] for c in columns[3:6]] == [
        ("note", "VARCHAR"), ('odd "name", 100%s?', "VARCHAR"), ("select", "VARCHAR")
    ]  # fmt: skip
    assert [row[3] for row in rows] == [row[0] for row in ROWS]  # NULL, '' and line breaks kept
    assert [row[4] for row in rows] == [row[1] for row in ROWS]

    warehouse.path = str(tmp_path / "copied.duckdb")
    if crash_step:
        assert warehouse.first_copy("--crash-step", crash_step).returncode == -9
        names = [row[0] for row in warehouse.rows("DESCRIBE orders")]
        assert names == ["id", "amount", "version"]
        for table in ("orders", "events", "first_copy"):
            assert warehouse.rows(f"FROM {table}") == []
        assert warehouse.rows("FROM totals") == [(0,)]
    result = warehouse.first_copy()
    assert result.returncode == 0, result.stderr
    copied = warehouse.everything()
    assert (copied[0], copied[1], copied[3]) == (columns, rows, revenue)


@pytest.mark.parametrize("method", ["copy_then_slot", "slot_then_copy", "snapshot"])
def test_copy_stops_at_columns_that_differ_only_in_case(pg, warehouse, method):
    pg.execute('ALTER TABLE orders ADD COLUMN "Amount" text')
    pg.execute("INSERT INTO orders VALUES (1, 10, 1, now(), 'ten')")
    result = warehouse.first_copy(method=method)
    assert result.returncode == 1
    assert '"amount"' in result.stderr and '"Amount"' in result.stderr
    assert len(warehouse.rows("DESCRIBE orders")) == 3
    assert warehouse.rows("FROM orders") == warehouse.rows("FROM first_copy") == []
    pg.execute('ALTER TABLE orders RENAME COLUMN "Amount" TO label')
    assert warehouse.first_copy(method=method).returncode == 0
    assert warehouse.rows("FROM orders") == [(1, 10, 1, "ten")]


class AfterSlot(Plug):
    """Changes the source right after the slot exists, before any row is copied."""

    def __init__(self, pg, *statements):
        super().__init__(None, 0)
        self.pg, self.statements = pg, statements

    def at(self, step):
        if step == "after_slot":
            for statement in self.statements:
                self.pg.execute(statement)


@pytest.mark.parametrize("change", [
    "ALTER TABLE orders ADD COLUMN note text DEFAULT 'later'",
    "UPDATE orders SET id = 9, version = 2 WHERE id = 1",
])
def test_source_changes_between_the_slot_and_the_copy(pg, warehouse, change):
    pg.execute("INSERT INTO orders (id, amount, version) VALUES (1, 10, 1), (2, 20, 1)")
    plug = AfterSlot(pg, change, "INSERT INTO orders (id, amount, version) VALUES (3, 30, 1)")
    copy = FirstCopy(warehouse.dsn, warehouse.path, "snapshot", plug)
    copy.run()
    copy.wh.close()
    copy.pg.close()
    assert len(warehouse.rows("DESCRIBE orders")) == 3  # the columns of that moment, not of now
    assert warehouse.pipeline("--drain").returncode == 0
    orders = pg.execute("SELECT id, amount, version FROM orders ORDER BY id").fetchall()
    assert warehouse.rows("SELECT id, amount, version FROM orders ORDER BY id") == orders
    assert warehouse.rows("FROM totals") == [(sum(row[1] for row in orders),)]


@pytest.mark.parametrize("change", [
    "ALTER TABLE orders ADD COLUMN lucky float8 DEFAULT random()",
    "TRUNCATE orders",
])  # fmt: skip
def test_a_table_rewritten_before_the_copy_is_copied_again(pg, warehouse, change):
    """Such a table looks empty to an older snapshot, so an empty copy would pass for a good one."""
    pg.execute("INSERT INTO orders (id, amount, version) VALUES (1, 10, 1), (2, 20, 1)")
    copy = FirstCopy(warehouse.dsn, warehouse.path, "snapshot", AfterSlot(pg, change))
    with pytest.raises(RuntimeError, match="Run the copy again"):
        copy.run()
    copy.wh.close()
    copy.pg.close()
    assert warehouse.rows("FROM first_copy") == []
    assert warehouse.first_copy().returncode == 0
    assert warehouse.pipeline("--drain").returncode == 0
    orders = pg.execute("SELECT id, amount, version FROM orders ORDER BY id").fetchall()
    assert warehouse.rows("SELECT id, amount, version FROM orders ORDER BY id") == orders


def test_a_date_before_christ_is_never_stored_as_another_date(pg, warehouse):
    pg.execute("ALTER TABLE orders ADD COLUMN day date")
    pg.execute("INSERT INTO orders VALUES (1, 10, 1, now(), '0044-03-15 BC')")
    if warehouse.first_copy().returncode == 0:  # the change log path stops with an error
        assert warehouse.rows("SELECT day::text FROM orders") != [("0044-03-15",)]


def test_copy_from_a_database_without_an_encoding(cluster, pg, warehouse):
    """What initdb makes under LC_ALL=C."""
    pg.execute("SELECT pg_drop_replication_slot('pullplug')")  # slot names are shared
    pg.execute("DROP DATABASE IF EXISTS plain")
    pg.execute("CREATE DATABASE plain TEMPLATE template0 ENCODING 'SQL_ASCII' LOCALE 'C'")
    warehouse.dsn = cluster.dsn.replace("dbname=postgres", "dbname=plain")
    try:
        reset(warehouse.dsn)
        with psycopg.connect(warehouse.dsn, autocommit=True) as plain:
            plain.execute("INSERT INTO orders VALUES (1, 10, 1)")
        assert warehouse.first_copy().returncode == 0
        assert warehouse.rows("FROM orders") == [(1, 10, 1)]
    finally:
        pg.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots")
