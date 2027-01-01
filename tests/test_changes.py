"""Changes that are easy to get wrong when several of them arrive in one batch."""

from collections import Counter

import pytest


def new(id_, amount):
    return f"INSERT INTO orders (id, amount, version) VALUES ({id_}, {amount}, 1)"


def move(old, to):
    return f"UPDATE orders SET id = {to}, version = version + 1 WHERE id = {old}"


# Each starts with orders 1, 2 and 3 in the warehouse, for 10, 20 and 30.
BATCHES = {
    "truncate alone": ["TRUNCATE orders"],
    "changes before a truncate": [new(4, 40), move(1, 9), "TRUNCATE orders"],
    "changes around a truncate": [
        "UPDATE orders SET amount = 11, version = 2 WHERE id = 1", new(4, 40), "TRUNCATE orders",
        new(1, 5), move(1, 7), new(4, 6),
    ],
    "two truncates in one transaction": [
        f"BEGIN; TRUNCATE orders; {new(1, 5)}; TRUNCATE orders; {new(2, 6)}; COMMIT",
    ],
    "one order changed twice": [
        "UPDATE orders SET amount = 11, version = 2 WHERE id = 1",
        "UPDATE orders SET amount = 12, version = 3 WHERE id = 1",
    ],
    "id reused after a move": [move(1, 9), new(1, 70)],
    "chain of moves": [move(3, 4), move(2, 3), move(1, 2), move(2, 8)],
    "swap through a spare id": [move(1, 99), move(2, 1), move(99, 2)],
    "move and back": [move(1, 9), move(9, 1)],
    "move then delete": [move(1, 9), "DELETE FROM orders WHERE id = 9"],
    "delete then move into its place": ["DELETE FROM orders WHERE id = 2", move(1, 2)],
    "new column then a truncate": [
        "ALTER TABLE orders ADD COLUMN note text", "UPDATE orders SET note = '', version = 2",
        "TRUNCATE orders", "INSERT INTO orders VALUES (5, 50, 1, now(), '007')",
    ],
}  # fmt: skip


def assert_same(pg, warehouse):
    names = [row[0] for row in warehouse.rows("DESCRIBE orders")]
    orders = pg.execute(f"SELECT {', '.join(names)} FROM orders ORDER BY id").fetchall()
    assert warehouse.rows("FROM orders ORDER BY id") == orders
    assert warehouse.rows("FROM totals") == [(sum(row[1] for row in orders),)]


@pytest.mark.parametrize("batch", BATCHES.values(), ids=BATCHES.keys())
def test_one_batch_arrives_whole_or_not_at_all(pg, warehouse, batch):
    for id_ in (1, 2, 3):
        pg.execute(new(id_, id_ * 10))
    assert warehouse.pipeline("--drain").returncode == 0
    before = warehouse.everything()
    for statement in batch:
        pg.execute(statement)

    assert warehouse.pipeline("--crash-step", "during_write").returncode == -9
    assert warehouse.everything() == before
    assert warehouse.pipeline("--crash-step", "after_write").returncode == -9
    assert_same(pg, warehouse)  # so it really was one batch
    assert warehouse.pipeline("--drain").returncode == 0
    assert_same(pg, warehouse)
    truth = pg.execute("SELECT op, id, version FROM truth").fetchall()
    assert Counter(warehouse.rows("FROM events")) == Counter(truth)


PLAIN = ["UPDATE orders SET amount = 15, version = 2, updated_at = now()", new(4, 40)]


@pytest.mark.parametrize("design, batch", [
    *(pytest.param(design, BATCHES[name], id=f"{design}, {name}")
      for design in ("ack_first", "write_first")
      for name in ("changes around a truncate", "id reused after a move")),
    # Polling cannot see a truncate or a move, only the rows as they are now.
    pytest.param("polling", PLAIN, id="polling, plain changes"),
])  # fmt: skip
def test_other_designs_are_right_without_a_crash(pg, warehouse, design, batch):
    pg.execute(new(1, 10))
    assert warehouse.pipeline("--drain", design=design).returncode == 0
    for statement in batch:
        pg.execute(statement)
    assert warehouse.pipeline("--drain", design=design).returncode == 0
    assert_same(pg, warehouse)


@pytest.mark.parametrize("first, second", [("amount", "Amount"), ("note", "NOTE")])
def test_columns_that_differ_only_in_case_stop_the_pipeline(pg, warehouse, first, second):
    pg.execute(new(1, 10))
    assert warehouse.pipeline("--drain").returncode == 0
    before = warehouse.everything()
    pg.execute(f'ALTER TABLE orders ADD COLUMN IF NOT EXISTS "{first}" text, ADD "{second}" text')
    pg.execute(new(2, 20))
    for _ in range(2):  # a restart must not slip past it
        result = warehouse.pipeline("--drain")
        assert result.returncode == 1
        assert f'"{first}"' in result.stderr and f'"{second}"' in result.stderr
        assert warehouse.everything() == before
