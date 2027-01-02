"""The fast write path keeps every guarantee, and the speed test never accepts a wrong run."""

import json
from collections import Counter

import duckdb
import psycopg
import pytest

from pullplug import speed
from pullplug.cli import main
from pullplug.experiment import compare
from pullplug.pgoutput import Change
from pullplug.pipeline import BATCH, STEPS, WAREHOUSE, Pipeline, Plug
from pullplug.speed import drain, make_backlog

DAMAGE = ("lost", "repeated", "wrong_orders", "revenue_error")


def damage(dsn, warehouse):
    result = compare(dsn, warehouse)
    return {key: result[key] for key in DAMAGE if result[key]}


def test_kills_in_the_middle_of_large_batches(cluster, warehouse):
    make_backlog(cluster.dsn, 80_000)
    full = 13_750  # changes in a batch of this backlog, give or take a few
    batches = []
    for step in STEPS:  # each time the first batch arrives and the second one is hit
        assert warehouse.pipeline("--crash-step", step, "--crash-batch", "2").returncode == -9
        batches.append(round(warehouse.rows("SELECT count(*) FROM events")[0][0] / full, 1))
    # The first two kills undo the batch they hit. The third comes after the commit, so that batch
    # is there and only its confirmation is missing. The next process reads it again and skips it.
    assert batches == [1, 2, 4, 5]
    assert warehouse.pipeline("--drain").returncode == 0
    assert damage(cluster.dsn, warehouse.path) == {}


class WatchingPlug(Plug):
    """Notes what the warehouse holds at each step, as the open transaction sees it."""

    def __init__(self, wh):
        super().__init__(None, 0)
        self.wh, self.seen = wh, []

    def at(self, step):
        counts = [self.wh.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
                  for t in ("events", "orders")]  # fmt: skip
        self.seen.append((step, *counts))


class OtherSource(Pipeline):
    """A pipeline that gets its changes elsewhere and only reuses the write."""

    def __init__(self, wh, plug):
        self.wh, self.plug = wh, plug


def test_apply_needs_only_a_warehouse_and_a_plug():
    small, large = {"id": "1", "amount": "5", "version": "1"}, {"id": str(2**62), "amount": "7",
                                                                "version": "1"}  # fmt: skip
    with duckdb.connect() as wh:
        wh.execute(WAREHOUSE)
        plug = WatchingPlug(wh)
        pipeline = OtherSource(wh, plug)
        for end in ("ROLLBACK", "COMMIT"):
            wh.execute("BEGIN")
            pipeline._apply([Change("I", None, small), Change("I", None, large)])
            wh.execute(end)
        # The kill comes when the events are written and the orders are not.
        assert plug.seen == [("during_write", 2, 0)] * 2
        assert wh.execute("FROM orders").fetchall() == [(1, 5, 1), (2**62, 7, 1)]
        assert wh.execute("FROM events").fetchall() == [("I", 1, 1), ("I", 2**62, 1)]
        assert wh.execute("FROM totals").fetchall() == [(12,)]


class WatchingCommits:
    """Notes after every commit whether the warehouse holds changes, and whether a position."""

    def __init__(self, wh):
        self.wh, self.seen = wh, []

    def execute(self, query, *args):
        result = self.wh.execute(query, *args)
        if "COMMIT" in query:
            state = "SELECT (SELECT count(*) FROM events) > 0, position > 0 FROM progress"
            self.seen.append(self.wh.execute(state).fetchone())
        return result


def test_data_and_position_arrive_in_the_same_commit(pg, warehouse):
    pg.execute("INSERT INTO orders (id, amount, version) VALUES (1, 10, 1)")
    pipeline = Pipeline(warehouse.dsn, warehouse.path, "checkpoint", Plug(None, 0))
    wh, pipeline.wh = pipeline.wh, WatchingCommits(pipeline.wh)
    assert pipeline.step()
    assert pipeline.wh.seen == [(True, True)]
    wh.close()
    pipeline.pg.close()


@pytest.mark.parametrize("batch", [40, BATCH])
def test_every_design_works_off_the_same_backlog(cluster, batch):
    make_backlog(cluster.dsn, 2_000)
    results = [drain(cluster.dsn, design, batch) for design in speed.LOG_DESIGNS]
    with psycopg.connect(cluster.dsn) as pg:
        ops = Counter(row[0] for row in pg.execute("SELECT op FROM truth"))
    assert min(ops["I"], ops["U"], ops["D"]) > 100
    assert [r["changes"] for r in results] == [ops.total()] * 3
    assert all(r["seconds"] > 0 for r in results)


@pytest.mark.parametrize("one_transaction", [False, True])
def test_a_batch_is_small_unless_a_transaction_is_large(cluster, warehouse, one_transaction):
    make_backlog(cluster.dsn, 2_000, one_transaction)
    pipeline = Pipeline(cluster.dsn, warehouse.path, "checkpoint", Plug(None, 0), batch=40)
    steps = 0
    while pipeline.step():
        steps += 1
    pipeline.wh.close()
    pipeline.pg.close()
    assert steps == 1 if one_transaction else steps > 50
    assert damage(cluster.dsn, warehouse.path) == {}


def test_a_fast_run_that_lost_changes_is_an_error(cluster):
    make_backlog(cluster.dsn, 2_000)
    with psycopg.connect(cluster.dsn, autocommit=True) as pg:  # skip to the end of the log
        pg.execute("SELECT pg_replication_slot_advance(%s, pg_current_wal_lsn())", (speed.BACKLOG,))
    with pytest.raises(RuntimeError, match="went wrong.*'lost': [1-9]"):
        drain(cluster.dsn, "checkpoint", BATCH)


def test_the_speed_command_writes_a_report_and_a_table(tmp_path, monkeypatch, capsys):
    (tmp_path / "docs").mkdir()
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(speed, "MANY", 1_000)
    monkeypatch.setattr(speed, "BATCHES", [400, BATCH])
    assert main(["speed", "--changes", "1000", "--runs", "2"]) == 0
    report = json.loads((tmp_path / "docs/speed.json").read_text())
    assert len(report["cells"]) == 6 and all(len(runs) == 2 for runs in report["cells"].values())
    table = capsys.readouterr().out.split("\n\n")[-2].splitlines()
    assert [line.count("|") for line in table] == [6] * 4
    assert table[-1].startswith(f"| {BATCH:,} (default) |")
