"""The numbers in the report: what counts as a kill, as lost and as repeated."""

import subprocess
import sys
import time

import duckdb
import pytest

from pullplug import experiment
from pullplug.cli import SUMMED
from pullplug.pipeline import WAREHOUSE

INSERT, UPDATE, DELETE = ("I", 1, 1), ("U", 1, 2), ("D", 1, 2)


@pytest.mark.parametrize("truth, events, lost, repeated", [
    pytest.param([INSERT, UPDATE], [INSERT, UPDATE], 0, 0, id="all arrived"),
    pytest.param([INSERT, UPDATE], [("I", 1, 2)], 1, 0, id="polling saw only version 2"),
    pytest.param([INSERT, UPDATE], [INSERT], 1, 0, id="update missing"),
    pytest.param([INSERT, UPDATE, DELETE], [INSERT, UPDATE], 1, 0, id="delete missing"),
    pytest.param([INSERT, UPDATE, DELETE], [INSERT, DELETE], 1, 0, id="delete is not an update"),
    pytest.param([INSERT, UPDATE], [INSERT, INSERT, UPDATE], 0, 1, id="insert twice"),
    pytest.param([INSERT, UPDATE], [INSERT, UPDATE, ("I", 1, 2)], 0, 1, id="version 2 twice"),
    pytest.param([INSERT, UPDATE, DELETE], [INSERT, UPDATE] + [DELETE] * 3, 0, 2,
                 id="delete three times"),
    pytest.param([INSERT, UPDATE], [INSERT, INSERT], 1, 1, id="one lost and one repeated"),
])  # fmt: skip
def test_lost_and_repeated(pg, warehouse, truth, events, lost, repeated):
    with pg.cursor() as cursor:
        cursor.executemany("INSERT INTO truth VALUES (%s, %s, %s)", truth)
    with duckdb.connect(warehouse.path) as wh:
        wh.execute(WAREHOUSE)
        wh.executemany("INSERT INTO events VALUES (?, ?, ?)", events)
    result = experiment.compare(warehouse.dsn, warehouse.path)
    assert (result["lost"], result["repeated"]) == (lost, repeated)


@pytest.mark.parametrize("scenario, postgres_crashes", [("after_read", 0), ("random_time", 0),
                                                        ("source_crash", 2)])  # fmt: skip
def test_kills_and_postgres_crashes_are_counted_apart(cluster, scenario, postgres_crashes):
    result = experiment.run(cluster.dsn, "checkpoint", scenario, 2, 1, cluster)
    assert {*SUMMED, "revenue_error"} == result.keys()
    assert result["postgres_crashes"] == postgres_crashes
    if scenario == "source_crash":
        assert result["kills"] <= 2  # most stop by themselves, and how many is down to timing
    else:
        assert result["kills"] == 2


def test_losing_postgres_is_not_a_kill(cluster, pg, warehouse, tmp_path):
    errors = tmp_path / "errors.txt"
    command = [sys.executable, "-m", "pullplug.pipeline", "--dsn", cluster.dsn,
               "--warehouse", warehouse.path, "--design", "checkpoint"]  # fmt: skip
    process = experiment._start(command, errors)
    reading = "SELECT FROM pg_stat_activity WHERE query LIKE '%peek%' AND pid <> pg_backend_pid()"
    while not pg.execute(reading).fetchall():
        time.sleep(0.02)
    cluster.crash()
    process.wait(timeout=30)
    assert experiment._kill(process, errors, may_lose_connection=True) is False
    with pytest.raises(RuntimeError, match="OperationalError"):  # in any other scenario it matters
        experiment._kill(process, errors)


@pytest.mark.parametrize("scenario", ["after_read", "random_time", "source_crash"])
def test_a_pipeline_that_was_already_dead_is_an_error(cluster, monkeypatch, scenario):
    reset, start = experiment.reset, experiment._start

    def reset_without_slot(dsn):
        reset(dsn)
        with experiment.psycopg.connect(dsn, autocommit=True) as con:
            con.execute("SELECT pg_drop_replication_slot('pullplug')")

    def start_and_wait(command, errors):
        process = start(command, errors)
        process.wait(timeout=30)
        return process

    monkeypatch.setattr(experiment, "reset", reset_without_slot)
    monkeypatch.setattr(experiment, "_start", start_and_wait)
    with pytest.raises(RuntimeError, match='slot "pullplug" does not exist'):
        experiment.run(cluster.dsn, "checkpoint", scenario, 1, 1, cluster)


def test_a_pipeline_that_dies_just_before_the_kill_is_an_error(tmp_path):
    errors = tmp_path / "errors.txt"
    errors.write_text("ValueError: a bug")

    class LooksAlive(subprocess.Popen):
        """Has already failed when the kill arrives, although poll() had just said it was alive."""

        def poll(self):
            return None

    process = LooksAlive([sys.executable, "-c", "raise SystemExit(1)"])
    process.wait()
    with pytest.raises(RuntimeError, match="a bug"):
        experiment._kill(process, errors)
