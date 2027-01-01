"""Run a design, kill it many times while orders keep changing, then compare both sides."""

import os
import random
import subprocess
import sys
import tempfile
import time
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import duckdb
import psycopg

from .pipeline import SLOT, STEPS
from .source import Cluster, Writer, reset

EXISTING = 100_000  # orders already in the table before the first copy
SCENARIOS = ["no_crash", *STEPS, "random_time", "source_crash"]
KILLED_ITSELF = (-9, 15)  # exit code after --crash-step: SIGKILL, or SIGTERM on Windows
# How psycopg reports a connection that broke or could not be made. Errors in a query have a class
# of their own, such as psycopg.errors.UndefinedTable.
LOST_CONNECTION = "\npsycopg.OperationalError: "


def applies(design: str, scenario: str) -> bool:
    """Polling sends no acknowledgement, so it has no step after one."""
    return not (design == "polling" and scenario == "after_ack")


def run(dsn: str, design: str, scenario: str, crashes: int, seed: int,
        cluster: Cluster | None = None) -> dict:  # fmt: skip
    rng = random.Random(seed)
    reset(dsn)
    with tempfile.TemporaryDirectory() as folder, _writing(dsn, seed) as writer:
        warehouse = str(Path(folder) / "warehouse.duckdb")
        errors = Path(folder) / "errors.txt"  # a pipe could fill up and block the pipeline
        command = [sys.executable, "-m", "pullplug.pipeline", "--dsn", dsn,
                   "--warehouse", warehouse, "--design", design]  # fmt: skip
        kills = postgres_crashes = 0
        if scenario == "no_crash":
            process = _start(command, errors)
            time.sleep(4)
            writer.finish()
            time.sleep(1)  # let it catch up, so nothing is in progress when it stops
            _kill(process, errors)
        for _ in range(0 if scenario == "no_crash" else crashes):
            if scenario in STEPS:
                extra = ["--crash-step", scenario, "--crash-batch", str(rng.randint(1, 3))]
                crash = [*command, *extra]
                with errors.open("w") as out:
                    code = subprocess.run(crash, check=False, stderr=out, timeout=60).returncode
                if code not in KILLED_ITSELF:
                    raise _ended_early(code, errors)
                kills += 1
            else:
                process = _start(command, errors)
                time.sleep(rng.uniform(0.25, 0.7))  # start-up takes about 0.2 s
                if scenario == "source_crash":
                    if process.poll() is not None:
                        raise _ended_early(process.returncode, errors)
                    with writer.pause:
                        cluster.crash()
                    postgres_crashes += 1
                kills += _kill(process, errors, may_lose_connection=scenario == "source_crash")
        writer.finish()
        subprocess.run([*command, "--drain"], check=True, timeout=120)
        counts = {"kills": kills, "postgres_crashes": postgres_crashes}
        return counts | compare(dsn, warehouse)


@contextmanager
def _writing(dsn: str, seed: int) -> Iterator[Writer]:
    """Keep orders changing, and stop that too when the run fails."""
    writer = Writer(dsn, seed)
    writer.start()
    try:
        yield writer
    finally:
        writer.stopping.set()
        writer.join()


def _start(command: list[str], errors: Path) -> subprocess.Popen:
    with errors.open("w") as out:
        return subprocess.Popen(command, stderr=out)


def _kill(process: subprocess.Popen, errors: Path, may_lose_connection: bool = False) -> bool:
    """Kill a running pipeline. Returns False if it stopped because Postgres went away."""
    if process.poll() is None:
        process.kill()
        if process.wait() == -9 or os.name == "nt":  # Windows gives a kill the code of a failure
            return True
    if may_lose_connection and LOST_CONNECTION in errors.read_text(errors="replace"):
        return False
    raise _ended_early(process.returncode, errors)


def _ended_early(code: int, errors: Path) -> RuntimeError:
    output = errors.read_text(errors="replace")
    return RuntimeError(f"The pipeline ended by itself with code {code}:\n{output}")


def compare(dsn: str, warehouse: str) -> dict:
    # An order that changes before polling first sees it is an update in the source but an insert in
    # the warehouse, so those two are matched by version alone. Each version is one change, so
    # having it under both names means it was repeated. A delete stays apart: it logs the version
    # that the order already had.
    changes = "SELECT op = 'D', id, version FROM"
    with psycopg.connect(dsn) as pg:
        truth = Counter(pg.execute(f"{changes} truth").fetchall())
        source = set(pg.execute("SELECT id, amount, version FROM orders").fetchall())
    with duckdb.connect(warehouse, read_only=True) as wh:
        events = Counter(wh.execute(f"{changes} events").fetchall())
        target = set(wh.execute("SELECT id, amount, version FROM orders").fetchall())
        revenue = wh.execute("SELECT revenue FROM totals").fetchone()[0]
    expected = sum(row[1] for row in source)
    return {
        "changes": truth.total(),
        "lost": len(truth.keys() - events.keys()),
        "repeated": sum(n - 1 for n in events.values()),
        "orders": len(source),
        "wrong_orders": len({row[0] for row in source ^ target}),
        "revenue": expected,
        "revenue_error": int(revenue) - int(expected),
    }


def run_first_copy(dsn: str, method: str, crash_step: str | None, seed: int) -> dict:
    """Copy a table of 100,000 orders while it keeps changing, then follow the change log."""
    reset(dsn)
    with psycopg.connect(dsn, autocommit=True) as pg:
        pg.execute("SELECT pg_drop_replication_slot(%s)", (SLOT,))
        # High ids, so they never clash with the ones the writer hands out.
        pg.execute(
            "INSERT INTO orders (id, amount, version) "
            "SELECT 1000000 + i, 10 + i %% 490, 1 FROM generate_series(1, %s) i",
            (EXISTING,),
        )
    with tempfile.TemporaryDirectory() as folder:
        warehouse = str(Path(folder) / "warehouse.duckdb")
        shared = ["--dsn", dsn, "--warehouse", warehouse]
        copy = [sys.executable, "-m", "pullplug.first_copy", *shared, "--method", method]
        writer = Writer(dsn, seed)
        writer.start()
        time.sleep(1)
        if crash_step:
            code = subprocess.run([*copy, "--crash-step", crash_step], check=False).returncode
            if code not in KILLED_ITSELF:
                raise RuntimeError(f"The copy ended by itself with code {code}")
        subprocess.run(copy, check=True, timeout=120)
        time.sleep(1)
        writer.finish()
        follow = [sys.executable, "-m", "pullplug.pipeline", *shared, "--design", "checkpoint"]
        subprocess.run([*follow, "--drain"], check=True, timeout=120)
        result = compare(dsn, warehouse)
    return {k: result[k] for k in ("orders", "wrong_orders", "revenue", "revenue_error")}
