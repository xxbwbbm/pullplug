"""Run a design, kill it many times while orders keep changing, then compare both sides."""

import random
import subprocess
import sys
import tempfile
import time
from collections import Counter
from pathlib import Path

import duckdb
import psycopg

from .pipeline import SLOT, STEPS
from .source import Cluster, Writer, reset

EXISTING = 100_000  # orders already in the table before the first copy
SCENARIOS = ["no_crash", *STEPS, "random_time", "source_crash"]


def applies(design: str, scenario: str) -> bool:
    """Polling sends no acknowledgement, so it has no step after one."""
    return not (design == "polling" and scenario == "after_ack")


def run(dsn: str, design: str, scenario: str, crashes: int, seed: int,
        cluster: Cluster | None = None) -> dict:  # fmt: skip
    rng = random.Random(seed)
    reset(dsn)
    with tempfile.TemporaryDirectory() as folder:
        warehouse = str(Path(folder) / "warehouse.duckdb")
        command = [sys.executable, "-m", "pullplug.pipeline", "--dsn", dsn,
                   "--warehouse", warehouse, "--design", design]  # fmt: skip
        writer = Writer(dsn, seed)
        writer.start()
        killed = 0
        if scenario == "no_crash":
            process = subprocess.Popen(command)
            time.sleep(4)
            writer.finish()
            time.sleep(1)  # let it catch up, so nothing is in progress when it stops
            _kill(process)
        while scenario != "no_crash" and killed < crashes:
            if scenario in STEPS:
                extra = ["--crash-step", scenario, "--crash-batch", str(rng.randint(1, 3))]
                code = subprocess.run([*command, *extra], check=False, timeout=60).returncode
                if code in (0, 1):
                    raise RuntimeError(f"The pipeline ended by itself with code {code}")
            else:
                process = subprocess.Popen(command, stderr=subprocess.DEVNULL)
                time.sleep(rng.uniform(0.25, 0.7))  # start-up takes about 0.2 s
                if scenario == "source_crash":
                    with writer.pause:
                        cluster.crash()
                _kill(process)
            killed += 1
        writer.finish()
        subprocess.run([*command, "--drain"], check=True, timeout=120)
        return {"crashes": killed} | compare(dsn, warehouse)


def _kill(process: subprocess.Popen) -> None:
    process.kill()
    process.wait()


def compare(dsn: str, warehouse: str) -> dict:
    with psycopg.connect(dsn) as pg:
        truth = Counter(pg.execute("SELECT op, id, version FROM truth").fetchall())
        source = set(pg.execute("SELECT id, amount, version FROM orders").fetchall())
    with duckdb.connect(warehouse, read_only=True) as wh:
        events = Counter(wh.execute("SELECT op, id, version FROM events").fetchall())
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
            if code in (0, 1):
                raise RuntimeError(f"The copy ended by itself with code {code}")
        subprocess.run(copy, check=True, timeout=120)
        time.sleep(1)
        writer.finish()
        follow = [sys.executable, "-m", "pullplug.pipeline", *shared, "--design", "checkpoint"]
        subprocess.run([*follow, "--drain"], check=True, timeout=120)
        result = compare(dsn, warehouse)
    return {k: result[k] for k in ("orders", "wrong_orders", "revenue", "revenue_error")}
