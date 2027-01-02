"""Measure how fast each design works off a backlog, and how much the batch size matters.

The backlog is made once. Every run reads that same log again with a copied replication slot and
writes to a new warehouse, in a process of its own. The time runs from the first read until nothing
is left, without starting Python. A run that lost or repeated anything is an error, not a result.
"""

import json
import statistics
import tempfile
import time
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import get_context
from pathlib import Path

import psycopg

from .experiment import compare
from .pipeline import BATCH, DESIGNS, SLOT, Pipeline, Plug
from .source import Cluster, reset

LOG_DESIGNS = [design for design in DESIGNS if design != "polling"]
BATCHES = sorted({40, 400, 4_000, 40_000, BATCH})
MANY = 1_000_000  # changes waiting when memory is measured
BACKLOG = "backlog"  # a slot that stays at the start of the backlog

# Each round adds 2 orders, changes 2 recent ones and, every second time, deletes an older one.
ROUNDS = """
DO $$
DECLARE top bigint := (SELECT coalesce(max(id), 0) FROM orders); a bigint; b bigint;
BEGIN
    PERFORM setseed(0.5);
    FOR i IN 1..{rounds} LOOP
        INSERT INTO orders (id, amount, version)
            SELECT top + n, 10 + random() * 490, 1 FROM generate_series(1, 2) n;
        top := top + 2;
        a := top - (random() * 200)::int;
        b := top - (random() * 200)::int;
        UPDATE orders SET amount = 10 + random() * 490, version = version + 1, updated_at = now()
            WHERE id IN (a, b);
        IF i % 2 = 0 THEN
            a := top - 200 - (random() * 200)::int;
            DELETE FROM orders WHERE id = a;
        END IF;
        {commit}
    END LOOP;
END $$
"""
CHANGES_PER_ROUND = 4.4
PARTS = 10


def make_backlog(dsn: str, changes: int, one_transaction: bool = False) -> None:
    """Fill the log with about this many changes, in transactions of a few rows or in a single one.

    Postgres reads from its last restart point again for every batch. A running server sets a new one
    every 15 seconds or so, which a backlog made in a few seconds would miss, so each part ends with
    a checkpoint, which sets one too.
    """
    reset(dsn)
    rounds = int(changes / CHANGES_PER_ROUND)
    parts, commit = (1, "") if one_transaction else (PARTS, "COMMIT;")
    with psycopg.connect(dsn, autocommit=True) as pg:
        pg.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                   "WHERE slot_name = %s", (BACKLOG,))  # fmt: skip
        pg.execute("SELECT pg_copy_logical_replication_slot(%s, %s)", (SLOT, BACKLOG))
        pg.execute("SET synchronous_commit = off")
        for _ in range(parts):
            pg.execute(ROUNDS.format(rounds=rounds // parts, commit=commit))
            pg.execute("CHECKPOINT")


def drain(dsn: str, design: str, batch: int) -> dict:
    """Work off the whole backlog once, and check the result."""
    with psycopg.connect(dsn, autocommit=True) as pg:
        pg.execute("SELECT pg_drop_replication_slot(%s)", (SLOT,))
        pg.execute("SELECT pg_copy_logical_replication_slot(%s, %s)", (BACKLOG, SLOT))
    with tempfile.TemporaryDirectory() as folder:
        warehouse = str(Path(folder) / "warehouse.duckdb")
        with ProcessPoolExecutor(1, mp_context=get_context("spawn")) as pool:
            seconds, megabytes = pool.submit(_drain, dsn, warehouse, design, batch).result()
        result = compare(dsn, warehouse)
    if any(result[k] for k in ("lost", "repeated", "wrong_orders", "revenue_error")):
        raise RuntimeError(f"{design} with batches of {batch} went wrong: {result}")
    return {"changes": result["changes"], "seconds": seconds, "peak_mb": megabytes}


def _drain(dsn: str, warehouse: str, design: str, batch: int) -> tuple[float, int | None]:
    pipeline = Pipeline(dsn, warehouse, design, Plug(None, 0), batch)
    start = time.perf_counter()
    while pipeline.step():
        pass
    return time.perf_counter() - start, _peak_memory()


def _peak_memory() -> int | None:
    """In megabytes, on Linux. getrusage() would count the memory of the parent process as well."""
    status = Path("/proc/self/status")
    if not status.exists():
        return None
    return int(status.read_text().split("VmHWM:")[1].split()[0]) // 1024


def measure_speed(changes: int, runs: int) -> int:
    cells = {f"{design}|{batch}": [] for batch in BATCHES for design in LOG_DESIGNS}
    memory = {}
    cluster = Cluster()
    try:
        make_backlog(cluster.dsn, changes)
        for run in range(runs):
            # Everything once per round, and back again in the next one, so that a busy moment of
            # the computer does not hit one design only.
            for cell in list(cells)[:: -1 if run % 2 else 1]:
                design, batch = cell.split("|")
                cells[cell].append(result := drain(cluster.dsn, design, int(batch)))
                print(run + 1, design, batch, result, flush=True)
        for name in ("small transactions", "one transaction"):
            make_backlog(cluster.dsn, MANY, one_transaction=name == "one transaction")
            memory[name] = drain(cluster.dsn, "checkpoint", BATCH)
            print(name, memory[name], flush=True)
    finally:
        cluster.close()
    report = {"default_batch": BATCH, "runs": runs, "cells": cells, "memory": memory}
    Path("docs/speed.json").write_text(json.dumps(report, indent=1))
    print("\n" + summary(report))
    return 0


def summary(report: dict) -> str:
    """The Markdown table for the README, and the memory that a large backlog needs."""
    lines = [
        f"| Batch | {' | '.join(LOG_DESIGNS)} | Extra time for checkpoint |",
        "|---" * (len(LOG_DESIGNS) + 2) + "|",
    ]
    for batch in BATCHES:
        runs = {design: report["cells"][f"{design}|{batch}"] for design in LOG_DESIGNS}
        row = [f"{batch:,}" + (" (default)" if batch == report["default_batch"] else "")]
        for results in runs.values():
            row.append(_median_and_range([r["changes"] / r["seconds"] for r in results], ",.0f"))
        # Compared within each round, because both runs then met a similarly busy computer.
        pairs = zip(runs["checkpoint"], runs["write_first"])
        row.append(_median_and_range([a["seconds"] / b["seconds"] - 1 for a, b in pairs], "+.0%"))
        lines.append(f"| {' | '.join(row)} |")
    lines.append("")
    for name, result in report["memory"].items():
        lines.append(f"{result['changes']:,} changes in {name}: {result['seconds']:.0f} seconds, "
                     f"{result['peak_mb']} MB at most")  # fmt: skip
    return "\n".join(lines)


def _median_and_range(values: list[float], form: str) -> str:
    return f"{statistics.median(values):{form}} ({min(values):{form}} to {max(values):{form}})"
