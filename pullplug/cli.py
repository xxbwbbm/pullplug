"""Command line: run one scenario, or measure every design in every scenario."""

import argparse
import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from . import kafka_experiment
from .experiment import SCENARIOS, applies, run, run_first_copy
from .first_copy import COPY_STEPS, METHODS
from .pipeline import DESIGNS
from .source import Cluster
from .speed import measure_speed

SUMMED = ["kills", "postgres_crashes", "changes", "lost", "repeated", "orders", "wrong_orders",
          "revenue"]  # fmt: skip


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="pullplug", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    one = sub.add_parser("run", help="run one design in one scenario")
    one.add_argument("--design", choices=DESIGNS, default="checkpoint")
    one.add_argument("--scenario", choices=SCENARIOS, default="random_time")
    one.add_argument("--crashes", type=int, default=5)
    one.add_argument("--seed", type=int, default=1)
    every = sub.add_parser("measure", help="run everything and rebuild docs/report.json")
    every.add_argument("--crashes", type=int, default=20)
    every.add_argument("--runs", type=int, default=3)
    copy = sub.add_parser("first-copy", help="compare three ways to copy existing rows first")
    copy.add_argument("--runs", type=int, default=5)
    speed = sub.add_parser("speed", help="measure changes per second and rebuild docs/speed.json")
    speed.add_argument("--changes", type=int, default=100_000)
    speed.add_argument("--runs", type=int, default=5)
    kafka = sub.add_parser("kafka", help="the crash test with Kafka between the two databases")
    kafka_experiment.add_arguments(kafka)
    args = parser.parse_args(argv)

    if args.command == "measure":
        return measure(args.crashes, args.runs)
    if args.command == "first-copy":
        return measure_first_copy(args.runs)
    if args.command == "speed":
        return measure_speed(args.changes, args.runs)
    if args.command == "kafka":
        return kafka_experiment.main(args)

    if not applies(args.design, args.scenario):
        parser.error("polling sends no acknowledgement, so it cannot crash after one")
    dsn = os.environ.get("PULLPLUG_DSN")
    if dsn and args.scenario == "source_crash":
        parser.error("source_crash needs its own Postgres, so unset PULLPLUG_DSN")
    cluster = None if dsn else Cluster()
    try:
        dsn = dsn or cluster.dsn
        result = run(dsn, args.design, args.scenario, args.crashes, args.seed, cluster)
    finally:
        if cluster:
            cluster.close()
    for key, value in result.items():
        print(f"{key.replace('_', ' '):17}{value:>10,}")
    return 1 if result["lost"] or result["repeated"] or result["revenue_error"] else 0


def measure(crashes: int, runs: int) -> int:
    jobs = [(d, s) for d in DESIGNS for s in SCENARIOS if applies(d, s)]
    cells: dict[str, dict] = {}

    def work(seed: int) -> list[tuple[str, dict]]:
        cluster = Cluster()
        try:
            out = []
            for design, scenario in jobs:
                result = run(cluster.dsn, design, scenario, crashes, seed, cluster)
                out.append((f"{design}|{scenario}", result))
                print(seed, design, scenario, result, flush=True)
            return out
        finally:
            cluster.close()

    with ThreadPoolExecutor(max_workers=min(runs, os.cpu_count() or 1)) as pool:
        for results in pool.map(work, range(1, runs + 1)):
            for key, result in results:
                cell = cells.setdefault(key, {k: 0 for k in SUMMED} | {"revenue_errors": []})
                for k in SUMMED:
                    cell[k] += int(result[k])
                # Kept apart: errors with opposite signs must not cancel out.
                cell["revenue_errors"].append(result["revenue_error"])
    report = {"crashes_per_run": crashes, "runs": runs, "cells": cells}
    Path("docs/report.json").write_text(json.dumps(report, indent=1))
    return 0


def measure_first_copy(runs: int) -> int:
    cluster = None if os.environ.get("PULLPLUG_DSN") else Cluster()
    dsn = cluster.dsn if cluster else os.environ["PULLPLUG_DSN"]
    report = {}
    try:
        for method in METHODS:
            for step in [None, *COPY_STEPS]:
                results = [run_first_copy(dsn, method, step, seed) for seed in range(1, runs + 1)]
                report[f"{method}|{step or 'no_crash'}"] = results
                orders = sum(r["wrong_orders"] > 0 for r in results)
                revenue = sum(r["revenue_error"] != 0 for r in results)
                print(f"{method:16}{step or 'no_crash':13}orders wrong in {orders} of {runs} runs, "
                      f"revenue wrong in {revenue}", flush=True)  # fmt: skip
    finally:
        if cluster:
            cluster.close()
    Path("docs/first_copy.json").write_text(json.dumps(report, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
