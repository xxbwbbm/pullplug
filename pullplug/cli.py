"""Command line: run one scenario, or measure every design in every scenario."""

import argparse
import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from .experiment import SCENARIOS, applies, run
from .pipeline import DESIGNS
from .source import Cluster

SUMMED = ["crashes", "changes", "lost", "repeated", "orders", "wrong_orders", "revenue"]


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
    args = parser.parse_args(argv)

    if args.command == "measure":
        return measure(args.crashes, args.runs)

    if not applies(args.design, args.scenario):
        parser.error("polling sends no acknowledgement, so it cannot crash after one")
    dsn = os.environ.get("PULLPLUG_DSN")
    if dsn and args.scenario == "source_crash":
        parser.error("source_crash needs its own Postgres, so unset PULLPLUG_DSN")
    cluster = None if dsn else Cluster(5599)
    try:
        dsn = dsn or cluster.dsn
        result = run(dsn, args.design, args.scenario, args.crashes, args.seed, cluster)
    finally:
        if cluster:
            cluster.close()
    for key, value in result.items():
        print(f"{key.replace('_', ' '):14}{value:>10,}")
    return 1 if result["lost"] or result["repeated"] or result["revenue_error"] else 0


def measure(crashes: int, runs: int) -> int:
    jobs = [(d, s) for d in DESIGNS for s in SCENARIOS if applies(d, s)]
    cells: dict[str, dict] = {}

    def work(seed: int) -> list[tuple[str, dict]]:
        cluster = Cluster(5600 + seed)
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


if __name__ == "__main__":
    sys.exit(main())
