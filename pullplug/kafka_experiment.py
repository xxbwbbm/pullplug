"""The crash test with Kafka in the middle: kill the bridge, the loader or the broker, and count."""

import argparse
import json
import os
import random
import signal
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from . import bridge, loader
from .experiment import KILLED_ITSELF, _ended_early, _kill, _start, _writing, compare
from .kafka_broker import Broker
from .source import Cluster, reset

SCENARIOS = ["no_crash", *(f"loader_{step}" for step in loader.STEPS),
             *(f"bridge_{step}" for step in bridge.STEPS), "random_time", "broker_crash"]  # fmt: skip


class Part:
    """The bridge or the loader: a program that gets killed and started again."""

    def __init__(self, module: str, errors: Path, *args: str):
        self.command = [sys.executable, "-m", f"pullplug.{module}", *args]
        self.errors = errors
        self.process: subprocess.Popen | None = None

    def start(self, *extra: str) -> None:
        self.process = _start([*self.command, *extra], self.errors)

    def check(self) -> None:
        if self.process.poll() is not None:
            raise _ended_early(self.process.returncode, self.errors)

    def kill(self) -> None:
        _kill(self.process, self.errors)  # an error if it was already dead

    def wait(self, *expected: int) -> None:
        if self.process.wait(timeout=120) not in expected:
            raise _ended_early(self.process.returncode, self.errors)

    def drain(self) -> None:
        """Let it finish its batch, then start it once more to handle everything that is left."""
        if self.process.poll() is None:
            self.process.terminate()
            self.wait(0, -signal.SIGTERM)  # the second when it had only just been started
        else:
            self.wait(*KILLED_ITSELF)  # anything else is a failure that a restart would hide
        self.start("--drain")
        self.wait(0)

    def clean_up(self) -> None:
        if self.process and self.process.poll() is None:
            self.process.kill()
            self.process.wait()


def applies(design: str, scenario: str) -> bool:
    """The designs that store their offset in the warehouse never commit it to Kafka."""
    return not (design.startswith("stored") and scenario == "loader_after_commit")


def run(dsn: str, broker: Broker, designs: list[str], scenario: str, crashes: int,
        seed: int) -> dict[str, dict]:  # fmt: skip
    """One bridge, and one loader per design. All loaders read the same topic at the same time."""
    rng = random.Random(seed)
    reset(dsn)
    topic = broker.new_topic()
    shared = ["--broker", broker.address, "--topic", topic]
    with tempfile.TemporaryDirectory() as folder, _writing(dsn, seed) as writer:
        source = Part("bridge", Path(folder) / "bridge.txt", "--dsn", dsn, *shared)
        warehouses = {design: str(Path(folder) / f"{design}.duckdb") for design in designs}
        loaders = [
            Part("loader", Path(folder) / f"{design}.txt", "--warehouse", path, "--design", design,
                 *shared) for design, path in warehouses.items()
        ]  # fmt: skip
        try:
            counts = _crash(source, loaders, broker, topic, scenario, crashes, rng)
            writer.finish()
            for part in [source, *loaders]:  # in this order: a loader stops at the end of the topic
                part.drain()
        finally:
            for part in [source, *loaders]:
                part.clean_up()
        results = {d: counts | compare(dsn, path) for d, path in warehouses.items()}
    messages = broker.count_messages(topic)
    return {d: r | {"sent_again": messages - r["changes"]} for d, r in results.items()}


def _crash(source: Part, loaders: list[Part], broker: Broker, topic: str, scenario: str,
           crashes: int, rng: random.Random) -> dict:  # fmt: skip
    """Returns how often each design was hit, by a kill of its own loader or of the bridge."""
    kills = broker_crashes = 0
    groups = {"bridge": [source], "loader": loaders}
    victim, _, step = scenario.partition("_")
    others = [part for name, group in groups.items() if name != victim for part in group]
    for part in others:
        part.start()
    if scenario == "no_crash":
        time.sleep(4)
    elif scenario == "broker_crash":
        for _ in range(crashes):
            _wait_for_more(broker, topic)
            time.sleep(rng.uniform(0.2, 0.7))
            for part in others:  # everything must live through it
                part.check()
            broker.crash()
            broker_crashes += 1
        _wait_for_more(broker, topic)
    elif scenario == "random_time":
        for _ in range(crashes):
            time.sleep(rng.uniform(0.4, 1))
            for part in rng.choice(list(groups.values())):
                part.kill()
                part.start()
            kills += 1
    else:
        for _ in range(crashes):
            batch = str(rng.randint(1, 3))
            for part in groups[victim]:
                part.start("--crash-step", step, "--crash-batch", batch)
            for part in groups[victim]:
                part.wait(*KILLED_ITSELF)
            for part in others:
                part.check()
            kills += 1
    return {"kills": kills, "broker_crashes": broker_crashes}


def _wait_for_more(broker: Broker, topic: str) -> None:
    """Wait until new changes reach the topic, so that a crash interrupts something."""
    before = broker.count_messages(topic)
    deadline = time.monotonic() + 60
    while broker.count_messages(topic) == before:
        if time.monotonic() > deadline:
            raise RuntimeError("No new changes reached Kafka for 60 seconds")
        time.sleep(0.05)


def add_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--design", choices=loader.DESIGNS, default="stored_lsn")
    parser.add_argument("--scenario", choices=SCENARIOS, default="random_time")
    parser.add_argument("--crashes", type=int, help="5 for one run, 20 per run with --all")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--all", action="store_true", help="run everything, save docs/kafka.json")
    parser.add_argument("--runs", type=int, default=3, help="how many runs of each with --all")


def main(args: argparse.Namespace) -> int:
    if args.all:
        return measure(args.crashes or 20, args.runs)
    if not applies(args.design, args.scenario):
        print(f"{args.design} commits nothing to Kafka, so it cannot crash after that",
              file=sys.stderr)  # fmt: skip
        return 2  # 1 means damage
    dsn = os.environ.get("PULLPLUG_DSN")
    with _servers(dsn) as (dsn, broker):
        results = run(dsn, broker, [args.design], args.scenario, args.crashes or 5, args.seed)
    result = results[args.design]
    for key, value in result.items():
        print(f"{key.replace('_', ' '):17}{value:>10,}")
    return 1 if result["lost"] or result["repeated"] or result["revenue_error"] else 0


@contextmanager
def _servers(dsn: str | None = None) -> Iterator[tuple[str, Broker]]:
    """A Postgres, unless there is one to use, and a Kafka broker. Both are gone afterwards."""
    broker = Broker()
    try:
        cluster = None if dsn else Cluster()
        try:
            yield dsn or cluster.dsn, broker
        finally:
            if cluster:
                cluster.close()
    finally:
        broker.close()


def measure(crashes: int, runs: int) -> int:
    """Every design in every scenario. A broker crash takes long, so there are half as many."""
    cells: dict[str, dict] = {}
    with _servers() as (dsn, broker):
        for seed in range(1, runs + 1):
            for scenario in SCENARIOS:
                count = crashes // 2 if scenario == "broker_crash" else crashes
                designs = [d for d in loader.DESIGNS if applies(d, scenario)]
                for design, result in run(dsn, broker, designs, scenario, count, seed).items():
                    print(seed, design, scenario, result, flush=True)
                    # Errors stay apart: opposite signs must not cancel out.
                    error = result.pop("revenue_error")
                    cell = cells.setdefault(f"{design}|{scenario}", {"revenue_errors": []})
                    cell["revenue_errors"].append(error)
                    for key, value in result.items():
                        cell[key] = cell.get(key, 0) + int(value)
    report = {"crashes_per_run": crashes, "broker_crashes_per_run": crashes // 2, "runs": runs,
              "cells": cells}  # fmt: skip
    Path("docs/kafka.json").write_text(json.dumps(report, indent=1))
    return 0
