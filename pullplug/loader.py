"""Read the topic and write to the warehouse, in four designs that remember progress differently.

commit_first   commits the Kafka offset, then writes
write_first    writes, then commits the Kafka offset
stored_offset  saves the offset in the same transaction as the data, and starts from there
stored_lsn     also saves the place in the source, and skips every change at or before it

Run as its own process, so a kill is a real kill.
"""

import argparse
import time
from collections.abc import Callable

import duckdb

from .bridge import decode, stop_on_sigterm
from .kafka_broker import CLIENT, kafka
from .pgoutput import Change
from .pipeline import WAREHOUSE, Pipeline, Plug

DESIGNS = ["commit_first", "write_first", "stored_offset", "stored_lsn"]
STEPS = ["after_read", "during_write", "after_write", "after_commit"]
NOT_READY = ("COORDINATOR_LOAD_IN_PROGRESS", "COORDINATOR_NOT_AVAILABLE", "NOT_COORDINATOR")
BATCH = 13  # changes per batch, about as many as the pipeline without Kafka takes

PROGRESS = """
CREATE TABLE IF NOT EXISTS kafka_progress (next_offset BIGINT, lsn BIGINT, number BIGINT);
INSERT INTO kafka_progress SELECT 0, 0, 0 WHERE NOT EXISTS (FROM kafka_progress);
"""


class Loader(Pipeline):
    """Writes like the pipeline, but reads from Kafka."""

    def __init__(self, broker: str, topic: str, warehouse: str, design: str, plug: Plug):
        self.wh = duckdb.connect(warehouse)
        self.wh.execute(WAREHOUSE + PROGRESS)
        self.topic, self.design, self.plug = topic, design, plug
        self.stores = design in ("stored_offset", "stored_lsn")
        self.consumer = kafka.Consumer(CLIENT | {
            "bootstrap.servers": broker,
            "group.id": f"{topic}-{design}",  # several loaders can read one topic
            "enable.auto.commit": False,
            "auto.offset.reset": "error",  # never jump over messages without a word
        })  # fmt: skip
        if self.stores:
            self.next = self.wh.execute("SELECT next_offset FROM kafka_progress").fetchone()[0]
        else:
            place = [kafka.TopicPartition(topic, 0)]
            committed = patiently(lambda: self.consumer.committed(place, timeout=60))
            self.next = max(0, committed.offset)  # below zero when nothing was committed yet
        # Taking the partition by hand leaves out the group, which would wait 45 seconds for a
        # killed member before it gives the partition to the next one.
        self.consumer.assign([kafka.TopicPartition(topic, 0, self.next)])

    def step(self) -> bool:
        """Handle one batch. Returns False when no message arrived for a moment."""
        messages = self.consumer.consume(BATCH, timeout=0.05)
        if not messages:
            return False
        for message in messages:
            if message.error():
                raise kafka.KafkaException(message.error())
        self.next = messages[-1].offset() + 1
        self.plug.count += 1
        self.plug.at("after_read")
        if self.design == "commit_first":
            self._commit()
        self._write([message.value() for message in messages])
        if self.design == "write_first":
            self._commit()
        return True

    def at_end(self) -> bool:
        partition = kafka.TopicPartition(self.topic, 0)
        return self.next == self.consumer.get_watermark_offsets(partition, timeout=60)[1]

    def _commit(self) -> None:
        place = [kafka.TopicPartition(self.topic, 0, self.next)]
        patiently(lambda: self.consumer.commit(offsets=place, asynchronous=False))
        self.plug.at("after_commit")

    def _write(self, messages: list[bytes]) -> None:
        changes = [decode(message) for message in messages]
        self.wh.execute("BEGIN")
        if self.design == "stored_lsn":
            done = self.wh.execute("SELECT lsn, number FROM kafka_progress").fetchone()
            changes, (lsn, number) = skip_seen(changes, done)
            self.wh.execute("UPDATE kafka_progress SET lsn = ?, number = ?", [lsn, number])
        self._apply([change for _, change in changes])
        if self.stores:
            self.wh.execute("UPDATE kafka_progress SET next_offset = ?", [self.next])
        self.wh.execute("COMMIT")
        self.plug.at("after_write")


def patiently(request: Callable[[], list]) -> "kafka.TopicPartition":
    """Repeat a request about offsets while a broker that has just started is not ready for it."""
    while True:
        try:
            partition = request()[0]
            if partition.error:
                raise kafka.KafkaException(partition.error)
            return partition
        except kafka.KafkaException as error:
            if error.args[0].name() not in NOT_READY:
                raise
            time.sleep(0.1)


Placed = tuple[tuple[int, int], Change]  # a change with its place in the source


def skip_seen(changes: list[Placed], done: tuple[int, int]) -> tuple[list[Placed], tuple[int, int]]:
    """Leave out every change at or before `done`, and return the new `done` as well.

    It moves along with each change, because one batch can hold the same changes twice.
    """
    new = []
    for place, change in changes:
        if place > done:
            new.append((place, change))
            done = place
    return new, done


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--broker", required=True)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--warehouse", required=True)
    parser.add_argument("--design", choices=DESIGNS, required=True)
    parser.add_argument("--crash-step", choices=STEPS)
    parser.add_argument("--crash-batch", type=int, default=1)
    parser.add_argument("--drain", action="store_true", help="stop at the end of the topic")
    args = parser.parse_args()
    stopping = stop_on_sigterm()
    plug = Plug(args.crash_step, args.crash_batch)
    loader = Loader(args.broker, args.topic, args.warehouse, args.design, plug)
    while not stopping.is_set():
        if not loader.step() and args.drain and loader.at_end():
            return


if __name__ == "__main__":
    main()
