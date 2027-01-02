"""Read the change log of Postgres and send every change to a Kafka topic.

Postgres may forget a change only after Kafka has confirmed it, so the slot moves last. A bridge that
is killed in between sends the same changes again. The idempotent producer does not prevent that. It
only recognises its own retries, and a restarted bridge is a new producer.

Run as its own process, so a kill is a real kill.
"""

import argparse
import json
import signal
import threading
import time

import psycopg

from .kafka_broker import CLIENT, kafka
from .pgoutput import Change, Decoder, Transaction, lsn_text
from .pipeline import PUBLICATION, SLOT, Plug

STEPS = ["after_read", "after_send", "after_ack"]
BATCH = 40  # log messages per batch, about 13 changes; Postgres never splits a transaction


def encode(lsn: int, number: int, change: Change) -> bytes:
    """One message: the change, and its place in the source."""
    return json.dumps({"lsn": lsn, "number": number, **vars(change)}).encode()


def decode(message: bytes) -> tuple[tuple[int, int], Change]:
    fields = json.loads(message)
    return (fields.pop("lsn"), fields.pop("number")), Change(**fields)


class Bridge:
    def __init__(self, dsn: str, broker: str, topic: str, plug: Plug):
        self.pg = psycopg.connect(dsn, autocommit=True)
        self.topic, self.plug = topic, plug
        # A change that fails while a later one arrives would be skipped as old when it is sent
        # again, and so be lost for good. Hence no time limit, and a stop at any other failure.
        self.producer = kafka.Producer(CLIENT | {
            "bootstrap.servers": broker,
            "enable.idempotence": True,  # includes acks=all and keeps the order when it retries
            "message.timeout.ms": 0,
            "enable.gapless.guarantee": True,
            "queue.buffering.max.messages": 0,  # no limit, one transaction can be very long
        })  # fmt: skip

    def step(self) -> bool:
        """Handle one batch. Returns False when the source had nothing new."""
        batch = self._read()
        if not batch:
            return False
        self.plug.count += 1
        self.plug.at("after_read")
        self._send(batch)
        self.plug.at("after_send")
        lsn = lsn_text(batch[-1].end_lsn)
        self.pg.execute("SELECT pg_replication_slot_advance(%s, %s)", (SLOT, lsn))
        self.plug.at("after_ack")
        return True

    def _read(self) -> list[Transaction]:
        rows = self.pg.execute(
            "SELECT data FROM pg_logical_slot_peek_binary_changes(%s, NULL, %s, "
            "'proto_version', '1', 'publication_names', %s)",
            (SLOT, BATCH, PUBLICATION),
        ).fetchall()
        decoder = Decoder()
        return [t for (data,) in rows if (t := decoder.feed(data))]

    def _send(self, batch: list[Transaction]) -> None:
        """Send a batch and wait until the broker has confirmed all of it."""
        for t in batch:
            for number, change in enumerate(t.changes):
                value = encode(t.end_lsn, number, change)
                self.producer.produce(self.topic, value, partition=0, on_delivery=_check)
        self.producer.flush()


def _check(error, _message) -> None:
    if error:
        raise kafka.KafkaException(error)  # comes out of flush()


def stop_on_sigterm() -> threading.Event:
    """Ask for the batch in progress to be finished before this process ends."""
    stopping = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stopping.set())
    return stopping


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dsn", required=True)
    parser.add_argument("--broker", required=True)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--crash-step", choices=STEPS)
    parser.add_argument("--crash-batch", type=int, default=1)
    parser.add_argument("--drain", action="store_true", help="stop once the source has no changes")
    args = parser.parse_args()
    stopping = stop_on_sigterm()
    bridge = Bridge(args.dsn, args.broker, args.topic, Plug(args.crash_step, args.crash_batch))
    while not stopping.is_set():
        try:
            busy = bridge.step()
        except psycopg.errors.ObjectInUse:  # the killed process has not let go of the slot yet
            busy = True
            time.sleep(0.02)
        if not busy:
            if args.drain:
                return
            time.sleep(0.01)


if __name__ == "__main__":
    main()
