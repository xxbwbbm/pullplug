"""Kafka in the middle. The tests at the end need a broker and are skipped when there is none."""

import os
import subprocess
import sys
from types import SimpleNamespace

import duckdb
import pytest

from pullplug import bridge, kafka_broker
from pullplug.bridge import decode, encode
from pullplug.experiment import KILLED_ITSELF
from pullplug.kafka_experiment import Part, run
from pullplug.loader import patiently, skip_seen
from pullplug.pgoutput import Change
from pullplug.pipeline import Plug

TYPES = {"id": 20, "amount": 20, "note": 25}
ROW = {"id": "9223372036854775807", "amount": "-9223372036854775808", "note": None}
ODD = {"id": "1", "amount": "0.10000000000000000000000000000000001",
       "note": 'quote " backslash \\ tab \t line \r\n \u2028 zero \\u0000 Ti\u1ebfng Vi\u1ec7t \U0001f600 null'}  # fmt: skip


@pytest.mark.parametrize("change", [
    pytest.param(Change("I", None, ROW, TYPES), id="insert with the largest numbers and NULL"),
    pytest.param(Change("I", None, ODD, TYPES), id="insert with unusual text"),
    pytest.param(Change("I", None, ROW | {"note": ""}, TYPES), id="empty text is not NULL"),
    pytest.param(Change("U", ROW, ODD, TYPES), id="update that changes the id"),
    pytest.param(Change("D", ODD, None, TYPES), id="delete"),
    pytest.param(Change("I", None, {'a "b"': "1"}, {'a "b"': 16}), id="unusual column name"),
    pytest.param(Change("T", None, None), id="truncate"),
])  # fmt: skip
def test_a_change_survives_the_trip(change):
    place, arrived = decode(encode(2**62 + 1, 7, change))
    assert place == (2**62 + 1, 7)
    assert arrived == change
    assert list(arrived.types) == list(change.types)  # new columns are added in this order


@pytest.mark.parametrize("done, places, kept, end", [
    pytest.param((0, 0), [(5, 0), (5, 1)], [(5, 0), (5, 1)], (5, 1), id="all new"),
    pytest.param((5, 1), [(5, 0), (5, 1)], [], (5, 1), id="all seen"),
    pytest.param((5, 1), [(5, 1), (5, 2), (6, 0)], [(5, 2), (6, 0)], (6, 0),
                 id="stopped inside a transaction"),
    pytest.param((5, 1), [(6, 0), (6, 1), (6, 0), (6, 1), (7, 0)], [(6, 0), (6, 1), (7, 0)], (7, 0),
                 id="sent twice within one batch"),
    pytest.param((5, 9), [(5, 10)], [(5, 10)], (5, 10), id="numbers are not compared as text"),
    pytest.param((5, 1), [], [], (5, 1), id="nothing"),
])  # fmt: skip
def test_skip_seen(done, places, kept, end):
    changes, now = skip_seen([(place, None) for place in places], done)
    assert ([place for place, _ in changes], now) == (kept, end)


def test_a_part_that_died_by_itself_is_an_error(tmp_path):
    part = Part("loader", tmp_path / "errors.txt")  # ends at once, because it gets no arguments
    for count_it in (part.kill, part.check, lambda: part.wait(*KILLED_ITSELF)):
        part.start()
        part.process.wait(timeout=60)
        with pytest.raises(RuntimeError, match="arguments are required"):
            count_it()
    part.command = [sys.executable, "-c", ""]  # starting it again works, which must not hide it
    with pytest.raises(RuntimeError, match="arguments are required"):
        part.drain()


def test_a_part_that_has_only_just_started_can_be_stopped(tmp_path):
    part = Part("bridge", tmp_path / "errors.txt")
    part.start()
    with pytest.raises(RuntimeError, match="arguments are required"):  # so it did start again
        part.drain()


def test_a_missing_client_or_broker_is_explained(monkeypatch):
    monkeypatch.setenv("KAFKA_HOME", "/nowhere")
    monkeypatch.setattr(kafka_broker, "kafka", kafka_broker.kafka or object())
    with pytest.raises(RuntimeError, match="Set KAFKA_HOME"):
        kafka_broker.Broker()
    monkeypatch.setattr(kafka_broker, "kafka", None)
    with pytest.raises(RuntimeError, match="pip install"):
        kafka_broker.Broker()


def test_the_bridge_never_sends_past_a_failed_change(cluster, monkeypatch):
    # With a time limit, a broker that hangs for longer makes stored_lsn lose changes.
    monkeypatch.setattr(bridge, "kafka", SimpleNamespace(Producer=dict))
    settings = bridge.Bridge(cluster.dsn, "broker", "topic", Plug(None, 0)).producer
    assert settings["message.timeout.ms"] == 0
    assert settings["enable.idempotence"] and settings["enable.gapless.guarantee"]


def test_the_loader_waits_for_a_broker_that_is_still_starting():
    kafka = pytest.importorskip("confluent_kafka")
    code = kafka.KafkaError
    refused = SimpleNamespace(error=code(code.NOT_COORDINATOR))
    answers = [code(code.COORDINATOR_LOAD_IN_PROGRESS), [refused], [SimpleNamespace(error=None)]]

    def request():
        answer = answers.pop(0)
        if isinstance(answer, list):
            return answer
        raise kafka.KafkaException(answer)

    assert patiently(request).error is None
    answers.append([SimpleNamespace(error=code(code.GROUP_AUTHORIZATION_FAILED))])
    with pytest.raises(kafka.KafkaException):  # waiting would not help
        patiently(request)


@pytest.fixture(scope="module")
def broker():
    if "KAFKA_HOME" not in os.environ:  # once it is set, a broker that is missing is a failure
        pytest.skip("KAFKA_HOME is not set")
    b = kafka_broker.Broker()
    yield b
    b.close()


def test_each_order_of_write_and_commit_has_its_own_damage(cluster, broker):
    designs = ["commit_first", "write_first"]
    results = run(cluster.dsn, broker, designs, "loader_during_write", 1, 1)
    assert [results[d]["lost"] > 0 for d in designs] == [True, False]
    results = run(cluster.dsn, broker, designs, "loader_after_write", 1, 1)
    assert [results[d]["repeated"] > 0 for d in designs] == [False, True]
    assert results["write_first"]["sent_again"] == 0  # the bridge did nothing wrong


def test_only_the_place_in_the_source_stops_repeats_of_a_killed_bridge(cluster, broker):
    results = run(cluster.dsn, broker, ["stored_offset", "stored_lsn"], "bridge_after_send", 2, 1)
    offset, lsn = results["stored_offset"], results["stored_lsn"]
    assert offset["kills"] == lsn["kills"] == 2
    assert offset["sent_again"] == lsn["sent_again"] > 0
    assert (offset["lost"], offset["repeated"]) == (0, offset["sent_again"])
    assert (lsn["lost"], lsn["repeated"], lsn["revenue_error"]) == (0, 0, 0)


def test_a_broker_crash_loses_nothing(cluster, broker):
    before = broker.process
    result = run(cluster.dsn, broker, ["stored_lsn"], "broker_crash", 1, 1)["stored_lsn"]
    assert (result["kills"], result["broker_crashes"]) == (0, 1)
    assert before.returncode == -9 and broker.process.poll() is None
    assert (result["lost"], result["repeated"], result["revenue_error"]) == (0, 0, 0)


def test_every_kind_of_change_arrives_once(cluster, pg, broker, tmp_path):
    topic, warehouse = broker.new_topic(), str(tmp_path / "warehouse.duckdb")
    load = ["loader", "--warehouse", warehouse, "--design", "stored_lsn"]

    def start(part, *args, topic=topic):
        command = [sys.executable, "-m", f"pullplug.{part}", "--broker", broker.address,
                   "--topic", topic, *args]  # fmt: skip
        return subprocess.run(command, check=False, timeout=60).returncode

    for statement in [
        "INSERT INTO orders (id, amount, version) VALUES (1, 10, 1), (2, 20, 1)",
        "TRUNCATE orders",
        "INSERT INTO orders (id, amount, version) VALUES (3, 30, 1), (4, 40, 1)",
        "ALTER TABLE orders ADD COLUMN note text",
        "UPDATE orders SET id = 5, version = 2, note = 'first\n\"second\"' WHERE id = 3",
        "DELETE FROM orders WHERE id = 4",
        "INSERT INTO orders (id, amount, version) VALUES (4, 41, 1)",
    ]:
        pg.execute(statement)
    assert start("bridge", "--dsn", cluster.dsn, "--crash-step", "after_send") == -9
    assert start(*load, "--crash-step", "after_write") == -9
    assert start("bridge", "--dsn", cluster.dsn, "--drain") == 0
    assert start(*load, "--drain") == 0
    assert broker.count_messages(topic) == 2 * 8
    with duckdb.connect(warehouse, read_only=True) as wh:
        orders = wh.execute("SELECT id, amount, note FROM orders ORDER BY id").fetchall()
        assert orders == [(4, 41, None), (5, 30, 'first\n"second"')]
        assert wh.execute("SELECT revenue FROM totals").fetchone()[0] == 71
        assert wh.execute("SELECT count(*) FROM events").fetchone()[0] == 7  # no row for a truncate
    # A topic that is shorter than the stored offset has lost messages. That must not look finished.
    assert start(*load, "--drain", topic=broker.new_topic()) == 1
