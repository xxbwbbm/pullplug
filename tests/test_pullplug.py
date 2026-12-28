import struct

import pytest

from pullplug.experiment import SCENARIOS, run, run_first_copy
from pullplug.first_copy import COPY_STEPS
from pullplug.pgoutput import Decoder, lsn_text
from pullplug.source import Cluster


@pytest.fixture(scope="module")
def cluster():
    c = Cluster(5611)
    yield c
    c.close()


def test_lsn_text():
    assert lsn_text(0x16E3778) == "0/16E3778"
    assert lsn_text((2 << 32) + 255) == "2/FF"


def test_decoder_reads_an_update_with_its_old_row():
    def column(name):
        return b"\x00" + name + b"\x00" + struct.pack("!Ii", 20, -1)

    def row(*values):
        cells = b"".join(b"t" + struct.pack("!I", len(v)) + v for v in values)
        return struct.pack("!H", len(values)) + cells

    d = Decoder()
    d.feed(b"B" + b"\x00" * 20)
    d.feed(b"R" + struct.pack("!I", 7) + b"public\x00orders\x00f" + struct.pack("!H", 2)
           + column(b"id") + column(b"amount"))  # fmt: skip
    d.feed(b"U" + struct.pack("!I", 7) + b"O" + row(b"1", b"10") + b"N" + row(b"1", b"25"))
    done = d.feed(b"C" + struct.pack("!bqqq", 0, 90, 100, 0))
    assert done.end_lsn == 100
    assert [(c.op, c.old, c.new) for c in done.changes] == [
        ("U", {"id": "1", "amount": "10"}, {"id": "1", "amount": "25"})
    ]


@pytest.mark.parametrize("scenario", SCENARIOS)
def test_checkpoint_survives(cluster, scenario):
    result = run(cluster.dsn, "checkpoint", scenario, 3, 1, cluster)
    assert result["changes"] > 100
    assert (result["lost"], result["repeated"], result["wrong_orders"]) == (0, 0, 0)
    assert result["revenue_error"] == 0


def test_ack_first_loses_changes(cluster):
    assert run(cluster.dsn, "ack_first", "after_ack", 3, 1)["lost"] > 0


def test_write_first_repeats_changes_but_orders_look_right(cluster):
    result = run(cluster.dsn, "write_first", "after_write", 3, 1)
    assert result["lost"] == 0 and result["repeated"] > 0
    assert result["wrong_orders"] == 0


def test_polling_keeps_deleted_orders_even_without_a_crash(cluster):
    assert run(cluster.dsn, "polling", "no_crash", 0, 1)["wrong_orders"] > 0


@pytest.mark.parametrize("crash_step", [None, *COPY_STEPS])
def test_snapshot_copy_leaves_no_gap(cluster, crash_step):
    result = run_first_copy(cluster.dsn, "snapshot", crash_step, 1)
    assert result["orders"] > 100_000
    assert (result["wrong_orders"], result["revenue_error"]) == (0, 0)


def test_copy_before_slot_loses_changes(cluster):
    assert run_first_copy(cluster.dsn, "copy_then_slot", "after_copy", 1)["wrong_orders"] > 0
