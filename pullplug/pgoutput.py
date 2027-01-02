"""Read pgoutput, the binary change format built into Postgres.

Only the messages this project needs are decoded. Format reference:
https://www.postgresql.org/docs/current/protocol-logicalrep-message-formats.html
"""

import struct
from dataclasses import dataclass, field

# Postgres leaves out a large value that an update did not touch. The old row still has it.
UNCHANGED = object()

UINT16, UINT32 = struct.Struct("!H").unpack_from, struct.Struct("!I").unpack_from
OLD, KEY, NEW, TEXT, LEFT_OUT = b"OKNtu"


@dataclass
class Change:
    op: str  # I, U, D, or T for truncate, which has no rows
    old: dict | None
    new: dict | None
    types: dict[str, int] = field(default_factory=dict)  # column name to Postgres type id


@dataclass
class Transaction:
    end_lsn: int
    changes: list[Change] = field(default_factory=list)


class Decoder:
    def __init__(self):
        self.columns: dict[int, tuple[dict[str, int], list[str]]] = {}
        self.current: list[Change] = []

    def feed(self, data: bytes) -> Transaction | None:
        """Take one message. Returns a transaction once its commit message arrives."""
        kind, body = chr(data[0]), data[1:]
        if kind == "B":
            self.current = []
        elif kind == "R":
            self._relation(body)
        elif kind in "IUD":
            self.current.append(self._change(kind, body))
        elif kind == "T":  # the publication holds one table, so it can only be that one
            self.current.append(Change(kind, None, None))
        elif kind == "C":
            _flags, _commit_lsn, end_lsn, _time = struct.unpack("!bqqq", body[:25])
            return Transaction(end_lsn, self.current)
        return None

    def _relation(self, body: bytes) -> None:
        relation = struct.unpack_from("!I", body)[0]
        pos = body.index(0, 4) + 1  # skip the schema name
        pos = body.index(0, pos) + 1  # skip the table name
        count = struct.unpack_from("!H", body, pos + 1)[0]
        pos += 3
        columns = {}
        for _ in range(count):
            end = body.index(0, pos + 1)
            columns[body[pos + 1 : end].decode()] = struct.unpack_from("!I", body, end + 1)[0]
            pos = end + 9  # zero byte, type id, type modifier
        self.columns[relation] = columns, list(columns)

    def _change(self, kind: str, body: bytes) -> Change:
        columns, names = self.columns[UINT32(body)[0]]
        pos, rows = 4, {}
        while pos < len(body):
            tag = body[pos]  # N = new row, O or K = old row
            rows[tag], pos = self._row(names, body, pos + 1)
        old, new = rows.get(OLD) or rows.get(KEY), rows.get(NEW)
        if new and UNCHANGED in new.values():
            for name in [n for n, value in new.items() if value is UNCHANGED]:
                new[name] = old.get(name) if old else None
        return Change(kind, old, new, columns)

    @staticmethod
    def _row(names: list[str], body: bytes, pos: int) -> tuple[dict, int]:
        count = UINT16(body, pos)[0]
        pos += 2
        row = {}
        for name in names[:count]:
            tag = body[pos]
            pos += 1
            if tag == TEXT:
                start = pos + 4
                pos = start + UINT32(body, pos)[0]
                row[name] = body[start:pos].decode()
            else:
                row[name] = UNCHANGED if tag == LEFT_OUT else None
        return row, pos


def lsn_text(lsn: int) -> str:
    return f"{lsn >> 32:X}/{lsn & 0xFFFFFFFF:X}"
