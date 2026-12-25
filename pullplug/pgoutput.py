"""Read pgoutput, the binary change format built into Postgres.

Only the messages this project needs are decoded. Format reference:
https://www.postgresql.org/docs/current/protocol-logicalrep-message-formats.html
"""

import struct
from dataclasses import dataclass, field


@dataclass
class Change:
    op: str  # I, U or D
    old: dict | None
    new: dict | None


@dataclass
class Transaction:
    end_lsn: int
    changes: list[Change] = field(default_factory=list)


class Decoder:
    def __init__(self):
        self.columns: dict[int, list[str]] = {}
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
        names = []
        for _ in range(count):
            end = body.index(0, pos + 1)
            names.append(body[pos + 1 : end].decode())
            pos = end + 9  # zero byte, type id, type modifier
        self.columns[relation] = names

    def _change(self, kind: str, body: bytes) -> Change:
        names = self.columns[struct.unpack_from("!I", body)[0]]
        pos, rows = 4, {}
        while pos < len(body):
            tag = chr(body[pos])  # N = new row, O or K = old row
            rows[tag], pos = self._row(names, body, pos + 1)
        return Change(kind, rows.get("O") or rows.get("K"), rows.get("N"))

    @staticmethod
    def _row(names: list[str], body: bytes, pos: int) -> tuple[dict, int]:
        count = struct.unpack_from("!H", body, pos)[0]
        pos += 2
        row = {}
        for name in names[:count]:
            tag = chr(body[pos])
            pos += 1
            if tag == "t":
                size = struct.unpack_from("!I", body, pos)[0]
                row[name] = body[pos + 4 : pos + 4 + size].decode()
                pos += 4 + size
            else:  # n = null, u = large value that did not change
                row[name] = None
        return row, pos


def lsn_text(lsn: int) -> str:
    return f"{lsn >> 32:X}/{lsn & 0xFFFFFFFF:X}"
