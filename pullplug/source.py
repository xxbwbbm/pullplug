"""The source database: a small orders table and a writer that keeps changing it."""

import os
import random
import shutil
import socket
import subprocess
import tempfile
import threading
import time
from pathlib import Path

import psycopg

from .pipeline import PUBLICATION, SLOT

SCHEMA = f"""
DROP TABLE IF EXISTS orders, truth;
CREATE TABLE orders (
    id bigint PRIMARY KEY, amount bigint NOT NULL, version bigint NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE orders REPLICA IDENTITY FULL;
-- What really happened, written by a trigger and never sent to the pipeline.
CREATE TABLE truth (op text, id bigint, version bigint);
CREATE OR REPLACE FUNCTION remember() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO truth VALUES (left(TG_OP, 1), coalesce(NEW.id, OLD.id),
                              coalesce(NEW.version, OLD.version));
    RETURN NULL;
END $$;
CREATE TRIGGER remember AFTER INSERT OR UPDATE OR DELETE ON orders
    FOR EACH ROW EXECUTE FUNCTION remember();
DROP PUBLICATION IF EXISTS {PUBLICATION};
CREATE PUBLICATION {PUBLICATION} FOR TABLE orders;
"""


class Cluster:
    """A throwaway Postgres server. Set PULLPLUG_DSN to use a running one instead."""

    def __init__(self):
        found = shutil.which("initdb") or next(
            iter(sorted(Path("/usr/lib/postgresql").glob("*/bin/initdb"), reverse=True)), None
        )
        if not found:
            raise RuntimeError("Postgres not found. Install it, or set PULLPLUG_DSN.")
        self.bin = Path(found).parent
        self.dir = Path(tempfile.mkdtemp(prefix="pullplug-"))
        self.port = _free_port()
        self.dsn = f"host=127.0.0.1 port={self.port} user=postgres dbname=postgres"
        if os.name == "posix" and os.geteuid() == 0:  # Postgres refuses to run as root
            shutil.chown(self.dir, "postgres")
        self._run("initdb", "-D", str(self.dir / "db"), "-U", "postgres", "-A", "trust")
        self.start()

    def _run(self, tool: str, *args: str) -> None:
        cmd = [str(self.bin / tool), *args]
        if os.name == "posix" and os.geteuid() == 0:
            cmd = ["runuser", "-u", "postgres", "--", *cmd]
        subprocess.run(cmd, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, cwd="/")

    def start(self) -> None:
        options = f"-p {self.port} -c wal_level=logical -c listen_addresses=127.0.0.1 -k {self.dir}"
        self._run("pg_ctl", "-D", str(self.dir / "db"), "-o", options, "-w",
                  "-l", str(self.dir / "log"), "start")  # fmt: skip

    def crash(self) -> None:
        """Stop without any shutdown work, then start again and let Postgres recover."""
        self._run("pg_ctl", "-D", str(self.dir / "db"), "-m", "immediate", "-w", "stop")
        self.start()

    def close(self) -> None:
        self._run("pg_ctl", "-D", str(self.dir / "db"), "-m", "immediate", "-w", "stop")
        shutil.rmtree(self.dir, ignore_errors=True)


def _free_port() -> int:
    """Stays below the range that outgoing connections use, so a restart finds the port still free."""
    while True:
        port = random.randrange(20000, 30000)
        with socket.socket() as s:
            try:
                s.bind(("127.0.0.1", port))
                return port
            except OSError:
                continue


def reset(dsn: str) -> None:
    with psycopg.connect(dsn, autocommit=True) as con:
        con.execute(
            "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
            "WHERE slot_name = %s",
            (SLOT,),
        )
        con.execute(SCHEMA)
        con.execute("SELECT pg_create_logical_replication_slot(%s, 'pgoutput')", (SLOT,))


class Writer(threading.Thread):
    """Keeps changing orders until stopped. Some transactions stay open while others commit."""

    def __init__(self, dsn: str, seed: int):
        super().__init__(daemon=True)
        self.dsn, self.random = dsn, random.Random(seed)
        self.stopping = threading.Event()
        self.pause = threading.Lock()  # held while the source is down
        self.next_id = 1
        self.live: list[int] = []
        self.error: Exception | None = None

    def run(self) -> None:
        try:
            while not self.stopping.is_set():
                with self.pause, psycopg.connect(self.dsn) as slow, psycopg.connect(
                    self.dsn, autocommit=True
                ) as fast:
                    for _ in range(5):
                        self._round(slow, fast)
                        time.sleep(0.01)
                time.sleep(0.002)
        except Exception as error:  # noqa: BLE001 - raised again in finish()
            self.error = error

    def _round(self, slow: psycopg.Connection, fast: psycopg.Connection) -> None:
        self._insert(slow)  # starts first, commits last
        for _ in range(3):
            self._insert(fast)
        for _ in range(3):
            id_ = self.random.choice(self.live[:-4] or [0])
            fast.execute(
                "UPDATE orders SET amount = %s, version = version + 1, updated_at = now() "
                "WHERE id = %s",
                (self.random.randint(10, 500), id_),
            )
        if len(self.live) > 40 and self.random.random() < 0.5:
            id_ = self.live.pop(self.random.randrange(20))
            fast.execute("DELETE FROM orders WHERE id = %s", (id_,))
        slow.commit()

    def _insert(self, con: psycopg.Connection) -> None:
        con.execute(
            "INSERT INTO orders (id, amount, version) VALUES (%s, %s, 1)",
            (self.next_id, self.random.randint(10, 500)),
        )
        self.live.append(self.next_id)
        self.next_id += 1

    def finish(self) -> None:
        self.stopping.set()
        self.join()
        if self.error:
            raise self.error
