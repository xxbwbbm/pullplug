import subprocess
import sys

import duckdb
import psycopg
import pytest

from pullplug.source import Cluster, reset


@pytest.fixture(scope="session")
def cluster():
    c = Cluster()
    yield c
    c.close()


@pytest.fixture
def pg(cluster):
    """A connection to a source with an empty orders table, where each statement commits."""
    reset(cluster.dsn)
    with psycopg.connect(cluster.dsn, autocommit=True) as con:
        yield con


class Warehouse:
    """One warehouse file, and the two programs that write to it."""

    def __init__(self, dsn, path):
        self.dsn, self.path = dsn, str(path)

    def pipeline(self, *args, design="checkpoint"):
        return self._run("pipeline", "--design", design, *args)

    def first_copy(self, *args, method="snapshot"):
        return self._run("first_copy", "--method", method, *args)

    def _run(self, module, *args):
        command = [sys.executable, "-m", f"pullplug.{module}", "--dsn", self.dsn]
        command += ["--warehouse", self.path, *args]
        return subprocess.run(command, check=False, capture_output=True, text=True, timeout=60)

    def rows(self, query):
        with duckdb.connect(self.path, read_only=True) as wh:
            return wh.execute(query).fetchall()

    def everything(self):
        queries = ["DESCRIBE orders", "FROM orders ORDER BY id", "FROM events", "FROM totals",
                   "FROM progress"]  # fmt: skip
        return [self.rows(query) for query in queries]


@pytest.fixture
def warehouse(cluster, tmp_path):
    return Warehouse(cluster.dsn, tmp_path / "warehouse.duckdb")
