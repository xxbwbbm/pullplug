"""A throwaway Kafka broker that can be crashed and started again on the same data."""

import os
import shutil
import subprocess
import tempfile
import time
import uuid
from pathlib import Path

from .source import _free_port

try:
    import confluent_kafka as kafka
    from confluent_kafka import admin
except ImportError:  # only the Kafka part needs it, and Broker says how to get it
    kafka = admin = None

# After a broker crash, try again twice a second. By default the pause grows to 10 seconds.
CLIENT = {"reconnect.backoff.max.ms": 500}
CLUSTER_ID = "cHVsbHBsdWctY2x1c3Rlcg"  # 16 bytes in base64, as Kafka wants it
SETTINGS = """
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:{controller}
listeners=PLAINTEXT://127.0.0.1:{port},CONTROLLER://127.0.0.1:{controller}
advertised.listeners=PLAINTEXT://127.0.0.1:{port}
controller.listener.names=CONTROLLER
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
log.dirs={folder}/data
offsets.topic.replication.factor=1
offsets.topic.num.partitions=1
# A killed broker may come back only after its old session ran out, which takes 9 seconds by default.
broker.session.timeout.ms=1000
broker.heartbeat.interval.ms=100
"""


class Broker:
    """One Kafka node, with its own ports and its own temporary folder."""

    def __init__(self):
        if kafka is None:
            raise RuntimeError("The Kafka client is missing. Run: pip install confluent-kafka")
        self.bin = Path(os.environ.get("KAFKA_HOME", "")) / "bin"
        if "KAFKA_HOME" not in os.environ or not (self.bin / "kafka-server-start.sh").exists():
            raise RuntimeError("Kafka not found. Set KAFKA_HOME to the folder of Kafka 4.")
        self.dir = Path(tempfile.mkdtemp(prefix="pullplug-kafka-"))
        ports: set[int] = set()
        while len(ports) < 2:
            ports.add(_free_port())
        port, controller = ports
        self.address = f"127.0.0.1:{port}"
        self.settings = self.dir / "server.properties"
        self.settings.write_text(
            SETTINGS.format(port=port, controller=controller, folder=self.dir)
        )
        self.env = os.environ | {"LOG_DIR": str(self.dir / "logs"),
                                 "KAFKA_HEAP_OPTS": "-Xmx384m -Xms128m"}  # fmt: skip
        format_ = [self.bin / "kafka-storage.sh", "format", "-t", CLUSTER_ID, "-c", self.settings]
        subprocess.run(format_, check=True, env=self.env, capture_output=True)
        self.start()

    def start(self) -> None:
        with (self.dir / "output.txt").open("a") as out:
            # The script replaces itself with Java, so a kill hits the broker and not a shell.
            self.process = subprocess.Popen(
                [self.bin / "kafka-server-start.sh", self.settings],
                env=self.env, stdout=out, stderr=out,
            )  # fmt: skip
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline and self.process.poll() is None:
            try:
                if self._admin().list_topics(timeout=1).brokers:
                    return
            except kafka.KafkaException:  # not listening yet
                time.sleep(0.1)
        self.process.kill()
        raise RuntimeError("Kafka did not start:\n" + (self.dir / "output.txt").read_text()[-3000:])

    def crash(self) -> None:
        """Kill the broker with no chance to clean up, then start it on what it left behind."""
        self._kill()
        self.start()

    def close(self) -> None:
        self._kill()
        shutil.rmtree(self.dir, ignore_errors=True)

    def _kill(self) -> None:
        self.process.kill()
        if self.process.wait() != -9:
            output = (self.dir / "output.txt").read_text()[-3000:]
            raise RuntimeError(f"Kafka had already ended by itself:\n{output}")

    def new_topic(self) -> str:
        """Every run gets its own topic, so nothing is left over from the run before."""
        name = f"orders-{uuid.uuid4().hex}"
        client = self._admin()  # the request is dropped if this object goes away
        topic = admin.NewTopic(name, num_partitions=1, replication_factor=1)
        client.create_topics([topic])[name].result(timeout=60)
        return name

    def count_messages(self, topic: str) -> int:
        partition = kafka.TopicPartition(topic, 0)
        client = self._admin()
        latest = client.list_offsets({partition: admin.OffsetSpec.latest()})
        return latest[partition].result(timeout=60).offset

    def _admin(self) -> "admin.AdminClient":
        return admin.AdminClient({"bootstrap.servers": self.address, "log_level": 0})
