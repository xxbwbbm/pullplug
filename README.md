# Pullplug

![status: demo](https://img.shields.io/badge/status-demo-ffd21f) ![next version: coming soon](https://img.shields.io/badge/next%20version-coming%20soon-555)

Status: **demo**. The crash test, the measurements and the web demo work today.
**Coming soon:** filling in old rows for a new column.

Pullplug copies changes from Postgres into a DuckDB warehouse, kills the pipeline at the worst
moments, and counts what was lost, repeated or left wrong. It compares four common designs.

`docs/` holds an interactive demo where you choose the design and the moment to pull the plug.

![Pullplug demo: the plug is pulled after the write, 2,762 changes are repeated and revenue is off by 43%](docs/demo.png)

## Results

Each cell is 3 runs of 20 crashes while orders keep changing, except the first row. In the last row
Postgres itself crashes and the pipeline stops because it lost its connection. In the others the
pipeline is killed.

| Crash | polling | ack_first | write_first | checkpoint |
|---|---|---|---|---|
| No crash | 615 lost | OK | OK | OK |
| After reading | 1,224 lost | OK | OK | OK |
| During the write | 1,234 lost | 2,327 lost | OK | OK |
| After the write | 922 lost | OK | 2,762 repeated | OK |
| After the confirm | not used | 2,340 lost | OK | OK |
| At random times | 1,406 lost | 143 lost | 15 repeated | OK |
| Postgres crashes | 1,493 lost | 148,181 repeated | 141,878 repeated | OK |

- **checkpoint** came through 300 kills, 60 Postgres crashes and 60,414 changes with nothing
  lost or repeated.
- **write_first** leaves the orders table correct while the revenue total is wrong. Comparing tables
  would not reveal it.
- **polling** goes wrong with no crash at all: deleted orders stay, and changes between two polls are
  never seen. Those skipped changes count as lost.
- **Speed makes the unsafe designs worse.** The pipeline now reads up to 20,000 log messages at once
  instead of 40, so one badly timed kill hits more changes: 39 on average instead of 13.

Earlier versions of this table showed too many lost changes for `polling`: an order that was added and
then updated between two polls counted as lost although its latest version had arrived. The counting is
fixed and this table was measured again.

## The four designs

| Design | How it remembers progress |
|---|---|
| `polling` | Asks for rows with a newer `updated_at` |
| `ack_first` | Confirms to Postgres, then writes |
| `write_first` | Writes, then confirms to Postgres |
| `checkpoint` | Writes the data and its log position in one transaction, then confirms |

## Copying the rows that already exist

A real table is never empty when the pipeline is first switched on. The existing rows have to be
copied while orders keep changing, and the hand-over to the change log is easy to get wrong.

Each method ran 20 times on 100,000 existing orders, 15 of those with a crash during the copy.

| Method | Orders wrong | Revenue wrong |
|---|---|---|
| `copy_then_slot`: copy, then start keeping the log | 20 of 20 runs | 20 of 20 runs |
| `slot_then_copy`: start keeping the log, then copy | 0 of 20 runs | 7 of 20 runs |
| `snapshot`: copy the table as it was when the log started | 0 of 20 runs | 0 of 20 runs |

`slot_then_copy` is the one to watch for. It is right more often than not, so a single test can pass,
and when it fails only the total is wrong.

The copy takes every column except `updated_at` and generated columns. The change log leaves generated
columns out as well. If the table is rewritten at the moment the copy starts, for example by `TRUNCATE`, the copy
stops and asks to be run again.

## When the source gains a column

A column added to `orders` while the pipeline runs also appears in the warehouse. It is added in the
same transaction as the first batch that carries it, so a crash leaves neither half behind. Columns
dropped in the source stay in the warehouse and are empty for new rows.

DuckDB ignores letter case in column names. If the source has both `amount` and `Amount`, the pipeline
stops and names the two columns.

## How fast it is

`pullplug speed` lets about 100,000 changes pile up in Postgres, in transactions of a few small rows,
and times how long each design needs to work them off. The batch size is the number of log messages
read at once. A transaction sends two more messages than it has changes, so the default of 20,000 is
about 14,000 changes.

Changes per second, median and range of 5 runs, from `docs/speed.json`:

| Batch | ack_first | write_first | checkpoint | Extra time for checkpoint |
|---|---|---|---|---|
| 40 | 3,174 (3,080 to 3,280) | 3,102 (2,927 to 3,229) | 2,954 (2,542 to 3,002) | +9% (+5% to +20%) |
| 400 | 23,949 (21,345 to 26,218) | 23,509 (21,496 to 25,407) | 22,475 (20,571 to 25,610) | +4% (-1% to +6%) |
| 4,000 | 80,141 (74,117 to 101,662) | 85,134 (79,391 to 101,727) | 86,153 (75,374 to 99,080) | +1% (-4% to +5%) |
| 20,000 (default) | 110,213 (100,064 to 124,166) | 112,343 (89,201 to 124,894) | 115,063 (89,135 to 121,115) | +0% (-6% to +7%) |
| 40,000 | 114,048 (93,103 to 121,056) | 105,197 (78,184 to 114,775) | 110,791 (89,226 to 121,429) | -9% (-15% to -3%) |

- **The batch size decides the speed.** Each batch costs a fixed amount of work, such as a commit, no
  matter how little is in it.
- **The safe design costs almost nothing.** `checkpoint` reads and writes its position once per batch.
  The last column compares it with `write_first` in the same round. With 40 messages per batch it takes
  about 9% longer. With the default no difference could be measured.
- **Memory follows the batch, not the backlog.** With 1 million changes waiting in small transactions
  the pipeline used at most 138 MB. With the same number in one transaction it used 1,139 MB, because
  Postgres never splits a transaction.

Every run is compared with the source afterwards, and one that lost or repeated a change stops the
measurement. The computer had 2 cores, with Postgres on the same machine. Wide rows and a remote
Postgres were not tested. This is the speed of catching up, not the delay of a single change.

## With Kafka in the middle

Here a bridge reads the change log and sends each change to a Kafka topic. A loader reads the topic and
writes to DuckDB. Now there are three programs to kill, and two places where progress is kept.

| Design | How the loader remembers progress |
|---|---|
| `commit_first` | Commits its offset (its place in the topic) to Kafka, then writes |
| `write_first` | Writes, then commits its offset to Kafka |
| `stored_offset` | Saves the offset in the same transaction as the data |
| `stored_lsn` | Also saves the place in the Postgres log, and skips changes at or before it |

Each cell is 3 runs of 20 kills while orders keep changing, except the first and the last row. In the
last row the broker is killed 10 times per run, and the bridge and the loaders keep running. All four
loaders read the same topic at the same time, so they share every kill of the bridge.

| Crash | commit_first | write_first | stored_offset | stored_lsn |
|---|---|---|---|---|
| No crash | OK | OK | OK | OK |
| Loader, after reading | OK | OK | OK | OK |
| Loader, during the write | 780 lost | OK | OK | OK |
| Loader, after the write | OK | 780 repeated | OK | OK |
| Loader, after the commit | 780 lost | OK | not used | not used |
| Bridge, after reading | OK | OK | OK | OK |
| Bridge, after sending | 780 repeated | 780 repeated | 780 repeated | OK |
| Bridge, after the confirm | OK | OK | OK | OK |
| At random times | 143 lost, 13 repeated | 39 repeated | 13 repeated | OK |
| Broker crashes | OK | OK | OK | OK |

- **stored_offset** looks safe as long as only the loader is killed. If the bridge dies after sending
  and before it tells Postgres, it sends the same changes again. They get new offsets, so the loader
  takes them for new changes. The orders table stays correct, but in that row revenue is 7.1% too high.
- **stored_lsn** came through 420 kills and 30 broker crashes with nothing lost or repeated. In those
  runs the bridge sent 793 changes twice, and the loader skipped all of them. That is evidence, not
  proof.

The lesson: to recognise a change that comes twice, use a place that belongs to the source. The place in
the topic only says when the change arrived there.

[More on the Kafka test](docs/kafka.md): a client setting that made even `stored_lsn` lose changes, what
the idempotent producer does and does not do, and the limits of this test.

## Run it

Needs Python 3.11+ and Postgres 14+ installed. Each run starts its own temporary Postgres server.

```bash
pip install -e ".[dev]"
pullplug run --design write_first --scenario after_write   # exit code 1: damage found
pullplug run --design checkpoint --scenario random_time    # exit code 0
pullplug first-copy                                        # the first copy, about 4 minutes
pullplug measure                                           # everything, about 8 minutes
pullplug speed                                             # changes per second, about 11 minutes
pytest
python -m http.server -d docs                              # demo at http://localhost:8000
```

The Kafka part also needs Java 17+ and an unpacked [Kafka 4](https://kafka.apache.org/downloads). It
starts its own broker, and was only tried on Linux. Without `KAFKA_HOME`, `pytest` skips these tests.

```bash
export KAFKA_HOME=/path/to/kafka_2.13-4.4.0
pullplug kafka --design stored_offset --scenario bridge_after_send   # exit code 1: damage found
pullplug kafka --design stored_lsn --scenario bridge_after_send      # exit code 0
pullplug kafka --all                                                 # everything, about 20 minutes
```

Without Postgres, for example on Windows, use Docker. The `source_crash` scenario, `pytest`,
`measure` and `speed` still need a local install.

```bash
docker compose up -d
export PULLPLUG_DSN="host=127.0.0.1 port=5599 user=postgres dbname=postgres"
# PowerShell: $env:PULLPLUG_DSN = "host=127.0.0.1 port=5599 user=postgres dbname=postgres"
pullplug run --design checkpoint --scenario random_time
```

`pullplug run` drops and recreates the `orders` and `truth` tables, so never point it at a database
you care about.

## How it works

1. `source.py` starts Postgres and a writer that inserts, updates and deletes orders. A trigger keeps
   a private record of every change, which is the truth to compare against.
2. `pipeline.py` reads the change log through logical decoding and writes to DuckDB. It runs as its
   own process and kills itself with SIGKILL at a chosen step.
3. `pgoutput.py` decodes the binary change format built into Postgres, so no extension is needed.
4. `first_copy.py` copies existing rows using the snapshot Postgres exports with a new replication slot.
5. `experiment.py` restarts the pipeline after each kill, lets it catch up, and compares both sides.
6. `speed.py` gives every design the same backlog, by copying the replication slot before each run.
7. `bridge.py` and `loader.py` are the two halves of the pipeline with Kafka. `kafka_broker.py` starts
   and kills the broker, and `kafka_experiment.py` repeats the crash test with them.

## Limits

- One table. Renamed columns and changed types are not handled, and `polling` ignores new columns.
- Two columns that differ only in letter case cannot be copied. The pipeline stops with an error.
- The primary key must not be `DEFERRABLE`. Swapping ids in one statement would then lose an order.
- `polling` does not see a `TRUNCATE` or the old id of an order whose id changed.
- A new column with a `DEFAULT` stays empty for old rows, because Postgres does not log them.
- `checkpoint` relies on a warehouse that can save data and position in one transaction.
- Timing varies between runs, so the counts for `polling`, random kills and Postgres crashes change.
- One large transaction is held in memory as a whole. Smaller batches do not help.
- For every batch, Postgres reads the log again from its last restart point, which it sets every 15
  seconds or so. Small batches therefore get slower still after a sudden burst of changes.
- No damage in 300 kills and 60 Postgres crashes is evidence, not proof.
- The Kafka version has limits of its own, listed in [docs/kafka.md](docs/kafka.md).

## Coming soon

- Fill in old rows when a new column has a `DEFAULT`
