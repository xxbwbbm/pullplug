# The Kafka test, in detail

The README has the results, from `pullplug kafka --all`. This page has what did not fit there. The two
trials below were run once by hand and are not part of that command.

## Skipping has a price

`stored_lsn` skips every change at or before the last place it saved. If one change is missing and a
later one arrives, the missing one is skipped when it is sent again, and is lost for good.

The Kafka client can cause this by itself, because by default it gives up on a message after 5 minutes.
This was tried with a limit of 4 seconds and a broker that hung for 5 seconds. In two tries `stored_lsn`
lost 83,879 and 91,009 of 300,000 changes. The bridge therefore waits without a limit
(`message.timeout.ms` is 0, `enable.gapless.guarantee` is on). With that the same two tries lost
nothing.

## The idempotent producer

It does not help when the bridge is killed, because a restarted bridge is a new producer. It does help
when the broker crashes. In a separate trial with it switched off, 20 broker crashes left 65 changes
repeated.

## A broker that has just restarted

It refuses to save offsets for a moment, and the loader has to try again. An earlier version stopped
instead, and after its restart `write_first` repeated a batch.

## Limits

- One topic, one partition, one broker. With more partitions the changes no longer arrive in one order,
  and one saved place is not enough.
- Each loader takes the partition by itself. What happens when a consumer group moves a partition from
  one member to another is not tested.
- The broker process is killed, not the machine. Kafka confirms a message before it is forced to disk,
  so a power cut could lose confirmed changes. No design here protects against that.
- `stored_offset` and `stored_lsn` rely on a warehouse that can save data and progress in one
  transaction.
- A batch can end in the middle of a source transaction, so for a moment the warehouse can show half of
  one.
- A change that takes more than 1 MB as a message stops the bridge with an error.
- The topic starts with an empty table. Copying existing rows first is not combined with Kafka, and
  crashes of Postgres were not measured here.
- The bridge reads 40 log messages at a time, so that every kill hits a batch of about the same size. It
  was not built for speed.
