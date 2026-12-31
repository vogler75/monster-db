# MonsterMQ on MonsterDB

[MonsterMQ](https://github.com/vogler75/monster-mq) can keep its sessions, queues, users and archives in MonsterDB through the PostgreSQL interface. This guide describes what the database side supports and what to consider in operation. A dedicated store type `MONSTERDB` in the broker is [planned](https://github.com/vogler75/monster-mq/issues/255) and not yet available.

## What works today

You need MonsterDB 0.7.0 or newer, MonsterMQ 1.8.39 or newer, and MonsterMQ Edge 0.1.23 or newer.

There are two brokers, the core broker MonsterMQ and the smaller MonsterMQ Edge. Their PostgreSQL stores create their tables and run their statements without changes, with these exceptions. Give each broker a database of its own, because their queue tables differ.

| Store | State |
|---|---|
| Sessions, subscriptions, queues, retained messages, users, archive configuration | Work with the store type `POSTGRES` |
| Device configuration of the core broker | Its setup uses a `DO` block, which MonsterDB rejects. This needs the new store type. MonsterMQ Edge has no such block. |
| Message archives and metrics | Work as ordinary tables and keep every key in memory. Use them for small amounts of data only until the new store type creates [time series](#archives). Restart the broker after you enable an archive group, or it may archive nothing. |

## Set up

1. Start MonsterDB with a [secure profile](configuration.md) or on the host of the broker.
2. Create a database for the broker, for example `CREATE DATABASE monstermq`.
3. Enter the PostgreSQL address, the database and an account with write and catalog permission in the broker configuration. Leave `Schema` empty, because MonsterDB has no `CREATE SCHEMA`.

Two settings help the broker.

- **Row counts.** The broker ignores the counts of its deletes. Set `monsterdb.conflict_counts` in the connection URL to accept lower ones: `?options=-c%20monsterdb.conflict_counts=lower`. See [concurrent changes](compatibility.md#concurrent-changes).
- **Batch size.** One commit holds up to 100,000 rows and 16 MiB. A queued message needs one row per offline client. Current brokers split their queue writes accordingly. In an older core broker with many offline clients or large payloads, lower `Queues.DatabaseBatchSize`. With 200 offline clients, a batch of 500 messages has 100,000 rows. For archives with large payloads, lower `BulkSize`.

## Archives

Create an archive as a time series if you write it with your own client.

```sql
CREATE TIMESERIES TABLE archive (
  time TIMESTAMPTZ NOT NULL,
  topic TEXT NOT NULL,
  payload BYTEA,
  qos INTEGER
) TIME time TAGS (topic);
DELETE FROM archive WHERE time < now() - INTERVAL '30 days';
```

Older points move to files, so the archive can be larger than the memory. [Deletion by time](compatibility.md#deleting-old-points) takes the same effort for any number of messages.

## Operation

- **Memory.** Queues and sessions are ordinary tables. Watch `tableKeyBytes` and consider [a limit](operations.md#memory-for-ordinary-tables). Acknowledged messages leave the memory after 10 to 20 minutes.
- **Clusters.** Use a [majority cluster or active/passive](replication-modes.md). [Active/active](active-active.md) is not suitable, because the queue needs increasing numbers and the user tables have foreign keys.
- **Going back.** After the first `DELETE` from an ordinary table, or the first use of the new column types, column rules, indexes or deletion by time, an older MonsterDB version cannot open the data any more. A majority cluster cannot go back after its first write. Make a [backup](operations.md#backup-and-restore) before the upgrade.
