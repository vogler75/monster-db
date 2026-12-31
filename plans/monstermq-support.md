# Full MonsterMQ support over the PostgreSQL interface

**Status** — Done on the side of MonsterDB. Sessions, queues, retained messages and users of both brokers run on it with the store type `POSTGRES`. The store type `MONSTERDB` with archives and metrics as time series is now a [separate issue](https://github.com/vogler75/monster-mq/issues/255) of the broker, and so are the comparison with PostgreSQL and the measurements with release builds. The [guide](../docs/monstermq.md) describes what works today.

**Goal** — MonsterMQ gets a new store type `MONSTERDB`, configured like `POSTGRES`, and runs with it for all stores. That includes sessions, subscriptions, queues, retained messages, message archives, metrics, users, device and archive configuration, the data catalog, the Kafka queue and the chat memory of AI agents. All stores are in scope from the start. The phases follow technical dependencies, not a selection of stores.

**Two repositories** — Most of the work is in MonsterDB. The [store type](#5-store-type-monsterdb-and-time-series) is a change in MonsterMQ. It shares the SQL of the PostgreSQL stores and differs only where MonsterDB offers something better.

**Deployments** — Standalone, active/passive and majority clusters. [Active/active](#8-activeactive) needs separate work and is not part of the first release.

## Findings

The basis is the SQL of the ten PostgreSQL stores (`stores/dbs/postgres` in the MonsterMQ repository), the agent chat memory (`agents/MonsterChatMemoryStore.kt`) and the JDBC logger, at broker commit `7cb7ff80`. Representative statements ran through the broker's JDBC driver (42.7.12) against a MonsterDB 0.6.1 debug build. Where a table needed a missing type, the probe used `TEXT` instead.

### What works already

- Named and composite primary keys, `CREATE TABLE IF NOT EXISTS`, `ADD COLUMN IF NOT EXISTS` without a default
- `UPDATE` with `CURRENT_TIMESTAMP`, `DELETE ... RETURNING`, `DELETE` with `NOT EXISTS` or `IN (SELECT ...)`
- Queue expiry with `EXTRACT(EPOCH FROM now())`, history with `LIKE`, `date_trunc`, JSON operators, `~*`
- `CREATE TIMESERIES TABLE` with a JSONB field, batches of multi-row inserts in autocommit through the JDBC driver, also repeated, and aggregates over JSON fields
- The broker's checks of `pg_extension` and `information_schema.tables`, and the JDBC connection check

### What is missing in SQL

| Gap | Result today | Needed by |
| --- | --- | --- |
| DDL in a transaction | `25001` | All stores except device configuration and data catalog |
| `DEFAULT` | `0A000` | All except retained messages, archive and metrics. In `ADD COLUMN`: subscriptions, queue and archive configuration |
| `BYTEA` columns and parameters | `0A000` | Sessions, queue, retained messages, archive, Kafka queue |
| `TEXT[]` columns, also in a primary key | `0A000` | Subscriptions, retained messages |
| `bigint[]` and `text[]` parameters | `0A000` | Queue (`= ANY (?)`), subscriptions (`INSERT`, `topic = ?`), retained messages (`INSERT`) |
| `array_to_string`, `a[n] = ?`, `ARRAY_LENGTH(a, 1)` and `text[]` results on stored columns | Not tested, the probe used `TEXT` | Subscriptions, retained messages |
| `INSERT ... ON CONFLICT DO UPDATE` and `DO NOTHING` | `0A000` | All except queue and users |
| `GENERATED ALWAYS AS IDENTITY`, `SERIAL` | `0A000` | Queue, Kafka queue, users, JDBC logger |
| `CREATE INDEX` with `USING btree`, `DESC` and `WHERE` | `0A000` | All except archive configuration |
| `REFERENCES ... ON DELETE CASCADE` | `0A000` | Users, data catalog |
| `CHECK` constraint | `0A000` | Device configuration |
| `DO $$ ... $$` block and `information_schema.constraint_column_usage` | `42601`, `42703` | Device configuration. The new store type does not need it. |
| `IF NOT EXISTS` for an existing time series table | "already exists" error | Archive and metrics with the new store type |
| `DELETE` by time on a time series | `0A000` | Archive and metrics with the new store type |
| `DROP TABLE ... CASCADE` | `0A000` | Retained messages, archive |
| `CURRENT_TIMESTAMP` in `VALUES` | `0A000` | Archive configuration, agent chat memory. `now()` already works. |
| `clock_timestamp()`, `make_interval(secs => ?)` | `42000` | Queue |
| `integer * interval`, `encode(bytea, 'escape')` | `42000` | Archive charts |
| Implicit transaction for all `Execute` messages before one `Sync` | Each statement commits alone | JDBC logger |
| `CREATE SCHEMA`, `SET search_path` | `0A000` | Only if the broker sets a `Schema` |

`FOR UPDATE SKIP LOCKED` is accepted today but has no effect. See [decision 2](#2-concurrent-changes).

### What SQL support alone does not solve

These gaps do not show up at broker startup. They cause lost data, stopped queues or growing memory later.

| Gap | Effect on the broker |
| --- | --- |
| Ordinary tables keep **every key in memory**, without a limit. `storage.index_memory_bytes` covers time series only. | An archive with primary key `(topic, time)` is an ordinary table. At about 250 bytes per row, 1,000 messages per second need roughly 20 GB of additional memory per day. |
| **Deleted keys stay in memory** and in the checkpoint forever. | The queue deletes each acknowledged message. Its memory grows with every message ever queued. |
| Only a **complete primary key** avoids a full scan of an ordinary table. | Each fetch and acknowledgment of a client reads the whole queue table. |
| A concurrent change of the same row fails at commit with `40001`. PostgreSQL would wait and continue. | Enqueue is repeated without limit on **every** error. The other session, queue and retained message operations log the error and drop the change. |
| A result has at most 100,000 rows by default and 250,000 at most. | With more subscriptions, the broker fails to load them at startup. |
| A commit has at most 100,000 rows and 16 MiB. | **Queue:** a batch has one row per message and client, so 4,000 messages for 26 offline clients exceed the limit. The broker repeats this batch forever and queues nothing else. **Purge:** large deletes fail, and each later attempt has even more rows. **Payloads:** 4,000 messages above about 4 KB each fail as well. |

## Design decisions

### 1. DDL inside transactions

DDL commits immediately, and the open transaction continues with a new snapshot.

- **No pending writes:** run the DDL. Later statements see the change. `ROLLBACK` does not undo it.
- **Pending writes:** return `25001` as today. A silent commit would make a later `ROLLBACK` ineffective for those rows.
- **Read-only or failed transaction:** reject.

All broker stores create their tables before they write, so this rule is sufficient. Send a `NOTICE` when DDL commits inside a transaction.

### 2. Concurrent changes

The broker expects `READ COMMITTED`. Add a **replay on conflict** in the session:

1. Record all statements of a transaction with their parameters and row counts. For statements that returned rows, including `RETURNING`, keep a hash of the result.
2. On `40001`, run them again on a new snapshot, up to a small limit.
3. Commit only if all row counts and results are identical. The client then acted on data that is still correct. Otherwise return `40001`.
4. A session setting additionally accepts a **lower** count for `UPDATE` and `DELETE` without returned rows. It is off by default, because a client can use the count as an optimistic lock. The `MONSTERDB` store type turns it on.

An explicit `REPEATABLE READ` transaction keeps the present behavior.

MonsterMQ needs both rules. `delClient` deletes subscriptions with `RETURNING` and does not retry. `removeMessages` acknowledges up to 4,000 messages in one transaction. One row that another broker node has already removed would otherwise lose the whole batch.

**Unknown outcome.** After a leader change or timeout, the commit may have succeeded. The broker repeats an enqueue and would queue every message twice. In a majority cluster, each SQL commit carries a random mark (`Command.mark`). The session submits the same command again and looks for the mark among the commands that its node applied in the last two minutes. The command cannot apply twice, because its own rows are then newer than its snapshot. The marks stay in memory, so they need no receipt per commit. After a restart of the node in this moment, the outcome remains unknown and the client gets `57P03`. A lost client connection remains ambiguous, as in PostgreSQL.

**`FOR UPDATE SKIP LOCKED`** stays optimistic. Two consumers can read the same rows, but only one commit succeeds. The broker discards the messages of the failed fetch, so no message is delivered twice, and its periodic check fetches again. Accept the clause only in a transaction and document this. Plain `FOR UPDATE` works the same way. Reject both in autocommit, where they would promise a lock that does not exist.

### 3. Identity columns

The state machine must stay deterministic, and `RETURNING` needs the value before the commit. The order matters too: the queue is read in `msg_id` order, and Kafka consumers never go back to a smaller `offset_id`.

- Store an upper bound per column in the replicated state, outside the table schema. A reservation then does not change the schema revision.
- Only the **current leader** hands out values, from a block that it reserved in its own term. Other nodes request values from it.
- A new leader discards the old block and starts above the replicated bound. A commit with values from a superseded block fails with `40001`.
- Gaps after a restart or rollback are allowed, as in PostgreSQL. Values are never reused. Concurrent transactions can still commit out of order, also as in PostgreSQL.
- `SERIAL` is an integer with a default from such a sequence and accepts explicit values. `GENERATED ALWAYS` rejects them.

### 4. Secondary indexes

Replicate the **definition**. Build the **content** on each node from its rows, as with the existing key index. A checkpoint does not contain it.

- An ordered, persistent set of encoded column values and primary key, updated in the same step as the row
- Keep the encoded index values of each row in memory. Otherwise each update or delete would read the old row from Parquet while the commit is applied. Expect roughly the size of the key index again per secondary index.
- Use a new encoding that orders NULL, floats and decimals correctly. The primary key encoding rejects NULL and floats and stores decimals as text.
- Build the set after all files are loaded, from current rows only.
- Support equality on leading columns, a range on the next one, and index order for `ORDER BY ... LIMIT`, `MIN` and `MAX`. Primary key prefixes use the same access path, for example `subscriptions WHERE client_id = ?`.
- `WHERE` in a partial index is accepted. The first version indexes all rows, which gives the same results.
- `UNIQUE` indexes are rejected until commits can check them.
- Memory counts toward a new limit and metric for ordinary tables.

**Queue fetch.** It filters by `client_id` and `vt` but orders by `msg_id`, which neither broker index provides. Support two plans and choose by the number of matching index entries:

- **Few waiting messages:** take the entries from the index, select the smallest primary keys and read only those rows.
- **Many waiting messages:** scan the primary key in order, test the client and `vt` in memory and stop at `LIMIT`.

### 5. Store type MONSTERDB and time series

An archive needs files instead of memory, and time series already work that way. The new store type creates them directly:

```sql
CREATE TIMESERIES TABLE IF NOT EXISTS archive (
    time TIMESTAMPTZ NOT NULL,
    topic TEXT NOT NULL,
    payload_blob BYTEA,
    payload_json JSONB,
    qos INT,
    retained BOOLEAN,
    client_id TEXT,
    message_uuid TEXT
) TIME time TAGS (topic);
```

| Store | Difference from `POSTGRES` |
| --- | --- |
| Archive | Time series with the tag `topic`. No index on the time column. Always `time_bucket`, no TimescaleDB check. |
| Metrics | Time series with the tags `metric_type` and `identifier` |
| Archive and metrics writes | Plain `INSERT` in autocommit. A repeated point replaces the same point, so a retry is safe, also after an unknown outcome. |
| Archive and metrics purge | `DELETE ... WHERE time < ?` in autocommit |
| Device configuration | Plain `ALTER TABLE` statements instead of the `DO` block |
| All ordinary tables | Same SQL as `POSTGRES`. Retry on `40001`, never on an unknown outcome. |

**Behavior to note.** If two messages have the same topic and time, the last one wins. With `ON CONFLICT DO NOTHING`, PostgreSQL keeps the first one. The table layout above is a proposal. The probe used it without `payload_blob`, which needs `BYTEA`.

**In the broker,** `MONSTERDB` must be available wherever a store type is chosen: default, session, queue, retained, configuration, archive, last value, metrics and user stores, the agent chat memory, the Kafka queue, database connections, the YAML schema, GraphQL and the dashboard. Reuse the PostgreSQL classes with a small dialect object instead of copying them.

**Time series need no explicit transactions** with this store type. TimescaleDB compatibility is [optional](#optional-support-for-existing-broker-versions).

### 6. Deleting old data

**Time series.** `DELETE FROM t WHERE time < x` becomes one replicated range marker with its log index.

- It hides older points at or below its log index at once. Background work removes the files. The row limit does not apply. A late point written afterwards is visible.
- A write that was prepared on an older snapshot fails with `40001` if it falls into the range.
- Every lookup treats a hidden point as absent: reads, merging of omitted fields, `ON CONFLICT`, tag discovery and replica digests.
- `DELETE` works in autocommit. In a transaction it stays unsupported.
- The command returns the number of hidden points, because the broker reports it. Adjust the row counters as well, since `COUNT(*)` uses them without reading rows. Only the boundary day needs counting by key.
- Other conditions stay unsupported.

**Deleted keys of ordinary tables.** Keep a replicated lower bound as a log index, for example ten minutes back, since a transaction lasts at most five.

- Derive it from a small replicated list of command times and log indexes. Every node rejects a commit whose snapshot is below the bound.
- Version checks and replica digests treat a deleted key below the bound as absent. Each node can then remove it from memory at its own time, but only after the deletion marker is in a file.
- The marker stays in the files until a merge has removed all older versions of the key. Otherwise the row returns after a restart.
- An ordinary table is a single partition and a merge rewrites it completely. The merge rule must count deleted rows, and a large queue may need partial merges.

**Large deletes on ordinary tables.** Read only the key columns and those in `WHERE`, unless `RETURNING` needs more. Give deletions a higher row limit within the command size. Above that, stage the deletion in several replicated commands that become visible together.

### 7. Foreign keys

Ignoring `ON DELETE CASCADE` would be a **security problem**. Access rules of a deleted user would remain and apply again to a new user with the same name.

- Expand the cascade into explicit row changes before the commit. A child insert checks the parent.
- Add a precondition to the command, such as "key exists" or "no new child since the snapshot". It is checked while the commit is applied, so a concurrent insert cannot leave an orphan.
- Support single-column references to a primary key with `CASCADE` or `NO ACTION`.

### 8. Active/active

Active/active writers accept only new tables from the catalog owner today. They reject added columns, `DROP TABLE` and every new kind of command. **The broker cannot complete its startup there**, so this mode is not supported for MonsterMQ at first. A later extension has to define for each change how it is replicated and merged:

| Topic | Problem |
| --- | --- |
| Identity columns | Each writer needs its own positive range. The order across writers is undefined, so a Kafka consumer can miss rows. |
| Foreign keys | Rows merge per key and arrive later, so orphans are possible at any time. A receiver must not reject them, because that stops replication. Both writers need the same rule to remove orphans. |
| Range marker | Log indexes differ between the writers. The marker needs the portable commit clock and writer ID, and must hide older values that arrive later. |
| Queues | Both sites can deliver the same message. This follows from the mode itself and is a deployment topic for the MonsterMQ guide. |

Until then, reject identity columns and foreign keys in this mode with a clear error.

## Phases

### Phase 1 — Tables can be created

MonsterMQ Edge needed further statements, which are also done: binary `COPY FROM STDIN`, `to_char`, `convert_from` and a default in epoch seconds.

- [x] DDL in transactions ([decision 1](#1-ddl-inside-transactions)), and several DDL statements in one `execute()` call
- [x] `BYTEA` as a new type: storage, Parquet, text and binary protocol, `setBytes`, GraphQL, console, export and import
- [x] `TEXT[]` as a new type without NULL elements, including the key encoding, results in text and binary format, equality, 1-based element access with parameter type inference, `array_to_string` and `array_length`. Parameters for `bigint[]` and `text[]`. Coordinate the type model with the [vector plan](vector-search.md).
- [x] `DEFAULT` with literals, `now()` and `CURRENT_TIMESTAMP`. `ADD COLUMN ... DEFAULT` fills existing rows.
- [x] Identity columns and `SERIAL` ([decision 3](#3-identity-columns))
- [x] Index definitions in the catalog and in `pg_indexes`
- [x] `CHECK` constraints, evaluated before the commit
- [x] Foreign keys including cascade ([decision 7](#7-foreign-keys))
- [x] `DROP TABLE ... CASCADE` and `DROP CONSTRAINT IF EXISTS`
- [x] `IF NOT EXISTS` for existing time series tables
- MonsterMQ: store type `MONSTERDB` for all stores ([decision 5](#5-store-type-monsterdb-and-time-series)), moved to the [issue](https://github.com/vogler75/monster-mq/issues/255)

**Done when** a broker with the store type `MONSTERDB` and an empty database starts twice without errors, once to create and once to migrate.

### Phase 2 — All operations return correct results

- [x] `ON CONFLICT DO UPDATE` and `DO NOTHING`, the latter with and without a target. The `SET` list accepts `EXCLUDED.column`, `now()`, `CURRENT_TIMESTAMP`, casts and plain parameters. Infer parameter types from the target column, since the device import binds `updated_at = ?` without a type.
- [x] The multi-row form that the driver creates with `reWriteBatchedInserts=true`. A key that occurs twice in a `DO UPDATE` statement gives `21000`.
- [x] Replay on conflict, marks for unknown outcomes and row locking clauses ([decision 2](#2-concurrent-changes))
- [x] In autocommit, run the extended-protocol statements up to `Sync` as one implicit transaction and discard the group after an error. DDL in a group follows decision 1. A group with inserts into a time series contains nothing else, or its statements commit alone as today.
- [x] `clock_timestamp()`, `make_interval`, integer times interval, `encode(..., 'escape')`
- [x] `CURRENT_TIMESTAMP` and other constant expressions in `VALUES`

**Done when** the store tests below give the same results on MonsterDB and PostgreSQL. The broker is then usable for tests with small amounts of data.

### Phase 3 — Queues and sessions stay fast

- [x] Index content and scans, including primary key prefixes and both plans for the queue fetch ([decision 4](#4-secondary-indexes))
- [x] A short path for `UPDATE`, `DELETE` and `SELECT` by key or index that avoids full query planning
- [x] Removal of deleted keys, and deletes of more than 100,000 rows ([decision 6](#6-deleting-old-data))
- [x] Queue writes above 100,000 rows or 16 MiB: both brokers now split them. The guide describes smaller values of `Queues.DatabaseBatchSize` for older brokers and of `BulkSize` for archives.
- [x] Stream large `SELECT` results as `COPY` already does, instead of failing at the row limit
- [x] Metrics and a limit for the memory of ordinary tables

**Done when** all of these hold:

- A fetch does not slow down with the messages of other clients.
- A fetch from a backlog of 1,000,000 messages of one client reads only the rows it returns or skips as expired.
- Memory stays level in a long queue test.

### Phase 4 — Archives and retention

- [x] Range markers and `DELETE` by time ([decision 6](#6-deleting-old-data))
- MonsterMQ, moved to the same issue: create the archive store before registering an archive group with `MessageHandler`. A group enabled at runtime otherwise has no writer thread and archives nothing until the next start of the broker. This also happens with PostgreSQL if the store is slower than the registration.
- MonsterMQ, moved: archive and metrics as time series, with purge, charts and statistics
- Moved: measure memory, queries by topic pattern and purges with release builds

**Done when** an archive larger than memory can be written, queried, aggregated and purged.

### Phase 5 — Clusters and release

- [x] Majority cluster and active/passive with failover under broker load: no message was lost. After a planned switch, the broker stays on the read-only node until its connection is closed.
- [x] Two broker nodes on one database, with session moves and failures of a broker
- [x] Insert order through two different voters and across a leader change
- [x] Upgrade test with a copy of a 0.5.1 database with 250 tables and 42 GB of files: same answers, deletion by time, new types and a restart. New types and schema fields make a downgrade impossible after first use, so state this in the release notes.
- [x] A MonsterMQ guide in `docs/`, plus updates to the compatibility, architecture, operations and active/active guides
- [x] `CREATE SCHEMA` and `search_path` stay unsupported. Leave `Schema` empty and give each broker its own database. The broker itself looks for tables only in `public`.

### Later — Active/active

- The work listed in [decision 8](#8-activeactive), starting with archives

## Dependencies

| Work | Requires |
| --- | --- |
| Phase 2 store tests | Phase 1 |
| Index scans | Index definitions from phase 1 |
| Fast foreign key checks | Index scans. Until then they scan the child table. |
| Archive as time series | `BYTEA`, the new store type |
| Production use of the **queue** | Phase 3, including large commits |
| Production use of an **archive** | Phase 4 |

**The first release for production is after phase 5.** After phase 2 everything appears to work, but memory grows without a limit.

## Verification

1. **Statement suite.** Add the broker's statements as a JDBC test next to the existing [client probes](../tests/clients). Run it against PostgreSQL 17 and MonsterDB and compare results, row counts and error codes. Record the broker commit, so that new broker statements are noticed.
2. **Unit tests** for each new type, constraint and replicated command, including replay from the log and a checkpoint. Delete a row, prune its key, checkpoint without a merge, restart and install the snapshot on another node. The row must stay deleted.
3. **Concurrency.** A batch of 4,000 acknowledgments commits while a second session deletes one of its rows. `delClient` succeeds during a concurrent `setClient`. A small JDBC batch with one bad row stores nothing, and the logger's fallback creates no duplicates.
4. **Broker test.** Run the MQTT compliance suite with all stores on MonsterDB. Restart the broker and the database under load. No acknowledged QoS 1 or 2 message may be lost. A leader change during enqueue must not deliver a QoS 2 message twice.
5. **Endurance.** Queue and acknowledge messages for hours. Memory, checkpoint size and fetch time must stay level.
6. **Performance** from release builds, compared with PostgreSQL on the same machine: queued and acknowledged messages per second, fetch time with 1,000 and 1,000,000 queued messages, archive rate and memory per archived message. Set targets after the first measurement.

## Optional support for existing broker versions

Existing brokers know only `POSTGRES`. With phases 1 to 3 most of their stores work, but device configuration does not start and an archive stays in memory. If this is needed, add:

- `DO` blocks limited to `IF [NOT] EXISTS (SELECT ...) THEN ... END IF`, and `constraint_column_usage`
- TimescaleDB presentation: `timescaledb` in `pg_extension`, `timescaledb_information.hypertables`, and `create_hypertable` as a replicated command that replaces an empty table with a time series. Off by default, because other clients could expect further TimescaleDB functions.
- Inserts and deletes by time in explicit transactions, `ON CONFLICT DO NOTHING` for time series, and `CREATE INDEX` on the time column without effect

## Outside this plan

General PL/pgSQL, triggers, stored procedures, `LISTEN` and `NOTIFY`, unique secondary indexes, savepoints, serializable isolation and TimescaleDB functions beyond those listed. The stores examined here do not use them.
