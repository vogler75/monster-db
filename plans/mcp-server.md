# MonsterDB MCP server for querying and changing data and schema

The [implementation](../src/mcp/mod.rs) uses the official Rust SDK. See the [operator guide](../docs/mcp.md), [client tests](../docs/testing.md#mcp-server) and [tracking issue](https://github.com/vogler75/monster-db/issues/16). This document records the design and acceptance criteria.

## Goal

An AI client should be able to learn the connected node’s SQL dialect, inspect the authorized catalog, write a query, explain it, run it and make authorized changes. **Data and schema changes are part of the first release.** Operators can still give individual clients read-only access.

Use **general SQL tools** for composition. The AI writes the SQL. MonsterDB resolves names, checks permissions, plans and executes the statement. A union view, an Influx mapping and a one-minute average are examples of what the AI should accomplish with these tools. They require no dedicated MCP tools or SCADA-specific code.

## Architecture

- Embed an opt-in Rust MCP endpoint at `/mcp` on a separate Streamable HTTP listener per node. Evaluate the [official Rust SDK](https://github.com/modelcontextprotocol/rust-sdk) against the current Rust, Axum and Tokio versions. Support current discovery and clients using the initialization handshake. Defer a stdio bridge.
- Reuse the [SQL parser](../src/sql/syntax.rs), typed catalog, DataFusion, [read jobs](../src/management/jobs.rs) and [statement execution](../src/management/statements.rs). Extract shared services where necessary. Keep existing database listeners and storage paths unchanged. No arbitrary GraphQL pass-through or direct Parquet access.
- Each tool has typed JSON input and output schemas, a short description, an appropriate read or change annotation, structured results and concise text for compatibility. Restrict discovery to the caller’s capabilities and authorize every call again. Treat returned values, names and comments as data, never instructions.

## Tool contract

| Tool | What it does |
|---|---|
| `get_status` | Report server and dialect version, current node, readiness, effective scopes, available languages, write eligibility and limits. |
| `get_replication` | Report freshness and the applicable mode, leader/quorum, passive lag or active-active catalog owner, connectivity, verified positions and pending delivery. |
| `list_databases` | Page through authorized native databases and their Influx names. Identify default routing and explicit mappings. |
| `list_objects` | Page by database, kind and optional prefix. Distinguish ordinary tables, time-series tables, SQL views and measurements. Include stable IDs, catalog revision and a compact column signature for bulk discovery. |
| `describe_object` | Return exact quoted names, column roles and types, nullability, keys, indexes, generated JSON columns, view SQL, dependencies, Influx mapping and write rules where applicable. Accept bounded batches of IDs. |
| `get_sql_help` | Search by topic, syntax or task. Return versioned grammar, supported options, executable examples, restrictions, required scopes and related topics. |
| `get_tag_values` | List bounded distinct tag values using the existing discovery path. Return truncation and any continuation. |
| `get_storage_summary` | Show compressed bytes, time bounds, segment counts and optional live-row histogram. Distinguish estimates, physical versions and live rows. |
| `run_query` | Execute one SQL read, one InfluxQL read or instant PromQL. Accept database, language, statement, typed SQL parameters, optional evaluation time, row limit, page size and timeout. Return a first page or job handle. |
| `explain_sql` | Accept a single read query and the same bindings. Default to `EXPLAIN`. With `analyze: true` run `EXPLAIN ANALYZE` once and return the measured plan. |
| `get_query_page` / `cancel_query` | Poll, page through or cancel the caller’s own read job. Preserve the snapshot and original timing. |
| `prepare_change` | Parse, authorize and validate one SQL change without committing it. Return the SQL, exact targets, side effects, warnings, approval requirement and an expiring handle. |
| `execute_change` | Apply precisely the prepared SQL and parameters under the caller’s current grants. Return the receipt, timing and affected rows when known. |
| `get_operation` | Look up a change by request ID on the originating writer after timeout, disconnect or pending replication. Never submit another write as part of this lookup. |

Use the internal catalog for complete discovery. In 0.5.0 the [management schema](../api/schema.graphql) table listing alone omits SQL views. Include `information_schema.views` semantics, distinguish lookup measurements from SQL views and expose the underlying targets of Influx names. Preserve dots, case and tag roles. A measurement mapped to a table is not a second physical table.

## Teach the AI MonsterDB SQL

Serve one versioned reference as both `get_sql_help` and a browsable MCP resource at `monsterdb://sql/index` with topic links. Include a short discovery hint in server instructions so tools-only clients can find it. Help must reflect the running build, enabled features and MCP execution path. Distinguish unsupported syntax, unavailable features and insufficient privileges. Link parser errors to the relevant help topic without retrying a change automatically.

Maintain reference entries alongside parser features. Test examples against a disposable server as part of CI. Each entry supplies syntax, options and defaults, result shape, prerequisites, examples, side effects, limitations and applicable node roles. Start with these topics.

| Topic | Required coverage |
|---|---|
| Names, values and queries | Quoted identifiers, escaped literals, numbered typed parameters, casts, joins, CTEs, aggregates, filters, ordering, `UNION ALL` and [JSON/JSONB](../docs/json-sql.md). |
| Time series | `CREATE TIMESERIES TABLE … TIME … TAGS (…)`, timestamp precision, optional tags, field types, `ALTER TABLE … ADD TAG COLUMN`, point identity, duplicate and null semantics, `time_bucket` and `date_bin`. |
| Relational changes | Primary keys, `INSERT`, `INSERT … SELECT`, `UPDATE`, `DELETE` and supported table alterations. Explain the difference between autocommit MCP and a stateful PostgreSQL session. |
| Views and measurements | `CREATE [OR REPLACE] VIEW`, fixed columns, dependencies, replacement restrictions, `CREATE MEASUREMENT` with tags, fields and lookup joins, and the matching drop commands. |
| Databases and Influx | Native database vs Influx name, three mapping forms, tag and field conventions, discovery, permissions, name collisions, implicit table creation and removal semantics. |
| Diagnostics | `EXPLAIN` vs `EXPLAIN ANALYZE`, selected filters, plan operators, row counts, duration and parallel worker time. |

### Example help for Influx databases

Each line below represents an independent operation. The AI should choose the form that matches the request and verify its prerequisites.

```sql
CREATE DATABASE plant;
CREATE INFLUX DATABASE plant_alias ON DATABASE plant;
CREATE INFLUX DATABASE plant_events ON TABLE events TAGS (site);
CREATE INFLUX DATABASE plant_ro AS
  SELECT "time", measurement, site, "value" FROM events;
DROP INFLUX DATABASE plant_alias;
```

Run each mapping in the database owning the data. `ON DATABASE` supplies another read/write name. `ON TABLE` routes measurements into a shared time-series table and can create that table in the same commit. An existing source needs `measurement TEXT NOT NULL` as its first tag. `AS SELECT` is read-only and requires explicit output columns including time and measurement. Explain numeric, `_text` and `_bool` fields, text tags, and why `SELECT *` and parameters are invalid there. Dropping an Influx name removes the mapping only. A mapping matching its owning database name can redirect existing clients. Highlight that change in the preview. See [Influx database names](../docs/architecture.md#influx-database-names).

## End-to-end use cases

### A. “List my time-series tables and create a view combining all of them.”

1. The AI uses `list_objects(kind: TIME_SERIES)` until the last page, then inspects column signatures, tag roles and time columns. Start over if the catalog changes during discovery. Exclude ordinary tables, views and duplicate measurement mappings. Report the selected source count.
2. Use `get_sql_help` to check [view syntax and restrictions](../docs/compatibility.md#views). Generate an explicit projection per branch with a source label. Quote identifiers and escape labels independently. Choose a lossless common layout. Surface incompatible types or unmapped fields and ask about ambiguous conversions. Never silently omit a table or discard a tag.
3. Validate the generated SELECT with `explain_sql`. Check the target name and dependencies. Send the DDL to `prepare_change`, review the complete source manifest and SQL, then call `execute_change` when authorized. Verify the persisted definition and query a bounded time range. No copy of historical rows is needed.

An illustrative two-branch view for mixed numeric and text data follows. The AI generates the remaining branches from the catalog.

```sql
CREATE VIEW all_readings AS
SELECT "time", 'Meter_Input.Watt' AS measurement, "Type",
       "value" AS "value", CAST(NULL AS TEXT) AS value_text
FROM "Meter_Input.Watt"
UNION ALL
SELECT "time", 'Example.State' AS measurement, "Type",
       CAST(NULL AS DOUBLE PRECISION) AS "value", "value" AS value_text
FROM "Example.State";
```

`UNION ALL` preserves points with matching times and tags across sources. Use an all-`UNION ALL` tree for more than 64 set operations. Report statement-size or expansion limits before execution. Never split the request into hidden DDL changes. A view reflects new rows, but newly created tables require a fresh discovery and an explicit replacement. Replacement may append columns. It cannot remove, reorder, rename or retype existing columns. Never drop and recreate automatically.

### B. “Give me the one-minute average of my measurement Meter_Input.Watt for the last day.”

Resolve the full dotted name first. In this example `"Meter_Input.Watt"` is one table, `"value"` its numeric field and `"Type"` a tag. A shared Influx table instead needs a measurement predicate. Inspect the mapping before choosing SQL. If multiple fields or tag groups are plausible, expose the choice. Avoid mixing different series by default.

```sql
SELECT time_bucket('1 minute', "time") AS minute_utc,
       "Type", avg("value") AS mean_watts, count("value") AS samples
FROM "Meter_Input.Watt"
WHERE "time" >= CURRENT_TIMESTAMP - INTERVAL '1 day'
  AND "time" <  CURRENT_TIMESTAMP
GROUP BY 1, 2
ORDER BY 1, 2;
```

Default “last day” to a rolling 24 hours ending at a single server instant. Prefer binding the resolved UTC bounds for reproducibility. “Yesterday” uses a calendar day in the requested zone. “Last day with data” requires explicitly finding the latest reading. Always return the actual half-open interval, timezone, grouping, gaps and any partial edge buckets. If the requested interval is empty, offer the latest available interval separately. Never silently substitute historical data or fill missing samples with zero.

A full UTC day aligned to minutes has 1,440 possible buckets per tag group. Rolling windows may touch 1,441. Allow the caller to request enough rows within policy and page the result. Explicitly signal truncation if the cap is reached.

### C. “Why is this SQL slow? Show the plan and execution time.”

Start with a plan-only request, then offer a measured run. Return the raw plan plus structured operators, filters pushed down, row counts and step timings when available. Show unavailable metrics as unknown. Compare the same bindings, window and limits. Parallel task times may exceed wall time. `EXPLAIN ANALYZE` executes the read and returns its plan only. Never run the SQL twice implicitly or analyze a mutation.

### D. Other workflows to test

- Add a machine to a relational table using typed parameters, update a JSONB property by primary key, then join the equipment record with recent measurements.
- Create a time-series table and insert two samples with the same timestamp and tags. Explain how an omitted field survives and a supplied field is replaced.
- Publish an existing SQL source under an Influx name for Grafana, verify discovery, and show the difference between removing the mapping and deleting the source.
- Diagnose a gap by comparing row history with replication freshness before deciding that a sensor stopped reporting. Show the correct writer for a proposed change.

## Change execution and permissions

Use one **SQL change path** shared by all clients. Keep `run_query` strictly read-only. Expose data writes and DDL to authorized clients in the initial release. SQL reads never inherit administrator access just because the caller may create a view.

| Capability | Permitted action |
|---|---|
| `catalog.read` / `data.read` | Discover authorized database objects / read values and plans, including source reads in changes. |
| `data.write` | Supported SQL inserts, including time-series inserts, and ordinary relational updates and deletes. |
| `catalog.write` | Create tables, views, measurements and Influx mappings or make supported schema additions. |
| `catalog.drop` | Explicitly remove named objects within the database, subject to dependencies. |
| `database.create` / `database.drop` | Separate grants for native database lifecycle, restricted to explicitly configured target names. |
| `monitor` | Read redacted replication health. No implied data access. |

- Keep the existing engine’s role checks and add narrower MCP checks on the parsed statement, referenced sources, target, indirect effects and database. Apply permissions per database and principal. A grant on one database never expands a grant on another. Reject an empty data grant. Verify the current database and named target for native database DDL. Authorization to create a database does not confer access to all databases.
- `prepare_change(database, statement, parameters, requestId, timeoutMs)` parses one statement, checks node eligibility and validates names, types and dependencies. Include the canonical target and statement, bound-value summary, warnings, required scopes, and affected-row estimate **only when available**. Preview must never call the commit path. Identify broad changes, mapping redirection, implicit table creation, existing-view replacement and possible point overwrite.
- Bind an immutable plan to the principal, database, SQL, typed values, request ID, timeout, relevant catalog versions and writer identity. Suggested lifetime is five minutes. Return a handle and plan digest. Provide the full preview in pages if necessary. A plan alone grants no permission.
- Default to human approval through the authenticated admin endpoint outside the model’s tools. Show the execution target, exact SQL and values to the authorized reviewer. Allow an operator to preauthorize selected lower-risk operations such as inserts and new views per client and database. Require explicit human approval for destructive operations, unfiltered updates/deletes, replacements and redirects. A model-provided `confirmed: true` cannot authorize itself.
- `execute_change(database, planId, requestId)` accepts no replacement SQL. Recheck permissions, expiry, writer status and schema versions at execution. Guard catalog preconditions through commit. Reject stale plans and require a new preview. Consume approval once while allowing safe receipt lookup for retries. Data may change between preview and execution. Do not promise an exact affected count from preview.
- Use one autocommitted statement through [the existing statement path](../src/management/statements.rs). Respect its 256 KiB SQL limit, configured timeout and 50-second ceiling. No multi-statement scripts, session settings, explicit transactions, `RETURNING` or cancellation of a submitted write. Defer cluster administration, file access, failover and unrestricted server configuration.
- Return `requestId`, originating node, database, state, command tag, affected rows, commit index, delivery status and timing as applicable. Preserve `APPLIED`, `REJECTED` and `PENDING`. A missing receipt is an unknown outcome. A timeout after submission does not prove rollback. A local commit may still await a second copy.
- Check `get_operation` first after a lost response. Bind lookup to principal, database and operation. Reuse the identical input and request ID on the original writer within the advertised retention period. Reject changed input and never automatically replay on a different writer or after expiry. Replays may lack a command tag or row count. Never substitute zero.
- Respect [replication rules](../docs/replication-modes.md). A passive node can serve local reads and must reject writes. Active-active data changes follow the existing merge policy. DDL requires the catalog owner and a connected peer. Preserve majority checks in a cluster. Provide routing guidance without forwarding credentials.

## Time and result contract

**Every executed SQL statement must return server execution time.** This includes SELECT, plan-only EXPLAIN, EXPLAIN ANALYZE, DML and DDL. The same timing contract applies to InfluxQL and PromQL reads.

- Measure `executionMs` with a monotonic clock on the executing node from statement processing through result production or the write outcome. Include planning and any synchronous commit wait. Exclude client transit, page fetching and human approval. Report queue, planning, execution and replication wait breakdowns only where separately instrumented.
- Record duration on the job or change result itself. The existing job timestamps and optional statement history are useful for diagnostics. Never recover a duration by matching SQL text in that history. Carry the original duration unchanged on every result page. Return `elapsedMs` while running and final duration for failed or cancelled executions. Label pending write attempts and subsequent lookups separately. If a historical receipt lacks timing, say so explicitly.
- Include node, database, observation time, read index or commit index, row count, warnings, truncation and continuation separately. Preserve integer precision, decimal and timestamp precision and the distinction between SQL NULL and JSON null per the [management contract](../docs/management.md). Report replica freshness separately from local read position.
- Default to 100 rows per page and 1,000 per query. Permit explicitly larger results, for example 2,000 for one day of minute buckets. Suggested MCP ceilings are 10,000 rows, 256 KiB per serialized page, two active jobs per principal and eight per node. Apply lower server limits. Start with a ten-second timeout. Bound planning, scans, memory, cardinality and request sizes independently. Return a clear error for a single oversized row.
- After one second, return a running handle if needed. Bind job IDs and cursors to principal, database, node, expiry and snapshot. Preserve the existing ten-minute finished-job lifetime. Reauthorize polling and cancellation. Keep jobs on their owner node, use sticky routing and report expired or unavailable results. Never silently rerun on another snapshot.

## Configuration and trust

Omitting `mcp` from `node.yaml` leaves it disabled. Enabling it requires an explicit authentication mode and grants. The examples use port 18084. Choose a separate port for each process on the same host. Generate a distinct operator credential for the [management approval endpoint](../docs/mcp.md#safely-change-data-or-schema) when enabling writes. Only ordinary INSERT VALUES and creation of a new SQL view are eligible for preauthorization.

### 1. No credentials for a local lab

```yaml
mcp:
  enabled: true
  listen: 127.0.0.1:18084
  approval_token_hash: "<dedicated reviewer digest>"
  auth:
    mode: none
    databases: [lab]
    scopes: [catalog.read, data.read, data.write, catalog.write]
```

Connect to `http://127.0.0.1:18084/mcp`. Allow this mode only on loopback in a local profile. Reject wildcard binds, forwarded requests and browser origins. Never publish this listener through a reverse proxy. This example explicitly enables changes in a disposable lab, subject to approval. Default to read-only scopes when omitted. Every local process shares the configured privileges. Disallow preauthorized writes and native database lifecycle actions in anonymous mode. Treat them as one trust domain. Do not rely on MCP session IDs for identity. Prefer tokens on shared machines.

### 2. A dedicated access token

```yaml
mcp:
  enabled: true
  listen: 0.0.0.0:18084
  allowed_hosts: [db-lan.example.com]
  tls:
    cert_file: certs/db-lan.example.com.pem
    key_file: certs/db-lan.example.com.key
  approval_token_hash: "<dedicated reviewer digest>"
  auth:
    mode: token
    tokens:
      - id: analyst
        token_hash: "<digest from monsterdb token>"
        databases: [scada]
        scopes: [catalog.read, data.read]
      - id: builder
        token_hash: "<dedicated builder digest>"
        databases: [scada]
        scopes: [catalog.read, data.read, data.write, catalog.write]
        preauthorize: [insert, create_view]
      - id: operations
        token_hash: "<different digest>"
        scopes: [monitor]
```

Use `monsterdb token` to create a fresh credential per client, store only its digest and send the secret in the HTTP Authorization bearer header. Use constant-time verification, reject duplicate IDs and hashes, and keep MCP credentials separate from database login accounts. Support overlapping credentials for rotation, then remove the retired entry and restart the listener with the new configuration. Clients must support custom headers. A token identifies its holder, so avoid sharing it.

### 3. OAuth for teams

```yaml
mcp:
  enabled: true
  listen: 0.0.0.0:18084
  allowed_hosts: [db.example.com]
  tls:
    cert_file: certs/db.pem
    key_file: certs/db.key
  approval_token_hash: "<dedicated reviewer digest>"
  auth:
    mode: oauth
    issuer: https://login.example.com/realms/plant
    resource: https://db.example.com:18084/mcp
    grants:
      - scope: scada.reader
        databases: [scada]
        scopes: [catalog.read, data.read]
      - scope: scada.builder
        databases: [scada]
        scopes: [catalog.read, data.read, data.write, catalog.write]
      - scope: db.monitor
        scopes: [monitor]
```

MonsterDB acts as the OAuth resource server. The external identity provider handles sign-in, MFA, client registration, consent and token refresh. Start with one configured issuer, pre-registered clients, authorization code with PKCE and signed JWT access tokens. The provider must support the configured resource and audience. Defer opaque-token introspection.

- Publish RFC 9728 metadata at `/.well-known/oauth-protected-resource/mcp`. Advertise the configured issuer and external scopes. Return the metadata URL in the bearer challenge. Use 401 for missing or invalid credentials and 403 with the required scope for insufficient grants.
- Verify the signature using the configured issuer's discovered keys, allowed algorithms, issuer, audience, lifetime, access-token type and subject. Bound discovery and key refresh, handle key rotation and fail closed on unknown keys. Never accept ID tokens, a client-selected issuer or credentials meant for another service.
- Validate every request. Map issuer scopes to explicit local permissions per database. Preserve each grant's pairing of permission and database. Never combine unrelated scopes and databases into a wider cross-product. Never forward a bearer token to a peer, GraphQL or another API.

### Rules shared by all modes

- Every authorized caller can use `get_status` and dialect help. Require catalog access for data reads and restrict helper metadata to authorized objects. Keep the listener independent of LAN and dashboard accounts. Never inherit the [unrestricted local login](../src/auth.rs). Use a reader identity for queries. Grant only the engine role needed by a separately authorized change. Never pass an empty database list to an administrative identity.
- Validate the request host against the actual destination IP or exact configured hostname and expected port. Require HTTPS for remote access and all OAuth deployments. Ignore forwarded headers. Reject unexpected browser origins with 403. Allow exact HTTPS origins only by explicit opt-in for authenticated modes. Keep these rules separate from GraphQL CORS, LAN grants and `network.bind_address`.
- Use a distinct MCP principal namespace. Retain the issuer and subject for OAuth, the credential ID for tokens and a local reader for anonymous use. Redact credentials, statements, parameters, plan literals and returned data in MCP logs and the optional server query history. Do not expose other users’ jobs or history through system tables. Audit principal, tool, authorized target, outcome, duration and size. Treat database values and object names as untrusted data.

## Verification

| Scope | Purpose | Evidence |
|---|---|---|
| MCP protocol and authorization | Tool schemas, actual calls, denied operations, human approval, token rotation, TLS and PKCE | [Client](../api/mcp.mjs) and [OAuth provider](../api/mcp-oauth.mjs) |
| Generic SQL workflows | Verify every help example, combine 243 sources, regenerate a view, handle gaps and reject lossy mappings | [Generated fixture](../api/mcp-fixture.mjs) and [client composition](../api/mcp-compose.mjs) |
| Failure handling | Reject wrong writers, lose a majority, merge disconnected writers, interrupt an HTTP response and expire plans | [Replication suite](../api/mcp-replication.mjs) |
| Real data | Check values, plans, counts, point-in-time results and durable views on a disposable restore | [SCADA runner](../api/mcp-scada.mjs) |
| Shared services | Check SQL execution, Raft, the embedded console, startup with existing configurations and package contents | [Repository suites](../docs/testing.md), [release smoke test](../api/release.mjs) and [archive verification](../api/package.mjs) |

### SCADA check

A 2026-12-28 Windows debug run used an isolated restore with 243 time-series tables, six relational tables and an estimated 2,347,230,307 series rows. It verified all 1,440 one-minute buckets for 2026-12-24 UTC via PostgreSQL and the live-row histogram. InfluxQL and instant PromQL matched their direct HTTP responses. The combined SQL view returned numeric and text readings before and after restart.

| Workload | First MCP execution (ms) | Repeated MCP execution (ms) | Repeated direct client time (ms) | Repeated structured bytes |
|---|---:|---:|---:|---:|
| Latest ten points on one series | 125.6 | 77.1 | 65.3 | 1,518 |
| Indexed tag discovery | 26.1 | 8.5 | 11.8 | 942 |
| One-minute aggregates, 13 pages | 85.3 | 68.8 | 86.1 | 98,302 |
| Plan for the 243-source union | 877.6 | 1,170.4 | 883.9 | 151,578 |

The first request followed node startup with persisted tag indexes. OS caches remained enabled. Each value represents one observation on a shared development machine. Direct client times include transport and decoding. MCP times measure server processing. This checks execution and result fidelity, with no speed threshold. The server's peak working set before restart was 142,090,240 bytes. The view change took 228.1 ms to prepare and 246.9 ms including submission, excluding human approval.

## Implementation and acceptance checklist

- [x] **Transport and access.** Verify default-off, discovery, permissions and real MCP client calls on Windows and Linux. Test loopback isolation, TLS, Host/Origin checks, token rotation, OAuth discovery and PKCE sign-in, audience and issuer rejection, key rotation, revoked access, mixed database grants and log redaction.
- [x] **Dialect and discovery.** Exercise `get_sql_help` and MCP resources against the same tested examples. Verify all object types, time-series columns, dotted names, case-sensitive tags, dependency metadata, catalog changes during pagination, and all three forms of `CREATE INFLUX DATABASE`.
- [x] **Query and explain.** Verify SQL, InfluxQL and PromQL against direct engine results. Test precision, JSON nulls, expiry, cancellation and ownership. Compare 1,440 one-minute results on an aligned full-day fixture, multiple tag groups, missing intervals and an empty recent window. Verify plan-only does not execute the read and analyzed mode executes once. Check timing for every completed statement and across pages.
- [x] **Data and schema changes.** Run authorized inserts, updates, deletes, native and Influx DDL, view creation and replacement on disposable databases. Verify visible results after restart. Test read-only clients, unauthorized targets, indirect source access, multiple statements, altered parameters, missing approval, stale plans, concurrent execution and duplicate request IDs. Confirm no write on preview or denied execution.
- [x] **Composition test.** Exercise the agent workflow with an SDK client that uses the generic tools to combine all time-series tables. Use an anonymized test fixture with 243 time-series tables (223 numeric and 20 text) and six relational tables. Page discovery. Verify exactly one branch per time-series table, correct source labels and typed nulls, duplicate preservation, filtering and correct numeric/text results. Add a table and regenerate the view explicitly. Repeat with differing tag sets and an incompatible field to test diagnostics.
- [x] **Replication and failure.** Test standalone, lost majority, passive rejection, disconnected active-active writers, catalog-owner restrictions, reconnect, strict two-copy waits, lost replies and writer restarts. Confirm stale reads are labeled and no write is retried on another node. Verify receipt timing and distinguish replay from execution.
- [x] **Scale and packaging.** Benchmark first and repeated latest-row, tag discovery, bucketed aggregate and union-plan requests against direct queries, recording cache conditions. Record execution time, planning cost where available, memory and output bytes. Use disposable data for all mutation tests. Generate the YAML configuration schema from Rust, include examples and operational documentation, and run Rust, API, MCP client and release checks on extracted debug packages. Existing configurations must start unchanged.

## Protocol references

Use the MCP specifications for [Streamable HTTP](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http), [tools](https://modelcontextprotocol.io/specification/2026-07-28/server/tools) and [authorization](https://modelcontextprotocol.io/specification/2026-07-28/basic/authorization). Follow the existing [management contract](../docs/management.md) for type fidelity, snapshot semantics and operational limits.
