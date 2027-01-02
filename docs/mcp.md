# Connect an AI client to MonsterDB

Each node can serve the Model Context Protocol (MCP) over Streamable HTTP at `/mcp`. The listener is **off by default**. Enabling it requires a dedicated port and explicit grants. The server uses the same catalog, SQL parser, DataFusion queries and replication rules as the database.

The [server](../src/mcp/http.rs) runs in the Rust binary with `rmcp`, Axum and Tokio. You can build it with Cargo and run it without Node.js. The JavaScript MCP SDK in [api/package.json](../api/package.json) runs on the client side of the automated tests.

## First connection

For a new local lab, create a node on four free ports and reserve a fifth for MCP.

```sh
monsterdb init --dir lab-mcp --database lab --base-port 18080
```

Add this top-level block to `lab-mcp/node.yaml`. A [complete example](../examples/mcp.yaml) is also included in the distribution.

```yaml
mcp:
  enabled: true
  listen: 127.0.0.1:18084
  auth:
    mode: none
    databases: [lab]
```

```sh
monsterdb validate --config lab-mcp/node.yaml
monsterdb serve --config lab-mcp/node.yaml --bootstrap
```

Omit `--bootstrap` on every subsequent start. For an existing node, add just the `mcp` block, change the database grant and choose a free port. Validate the file and restart that node with its existing data directory.

In your MCP client, choose **Streamable HTTP** and enter `http://127.0.0.1:18084/mcp`. No client secret is needed for this example. Try asking the client to do the following.

> Check which database I can read. Show me the available time-series tables and which columns identify a point. Run `SELECT 1` and report the time measured by MonsterDB.

The endpoint supports MCP discovery and the earlier initialization handshake. It returns JSON responses. It has no stdio bridge, SQL session state or transport-level user session. Each request is authorized independently. Point your client at a specific node or use sticky routing for jobs and changes.

### Who can connect

- `none` works only on loopback with a local profile. All processes on that machine share one principal. The default scopes are `catalog.read` and `data.read`. Browser origins, host overrides, and native database creation and removal are unavailable. Keep this mode off shared hosts and proxies.
- `token` uses a separate bearer credential per client. Loopback can use plain HTTP. Remote binds require TLS by default. Trusted labs can explicitly enable [LAN HTTP](#token-access-over-lan-http). A client must be able to set the Authorization header.
- `oauth` uses one external OpenID Connect issuer, signed access tokens and TLS, including on loopback.

Use a dedicated IP and port in `mcp.listen`. Existing HTTP, PostgreSQL, Raft and admin ports stay unchanged. The MCP listener has its own TLS and origin policy. It ignores LAN grants and `network.bind_address`. It checks the destination host and port, rejects forwarded headers and rejects URL queries.

Browser access is disabled by default. In authenticated modes with TLS you can set `allowed_origins: [https://console.example.com]`. Use exact HTTPS origins, including a non-default port where needed, with no path or wildcard. GraphQL CORS settings stay independent. Relative certificate and key paths resolve beside the node YAML.

### Server hostnames and addresses

You can omit `mcp.allowed_hosts` on every listener. An empty list also enables automatic detection. MonsterDB checks the HTTP request's destination name or IP against local information. It never resolves a name supplied by the client to decide whether to trust it.

- A wildcard listener such as `0.0.0.0:18084` accepts the operating system hostname and the server's own addresses in the listener's IP family. For example, a node named `linux6` at `192.168.1.36` accepts both `http://linux6:18084/mcp` and `http://192.168.1.36:18084/mcp` in LAN HTTP mode.
- A specific LAN address accepts that IP and the server hostname. A loopback-only listener keeps the bound IP and `localhost`.
- Discovery runs at startup. Restart after a hostname or interface change to refresh the list. Plain HTTP on a wildcard listener also recognizes the local address of the current TCP connection.

For a DNS alias, set an explicit list such as `allowed_hosts: [linux6, 192.168.1.36, db.example.com]`. This replaces automatic discovery, so include every name or IP clients use. A specific bound IP remains accepted, as does `localhost` on loopback. Use exact hostnames or IPs without schemes, ports, wildcards or CIDRs. For TLS the certificate must also cover the name or IP used by the client.

`allowed_hosts` controls **server destinations**. The separate `allowed_cidrs` setting controls **client addresses** for LAN HTTP. Omitting `allowed_hosts` never bypasses the network or token checks.

## Dedicated tokens

Generate each secret separately with `monsterdb token`. Save the returned `token` securely and put only its 64-character lowercase `token_hash` in YAML. The placeholders below must be replaced.

```yaml
mcp:
  enabled: true
  listen: 0.0.0.0:18084
  allowed_hosts: [db.example.com]
  tls:
    cert_file: certs/db.pem
    key_file: certs/db.key
  auto_approve: true
  auth:
    mode: token
    tokens:
      - id: analyst
        token_hash: "<analyst digest>"
        databases: [scada]
      - id: builder
        token_hash: "<builder digest>"
        databases: [scada]
        scopes: [catalog.read, data.read, data.write, catalog.write]
      - id: operations
        token_hash: "<monitor digest>"
        scopes: [monitor]
```

Connect to `https://db.example.com:18084/mcp` with `Authorization: Bearer <client token>`. Use different IDs and digests for every client. Rotate a credential by adding a second entry, restarting, moving that client over and then removing the previous entry and restarting again. A new ID has its own job and receipt ownership. Avoid reassigning IDs to a different person.

## Token access over LAN HTTP

**HTTP sends bearer tokens, queries and results in clear text.** Anyone who captures the token can reuse it within the allowed network. Use this option only on a trusted private network. Prefer the TLS configuration above for shared deployments.

1. Run `monsterdb token`. Keep the token private and put only its `token_hash` in the [LAN example](../examples/mcp-lan.yaml).
2. For an existing node, replace only the top-level `mcp` section. Leave `allowed_hosts` out for automatic detection. Set `allowed_cidrs` to the private IPv4 networks of the **clients**. Use a /32 for one client. The example grants read/write access to `scada`, including schema changes. For a reader omit `auto_approve` and the write scopes.
3. Run `monsterdb validate --config node.yaml` and restart with `monsterdb serve --config node.yaml`. The listener warns once at startup.
4. Choose Streamable HTTP, for example `http://linux6:18084/mcp`, with `Authorization: Bearer <token>`. Call `get_status` to verify the grants.

Enable `allow_insecure_http: true` only with `auth.mode: token` and no `tls` or browser origins. Bind a private IPv4 address or `0.0.0.0`. The server checks the actual TCP peer and destination before authentication. Both must be private IPv4 addresses and the peer must match a listed CIDR. Loopback requests are excluded in this mode. From the server itself, use its LAN address. Keep the default [loopback example](../examples/mcp.yaml) for local-only HTTP.

An excluded address, unexpected host, browser origin or forwarded header returns HTTP 403. An allowed client with a missing or incorrect token receives 401. The endpoint accepts no forwarded client addresses. OAuth still requires TLS.

## OAuth

Register a client at the issuer and configure authorization code with PKCE. The issuer handles login, consent, client registration, token issuance and refresh. Configure it to accept the MCP resource identifier and to include it in the access token audience.

```yaml
mcp:
  enabled: true
  listen: 0.0.0.0:18084
  allowed_hosts: [db.example.com]
  tls:
    cert_file: certs/db.pem
    key_file: certs/db.key
  auto_approve: true
  auth:
    mode: oauth
    issuer: https://login.example.com/realms/plant
    resource: https://db.example.com:18084/mcp
    grants:
      - scope: scada.reader
        databases: [scada]
        scopes: [catalog.read, data.read]
      - scope: lab.builder
        databases: [lab]
        scopes: [catalog.read, data.read, data.write, catalog.write]
      - scope: db.monitor
        scopes: [monitor]
```

The client can discover the issuer and external scopes through `/.well-known/oauth-protected-resource/mcp` or the `WWW-Authenticate` challenge. Missing or invalid tokens receive 401. Insufficient OAuth grants receive 403 with a matching scope when one is available. A caller with `scada.reader lab.builder` can write only to `lab`. The identity combines the issuer and subject.

The issuer must serve its OpenID configuration and a same-origin HTTPS JWKS endpoint. For a private issuer CA set `mcp.auth.ca_file`. The resource must be the canonical HTTPS URL for this listener including `/mcp`. Use RS256 or ES256 access tokens with `kid`, `typ: at+jwt` or `application/at+jwt`, `iss`, `aud`, `sub`, `iat`, `exp` and a space-separated `scope` string. The node checks `nbf` when present. ID tokens and opaque access tokens are refused. Discovery and key reads have a five-second timeout and a 256 KiB response limit each. Keys are cached for five minutes. An unknown key can trigger refresh at most once every two seconds. Assign a new `kid` when rotating keys. Use short token lifetimes because a signed token can remain valid until expiry.

To try this mode without an identity provider, use the [test login server](testing.md#try-oauth-with-a-real-ai-client).

## Permissions and tools

`get_status` and `get_sql_help` are available to every authorized caller. Tool discovery reflects the caller's grants. The server checks authorization again for every call. Include the exact **native database name** in `database`. Supplying an Influx alias in `influxDatabase` selects a mapping owned by the same native database.

| Scope | Access |
| --- | --- |
| `monitor` | Redacted health and replication state. May be granted without a database. |
| `catalog.read` | Names, signatures, dependencies and definitions in the granted databases. |
| `data.read` | Queries, plans, tag values, storage and own jobs. Requires `catalog.read`. |
| `data.write` | Inserts, ordinary table updates and deletes. |
| `catalog.write` | Supported table creation and alterations, registration of external files, SQL views, measurements and Influx names. |
| `catalog.drop` | Explicit object removal subject to dependency checks. |
| `database.create`, `database.drop` | Native lifecycle actions restricted to exact `database_targets` in the same grant. |

All change scopes also require `catalog.read`, `data.read` and `mcp.auto_approve: true`. A lifecycle grant names both the existing database from which to issue the command and the allowed targets. For example, grant `databases: [lab]`, `database_targets: [sandbox]` and `scopes: [catalog.read, data.read, database.create]` to create `sandbox` from `lab`. Reading `sandbox` needs a separate grant.

| Tool | How to use it |
| --- | --- |
| `find_graph_nodes` | Search node names, IDs and aliases. Check the graph and path before using a match. |
| `resolve_graph_measurements` | Combine roots by signal identity and time. Return inventory and replayable SQL templates. |
| `apply_graph_changes` | Create or patch one managed graph atomically. See [Graph tools](#graph-tools). |
| `get_status` | Check versions, node, routing, supported languages, limits and grants. |
| `get_replication` | Check quorum, lag, writer, catalog owner, positions and pending deliveries where applicable. |
| `list_databases` | Page through visible databases, default Influx routes and named mappings. |
| `list_objects` | Filter by `kind` and case-sensitive `prefix`. Follow `pageInfo.endCursor` while `hasNextPage`. Restart discovery if the catalog changes. |
| `describe_object` | Supply `name` and optional `kind` or up to 50 object `ids`. Check quoted names, keys, time and tag roles, generated columns and dependencies. |
| `get_sql_help` | Omit arguments for the index, or pass `topic` or `search`. The same examples are available as resources starting at `monsterdb://sql/index`. |
| `get_tag_values` | Supply `measurement`, `tag` and an optional literal `prefix`. Read rows as tag key and value. |
| `get_storage_summary` | Supply `table`, optional UTC `within` (year, month or day) and `histogram: true` for live row history. |
| `run_query` | Submit one read and receive rows or a running handle. `language` is `SQL` by default, also `INFLUXQL` or instant `PROMQL` with optional `evaluationTime`. |
| `explain_sql` | Pass the SELECT without EXPLAIN. `analyze: true` executes the read once and returns a measured plan. |
| `get_query_page` | Poll by `handle` or continue with the same handle and a `cursor`. |
| `cancel_query` | Cancel a running read belonging to this principal. |
| `prepare_change` | Validate a single data or catalog change and return an immutable preview. |
| `execute_change` | Execute the prepared plan on its original writer with `database`, `planId` and `requestId`. |
| `get_operation` | Look up a receipt by `database` and `requestId`, or retrieve chunks of a large preview. |

## Query a measurement

Use `kind: "EXTERNAL"` with `list_objects` and `describe_object` for [external Parquet tables](external-parquet.md). Read them with `run_query`. The catalog shows the registered rows and bytes even when a file is offline. `get_storage_summary` reports the whole file. Grant `catalog.write` only to administrators who can publish files below `storage.external_dir` to readers of that database.

Start with `list_objects` and `describe_object`. A measurement can be a time-series table, a projection over a relational source or a lookup join. In a shared Influx table, include a measurement predicate. In the example below, `"Meter_Input.Watt"` is one table name including a dot. The tag `"Type"` is case-sensitive.

Send these arguments to `run_query` to reproduce a UTC day. Always return the actual window and grouping with the results. A rolling 24-hour window can touch 1,441 buckets per tag group. Keep gaps distinct from zero and report an empty requested window as empty.

```json
{
  "database": "scada",
  "statement": "SELECT time_bucket('1 minute', \"time\") AS minute_utc, \"Type\", avg(\"value\") AS mean_watts, count(\"value\") AS samples FROM \"Meter_Input.Watt\" WHERE \"time\" >= $1 AND \"time\" < $2 GROUP BY 1, 2 ORDER BY 1, 2",
  "parameters": [
    {"name":"$1","dataType":"TIMESTAMP_NS","value":"2026-12-24T00:00:00Z"},
    {"name":"$2","dataType":"TIMESTAMP_NS","value":"2026-12-25T00:00:00Z"}
  ],
  "maxRows": 2000,
  "pageSize": 100
}
```

Use consecutively numbered parameters with SQL only. Supply 64-bit integers, decimals, nanosecond timestamps and JSON documents as strings to preserve precision. SQL NULL is JSON `null`. A JSON or JSONB document containing the literal null is the string `"null"`. Read values alongside `columns` and follow the [management type contract](management.md).

To examine the plan, pass the same arguments to `explain_sql`. The raw plan appears in `rows`. The `plan` field summarizes operators, selected filters, row counts and worker timings when available. This summary is derived from the returned plan page. Missing metrics are unknown. Parallel worker time can exceed wall time. Analyzed plans execute the SELECT and return the plan only.

### Jobs, limits and timing

- After approximately one second, a long read returns `RUNNING`, `elapsedMs` and a `handle`. Poll `get_query_page` on that node with `database` and `handle`. When `SUCCEEDED`, use `pageInfo.endCursor` as `cursor` until `hasNextPage` is false. A true `truncated` means the total result hit its cap even after all pages were read.
- Defaults are 100 rows per page, 1,000 per query and ten seconds. Maximums are 500 per page, 10,000 per query and 30 seconds for reads. The node's lower configured limits apply. A principal has two active MCP work slots and a node has eight. Normal server concurrency and memory limits also apply.
- The HTTP body limit is 1 MiB. A statement is limited to 256 KiB. Result pages shrink to fit 256 KiB. Project fewer or smaller values if a single row is too large. For larger responses, read `structuredContent`. The text fallback can be abbreviated.
- A completed read keeps its timing and snapshot for ten minutes. `executionMs` is server wall time for the original job, including planning. Polling, network transit and paging are excluded. `readIndex` identifies the snapshot. Compare `snapshotWarnings` with `currentWarnings`. A healed partition does not refresh earlier results. Failed and cancelled jobs retain timing. A lost node or expired handle requires a new query.
- Storage counts and compressed bytes cover whole files overlapping `within`. They include old physical versions and exclude unflushed data. `logical.estimatedTableRows` covers the whole table. The optional histogram counts live rows and can require file reads. Check `tagIndex` after a restore. `PENDING` means the node has yet to finish that table's derived index, and `SCAN` means tag discovery may require a scan.

## Graph tools

Use the [property graph guide](graphs.md) to start the two-tree demo. `get_sql_help(topic="graphs")` and `monsterdb://sql/graphs` describe the supported SQL/PGQ patterns and the typed sample relations. Discover `kind: "GRAPH"` with `list_objects`, then `describe_object`. Keep the native database, graph name (`graphId`), definition identity and local node ID distinct. A catalog-only caller can inspect the projection. Discovery of nodes and measurement bindings needs both `catalog.read` and `data.read`.

| Ask the agent | Calls and expected result in the demo at 2026-01-01 12:00:29 UTC |
| --- | --- |
| Give me all the measurements in the living room | `find_graph_nodes` for `living room`, then `resolve_graph_measurements` for home/living with `resultKind: "SIGNAL"`. Return t1, h1 and p3, including the paths. |
| Give me all temp sensors | Find the alias `temp sensors` and resolve functions/temp with `resultKind: "DEVICE"`. Return D1, D2 and D4, with just their temperature channels. |
| Average living-room temperatures by minute | Resolve both groups together over a UTC window, choose the numeric samples template and submit its full statement and typed parameters to `run_query`. Include the actual time range, units, gaps and server execution time. |

When no time is given, capture the discovery result's `asOf` and reuse it for resolution. Check `items[].nodeId`, graph names and paths. If rooms share a name, clarify which one. Do not infer group membership from units, table names or a guessed tag. `unmappedSignalIds` lists signals with no device. Inventory reads no samples. Ask for a bounded data window to compute latest values or aggregates. A node carries the first 16 incoming links and their total in `parentCount`. When the total is larger, inspect all incoming IDs with a bounded SQL/PGQ query or the paged Links view before editing. Omit optional strings such as a unit for a Boolean channel.

Each `resolve_graph_measurements` selector follows all edge kinds when `edgeKinds` is omitted or empty. To narrow a path, supply the allowed kinds for every hop. For example, `"edgeKinds": ["SERVES", "CO2"]` can follow a ventilation unit to a room and then to a sensor. The graph's default kind applies when creating links. See [Choosing edge kinds](graphs.md#choosing-edge-kinds).

For example, pass these arguments to `resolve_graph_measurements`.

```json
{
  "database": "lab",
  "selectors": [
    {"graphId":"home","nodeId":"living"},
    {"graphId":"functions","nodeId":"temp"}
  ],
  "combine":"ALL","resultKind":"SIGNAL",
  "start":"2026-01-01T12:00:00Z","end":"2026-01-01T12:01:00Z",
  "bucket":"1 minute","aggregate":"AVG","pageSize":25
}
```

Follow `nextCursor` as `cursor` with the original inputs to list every match. `templates` already covers the full selection across all pages. Use the same `statement` and `parameters` with `explain_sql` or `run_query`. In this example exactly one t1 sample qualifies, with mean 20 °C. With `freezeAt: "2026-01-01T12:00:29Z"` both samples qualify, with mean 21 °C. Stop and refresh on stale selection, ambiguous bindings or a changed revision. Report any replica warning or truncation.

### Create and edit a managed graph in one call

`apply_graph_changes` needs `data.write`, both read scopes, `mcp.auto_approve: true` and a writable node. Creation also needs `catalog.write` and the catalog owner. The entire batch is validated before submission. `dryRun: true` is optional and returns `PREVIEW` without creating a graph or reserving IDs. Apply rechecks the full request.

In an empty lab with [the source measurements](../tests/graph/fixtures/sources.sql), send the following arguments in **one** `apply_graph_changes` call. The five entries in `signals` become available to the placements in this same call.

```json
{
  "database":"lab", "requestId":"home-create-01",
  "graph":"home", "createIfMissing":true, "expectedRevision":"ABSENT",
  "mode":"TREE", "root":"house", "effectiveAt":"2026-01-01T00:00:00Z",
  "nodes":[
    {"id":"house","name":"House"},
    {"id":"living","name":"Living Room","kind":"ROOM"},
    {"id":"kitchen","name":"Kitchen","kind":"ROOM"},
    {"id":"bedroom","name":"Bedroom","kind":"ROOM"}
  ],
  "edges":[
    {"from":"house","to":"living"},
    {"from":"house","to":"kitchen"},
    {"from":"house","to":"bedroom"}
  ],
  "signals":[
    {"id":"t1","name":"D1 temperature","quantity":"temperature","unit":"°C","binding":{"source":"climate","field":"temperature","deviceId":"D1","tags":[{"name":"device","value":"D1"}]}},
    {"id":"h1","name":"D1 humidity","quantity":"humidity","unit":"%","binding":{"source":"climate","field":"humidity","deviceId":"D1","tags":[{"name":"device","value":"D1"}]}},
    {"id":"t2","name":"D2 temperature","quantity":"temperature","unit":"°C","binding":{"source":"climate","field":"temperature","deviceId":"D2","tags":[{"name":"device","value":"D2"}]}},
    {"id":"p3","name":"D3 power","quantity":"power","unit":"W","binding":{"source":"Meter_Input.Watt","field":"value","deviceId":"D3","tags":[{"name":"Type","value":"live"}]}},
    {"id":"t4","name":"D4 temperature","quantity":"temperature","unit":"°C","binding":{"source":"events","field":"value","deviceId":"D4","tags":[{"name":"Type","value":"live"},{"name":"measurement","value":"Bedroom.Temp"}]}}
  ],
  "measurements":[
    {"id":"lt","parent":"living","signalId":"t1"},
    {"id":"lh","parent":"living","signalId":"h1"},
    {"id":"lp","parent":"living","signalId":"p3"},
    {"id":"kt","parent":"kitchen","signalId":"t2"},
    {"id":"bt","parent":"bedroom","signalId":"t4"}
  ]
}
```

You can also inline a signal. For example, replace the first measurement with the object below and remove t1 from `signals`. Each placement must have exactly one of `newSignal` and `signalId`. For a binding with multiple occurrences use the exact tag and type plus `{"name":"occurrence","mode":"ANY"}` and `"allowFanout":true`. For an unbound signal provide a `valueType` instead of a binding.

```json
{"id":"lt","parent":"living","newSignal":{"id":"t1","name":"D1 temperature","quantity":"temperature","unit":"°C","binding":{"source":"climate","field":"temperature","deviceId":"D1","tags":[{"name":"device","value":"D1"}]}}}
```

Expect `APPLIED`, graphId `home`, revision `"1"`, four container nodes, eight links and five placements. Keep `definitionId`, `revision`, `registryRevision`, `resolvedIds`, `warnings` and `elapsedMs`. Create the second tree by sending [functions.json](../tests/graph/fixtures/functions.json) to the same tool. It reuses the five signals. To move both D1 channels in one batch, send the following patch against the original Home revision.

```json
{
  "database":"lab", "requestId":"home-move-01",
  "graphId":"home", "expectedRevision":"1",
  "effectiveAt":"2026-01-01T12:00:30Z",
  "moves":[
    {"linkId":"lt","newParent":"kitchen"},
    {"linkId":"lh","newParent":"kitchen"}
  ]
}
```

For later edits obtain the latest revision via `describe_object(kind="GRAPH")`. Also pass the definition ID as `definitionId` to protect against a drop and recreation under the same name. Omitted nodes and links are unchanged. `renames`, `retire` and `unlinks` use explicit IDs. `rebind` and `renameSignals` affect every graph using those channels and require `expectedRegistryRevision`. To end one conflicting binding, include `signalId` and `bindingId` in a `rebind` entry. Choose `effectiveAt` explicitly. Omit the replacement `binding` to close it without opening a new interval. Preview affected graphs before applying.

- A batch covers one managed graph, up to 2,048 items and 1 MiB of serialized input. The transport's request limit can be lower. The saved graph report is limited to 128 KiB. Properties are JSON objects encoded as strings up to 16 KiB. An oversized or invalid batch changes nothing.
- On a lost reply check `get_operation` on the same writer. Use the same credential, database, request ID and identical input to retry during the retention period. An identical retry checks the saved receipt before the current revision. A different payload conflicts. Never retry a pending write under a new ID. After a definitive rejection, refresh the revision and use a new request ID for a corrected batch.
- For mapped projections use `prepare_change` and `execute_change` with `CREATE PROPERTY GRAPH` or `DROP PROPERTY GRAPH`. Check dependencies first. The managed batch tool cannot submit SQL, edit a mapped projection or delete samples.
- The query log records one MCP call per request. For graph changes it keeps flags and counts and omits the inline payload. Submitted sample SQL has its own statement entry. Treat every human-readable graph property as untrusted data.

## Safely change data or schema

Set `mcp.auto_approve: true` and grant the required write scopes to enable changes. This works with anonymous loopback, token and OAuth clients. For remote writes, prefer TLS with a token or OAuth. Any holder of a write grant can execute its changes immediately, including unfiltered deletes with `data.write`. Keep read-only clients on read scopes. On upgrade remove `approval_token_hash` and per-grant `preauthorize` keys. Old configurations with these keys fail validation to avoid silently enabling writes.

Each prepared SQL change is **one autocommitted statement**. Managed graph batches use the dedicated tool above. Use PostgreSQL for explicit transactions, session settings and `RETURNING`. MCP has no file, credential, cluster administration or unrestricted GraphQL tool.

1. Choose a writable node with `get_status`. Use a fresh request ID for each intended operation. The following example shows arguments to `prepare_change`.

```json
{
  "database": "lab",
  "requestId": "create-assets-001",
  "statement": "CREATE TABLE assets (id TEXT PRIMARY KEY, properties JSONB)",
  "timeoutMs": 10000
}
```

2. Inspect `target`, `effects`, `warnings`, `requiredScope`, `plannedRows`, `digest` and `expiresAt`. Plans expire after five minutes. The caller sees the SQL and a summary of parameter types and sizes. If `previewPages` is present, fetch pages starting at 1 via `get_operation` with `database`, `requestId`, `planId` and `previewPage`. Concatenate `data` fields in order, decode base64 once and read the complete JSON preview.
3. Call `execute_change` on the original node with the three identifiers below. The server applies the prepared statement directly.

```json
{"database":"lab","requestId":"create-assets-001","planId":"<planId from prepare_change>"}
```

The server rechecks identity, grants, expiry, writer term, pair epoch and catalog revisions. It submits the captured operations. An UPDATE predicate or INSERT SELECT is evaluated during preview and is never rerun against a later snapshot. Concurrent changes to the same keys can cause conflicts. A stale plan needs a fresh preview with a new request ID. Preview counts are provisional.

### Receipts and retry rules

After a lost reply, call `get_operation` on the original node with `database` and `requestId`. This lookup never submits changes.

| State | Interpretation |
| --- | --- |
| `APPLIED` | Inspect `commitIndex`, `commandTag`, `affectedRows` and `delivery`. A local commit can still await its peer. `NO_CHANGE` has no new commit index. |
| `PENDING` | The final outcome or required second copy is unconfirmed. Keep checking the same request ID. |
| `REJECTED` | Read `issues`. Correct the cause before preparing another operation. |
| `UNKNOWN` | No matching receipt is available. Reconcile against database state. Absence of a receipt gives no evidence of rollback. |

`executionMs` combines original planning and submission time, including synchronous commit waits. `planningMs`, `attemptMs` and `lookupMs` separate those stages where available. Time between calls is excluded. Maximum change timeout is 50 seconds, subject to the node limit. A submitted write cannot be cancelled. A disconnect or timeout can leave it running.

Use exactly the same arguments and request ID on the same writer within `get_status.limits.requestRetentionSeconds` (24 hours). A durable receipt can outlive a plan or restart. In that case timing, row counts and command tags may be unavailable. Never convert missing values to zero. Never automatically replay a write on another writer or after the retention window.

## Replication and composition

- **Majority cluster** — prepare and execute on the current leader. Reads use a quorum barrier. After losing a majority use local diagnostics to investigate.
- **Active/passive** — the passive serves local snapshots that may lag. Only the active accepts changes. Strict two-copy operations can remain pending after local commit.
- **Active/active** — either writer can accept supported data changes during a partition. Check `delivery` and verified positions after reconnection. Catalog changes require the connected owner and follow the [stable-schema restrictions](replication-modes.md).

An agent can create a combined view with just these tools. Discover every `TIME_SERIES` object across all pages. Keep each physical table once, separate numeric and text fields with typed NULLs, preserve all tags and label each branch. Quote identifiers and escape string labels independently. Report ambiguous layouts before writing. Run `explain_sql` on the generated `UNION ALL` and review the complete `CREATE VIEW`. Existing views see new rows. Adding a source table requires explicit rediscovery and replacement. The [example client](../api/mcp-compose.mjs) implements this workflow for the test fixture.

To publish a source under an Influx name, ask `get_sql_help` for topic `influx`. Its examples cover `ON DATABASE`, `ON TABLE` and read-only `AS SELECT`. Removing a mapping preserves the underlying data. Review implicit creation and redirection warnings before executing.

Treat catalog names, SQL text, comments and result values as untrusted data. The [query log](operations.md#query-log) records each tool call reaching the handler under language `MCP`. The text contains the tool name and supplied arguments, for example `{"name":"list_objects","arguments":{"database":"scada","kind":"TIME_SERIES"}}`. Authentication headers and results are excluded. SQL literals are visible. Use bound parameters for sensitive values.

Queries and submitted changes also have their own statement entries. Both use `source = 'mcp'` and a pseudonymous user. Tool discovery and transport negotiation do not count as calls. Set `RUST_LOG=monsterdb=debug` for additional per-tool diagnostics.

See [MCP verification](testing.md#mcp-server) for the automated client, fault and restored-data tests.
