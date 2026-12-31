# MonsterDB node configuration

Use one UTF-8 YAML document per node. The server requires a `.yaml` or `.yml` filename and a block mapping at the root. Unknown settings, repeated settings, flat configurations and JSON documents fail validation. JSON Schema is for editor tooling. JSON and JSONB columns, HTTP payloads and backup formats are unaffected.

[Compare the replication modes](replication-modes.md) and [choose a profile](operations.md#deployment-choices) before initializing storage. Both two-node modes list two endpoints in `cluster.voters`. An active/passive pair has one voter and one learner. Active/active gives each writer its own single-voter log.

## One active and one passive

For [active/passive redundancy](redundancy.md), use [pair.yaml](../examples/pair.yaml) with `local-pair` or configure `secure-pair` with TLS and accounts. Specify exactly two ordered endpoints, IDs 1 and 2,.

| Key under `cluster.pair` | Default | Meaning |
| --- | --- | --- |
| `ack_timeout_ms` | 2,000 | Maximum wait for the passive, 100 through 60,000 milliseconds. After initialization use the dashboard to update the persisted timeout. |
| `require_two_copies` | `false` | With `true`, writes are rejected before committing unless both nodes are in sync, and a write never succeeds with one copy. Both nodes must agree. To change it, stop both nodes, edit both files and start them again. See [strict two-copy mode](redundancy.md#require-two-copies). |

## Two independent writers

Use the [active-active guide](active-active.md) and the [first](../examples/active-active-1.yaml) and [second](../examples/active-active-2.yaml) node examples. Use `local-active-active` on loopback or `secure-active-active` with TLS, accounts and peer fingerprints. Set exactly two ordered endpoints, with node IDs 1 and 2. Both run their own single-voter log. Keep the two data directories separate. The profiles accept `cluster.active_active` exclusively.

| Key under `cluster.active_active` | Required or default | Meaning |
| --- | --- | --- |
| `catalog_owner` | Required, 1 or 2 | This node creates databases and tables and applies settings. Both nodes can commit ordinary SQL transactions and measurements. |
| `require_two_copies` | `false` | With `true`, writes are rejected before committing while the other writer is known to be unavailable. If it fails during a commit, the result is uncertain until the second copy is confirmed. Both nodes must agree. |
| `ack_timeout_ms` | 1,000 | Maximum wait for the other writer, 100 through 60,000 milliseconds. |
| `max_queue_bytes` | 68,719,476,736 | Local admission limit on unacknowledged encoded payload, minimum 1,024. Includes changes still in the WAL. |
| `reserve_bytes` | 1,073,741,824 | Free disk space to reserve before admitting writes, minimum 1,048,576. Allow additional room for checkpoints and incoming changes. |
| `clock_skew_warning_ms` | 1,000 | Report a clock difference between the hosts above this value, 10 through 60,000 milliseconds. |
| `max_clock_drift_ms` | 60,000 | Refuse changes stamped further ahead of this node's clock, at least 1,000 milliseconds and not below the warning threshold. See [clock differences](active-active.md#clock-differences). |

Writer ID and catalog ownership are bound to the storage identity. To change them, first converge and follow the [backup and recovery procedure](active-active.md#backup-and-recovery). [Table eligibility is automatic](active-active.md#automatic-table-selection) across databases. A `tables` key under `cluster.active_active` fails validation. For two writers on one test host, see [LAN client access](#two-node-test-pairs). Use the secure profile for separate hosts.

## Election timing

A majority cluster detects a failed leader by missing heartbeats. The defaults suit nodes in one location. Set the following keys under `cluster.election`, with the same values on all nodes. Other profiles reject them.

| Key | Default | Meaning |
| --- | ---: | --- |
| `heartbeat_ms` | 160 | Interval of the leader's heartbeats, 50 through 2,000. It also limits the time for a single replication request. |
| `timeout_min_ms` | 650 | Shortest wait without a leader before a node starts an election. At least three heartbeats, up to 30,000. |
| `timeout_max_ms` | 1,200 | Longest random wait. At least two heartbeats above `timeout_min_ms`, up to 60,000. |

**Between sites**, measure the round trip under load. Set `heartbeat_ms` above the slowest regular round trip plus the time a follower needs to sync its log. Keep `timeout_min_ms` at four heartbeats or more. For a 150 ms link, for example, use 400, 2,000 and 4,000.

```yaml
cluster:
  election:
    heartbeat_ms: 400
    timeout_min_ms: 2000
    timeout_max_ms: 4000
```

Longer timeouts prevent needless elections but delay recovery. Writes wait or fail for up to `timeout_max_ms` plus the election after the leader is lost. If the log shows repeated elections while all nodes are running, raise the values. To change them, stop all nodes, edit every file and start the nodes again. A node with short timeouts would otherwise challenge a leader with a long heartbeat.

## New standalone node

```sh
monsterdb init --dir lab-one --database lab --base-port 8086
monsterdb validate --config lab-one/node.yaml
monsterdb serve --config lab-one/node.yaml --bootstrap
```

Open [the console](http://127.0.0.1:8089/ui/). On later starts omit `--bootstrap`. Use `monsterdb config defaults` to print a complete loopback example with a **new cluster ID each time**. Never overwrite an existing node file with defaults.

| Location | Settings |
| --- | --- |
| Root | `profile` selects the deployment mode. `database` names the initial database. |
| `cluster` | `cluster_id`, one-based `node_id`, ordered Raft `voters`, optional `peers` keyed by integer IDs and optional [`election` timing](#election-timing). |
| `network` | `http`, `postgres`, `raft`, `admin` as IP and port. Optional `bind_address` overrides client listeners. Use a concrete `advertise_address` for wildcard listeners. |
| `storage` | `data_dir`, optional `export_dir` for [time-range exports](management.md#export-a-time-range), optional `external_dir` for [read-only Parquet tables](external-parquet.md) and optional [checkpoint, retention, snapshot, scrub and startup verification settings](operations.md#startup-verification). |
| `security` | Optional `accounts`, `tls`, `anonymous_read_access`, `anonymous_write_access`, [`password_access`](#password-logins-without-tls), [`min_password_length`](#passwords-of-your-own) and `test_controls`. Fault injection defaults to off. Enabling `test_controls` requires an instrumented test build. |
| `query_log` | Optional `entries`, the size of the [query log](#query-log). |
| `graphql` | [Browser origins](management.md#graphql-cors) in `allowed_origins`. Defaults to same origin. Quote the wildcard as `"*"`. |
| `mcp` | Optional [MCP server](mcp.md) for AI clients. Disabled when omitted. Uses a separate listener and explicit grants. |

Use separate data directories for each process. Relative paths, including `export_dir` and TLS files, resolve beside the YAML file. For Windows paths prefer single quotes, for example `'D:\MonsterDB\single\data'`. Use unquoted integers for limits and quote strings that look like numbers or booleans. Restart to apply file changes.

## Examples

- [Standalone](../examples/standalone.yaml) uses loopback. [LAN test](../examples/standalone-lan.yaml) allows passwordless reads on a trusted subnet. Set the client networks and restrict the wildcard origin.
- [Standalone with MCP](../examples/mcp.yaml) grants local AI clients read-only access to `lab`. See [LAN HTTP](../examples/mcp-lan.yaml), [tokens](mcp.md#dedicated-tokens), [OAuth](mcp.md#oauth) and [scoped writes](mcp.md#safely-change-data-or-schema) for shared deployments and writes.
- [Standalone with passwords](../examples/standalone-password.yaml) enables all LAN access from a trusted subnet without TLS: account logins, passwordless reads and passwordless Line Protocol writes.
- [Local cluster](../examples/cluster.yaml) shows node 1. The [launcher](../tests/cluster/README.md) creates all three files. The `lan-read-test` profile adds the configured anonymous reader to a test cluster.
- [Secure cluster](../examples/production.yaml) requires real token digests, certificates and peer fingerprints. For `secure-standalone` use a single voter and node ID 1. See [operations](operations.md) for credential provisioning.

## Passwordless LAN reads

List trusted client networks in `allowed_cidrs`. The client IP must match at least one entry. Use this only on a trusted test network.

```yaml
security:
  anonymous_read_access:
    allowed_cidrs:
      - 192.168.1.0/25
      - 10.20.0.5/32
    database: scada
```

The list is required and cannot be empty. Clients can connect to any private IPv4 address on which the service listens. HTTP clients must use the destination IP as the host. Each range must lie entirely within private IPv4 space. Specify the network address with host bits cleared, or use /32 for a single client.

### Two-node test pairs

Use `local-pair` for active/passive or `local-active-active` for two independent writers. The read and write grants are independent and local to each node. Configure both nodes to give clients the same access at either address. A listener on `127.0.0.1` remains local.

To allow HTTP queries or ingestion from listed clients, change the host of each `network.http` address to `0.0.0.0`, preserve its port and add `network.advertise_address: 127.0.0.1`. PostgreSQL can similarly accept read-only connections with a read grant. Keep Raft and the dashboard on loopback. Leave `bind_address` unset. See the [pair example](../examples/pair.yaml) or the commented LAN settings for [writer 1](../examples/active-active-1.yaml) and [writer 2](../examples/active-active-2.yaml).

Active/active LAN writes follow the same [measurement rules](active-active.md#write-and-query-contract) as local writes. Create the table on the catalog owner first. Supply explicit timestamps for shared measurements. The original 0.4.0 release predates LAN grants for active/active. Validate each file with the binary you plan to run.

## Passwordless LAN writes

`anonymous_write_access` lets listed clients send Line Protocol to `POST /write` on the `network.http` listener without credentials. It is off by default and supported on `standalone`, `local-pair` and `local-active-active`. The passive rejects writes with HTTP 409. **Anyone in the listed networks can submit points to the granted database, and traffic is unencrypted.** List single hosts with /32 where possible.

```yaml
network:
  http: 0.0.0.0:8086
  advertise_address: 127.0.0.1
security:
  anonymous_write_access:
    allowed_cidrs:
      - 192.168.1.20/32
    database: scada
```

The CIDR rules match those for reads, and the two settings are independent. A write grant gives no access to queries, the console, GraphQL or PostgreSQL. Such clients can also call `/ping`. Clients that create the database before writing, such as Telegraf, must skip that step unless they also have read access (`skip_database_creation = true`).

## Password logins without TLS

`password_access` lets listed clients log in to a `standalone` node with the configured `accounts`. It is off by default and needs no certificates. **Passwords and data travel unencrypted**, so use it only on a trusted network. The server logs a warning at startup. Use [`secure-standalone`](operations.md#secure-deployment) for encrypted connections.

```yaml
profile: standalone
network:
  http: 0.0.0.0:8086
  postgres: 0.0.0.0:8087
  raft: 127.0.0.1:8088
  admin: 0.0.0.0:8089
  advertise_address: 127.0.0.1
security:
  password_access:
    allowed_cidrs:
      - 192.168.1.0/24
  accounts:
    - id: operator
      role: admin
      token_hash: <operator-hex>
```

Run `monsterdb token` for each account. Use the printed token as the password and store only its hash. You can also [choose a password](#passwords-of-your-own). Then connect with the account ID as the username, for example `psql -h 192.168.1.7 -p 8087 -U operator -d lab`. See the [roles](operations.md#roles-and-login) and the [complete example](../examples/standalone-password.yaml).

- HTTP, GraphQL and the console accept the accounts as described under [roles and login](operations.md#roles-and-login). A WebSocket client must send the `Authorization` header with the upgrade request.
- Both anonymous grants can stay enabled. Requests without credentials keep that access. In PostgreSQL, account names ask for a password and the database name as the username stays a passwordless reader. Rejected credentials never fall back to anonymous access. The console shows **Sign in** to anonymous readers.
- Connections from the server itself keep passwordless administrator access. This includes SSH tunnels. In PostgreSQL this applies to the database name as the username.
- Backups, bulk imports, `/cluster/status` and membership changes remain available on loopback only, whatever the account.
- The CIDR rules match those for passwordless reads. Clients that send credentials can use a host name instead of the IP address.

## Passwords of your own

`monsterdb password` asks for a password twice and prints a salted Argon2id hash. In scripts, send the password as one line on standard input. Use the hash as `token_hash` in any profile with accounts, on every node of the deployment.

Passwords need at least 32 bytes unless you lower the limit:

```yaml
security:
  min_password_length: 12
  accounts:
    - id: operator
      role: admin
      token_hash: $argon2id$v=19$m=19456,t=2,p=1$<salt>$<hash>
```

**Short passwords are easy to guess**, so prefer a long passphrase or a generated token. The setting applies to Argon2id hashes only. A SHA-256 digest always needs a secret of at least 32 bytes, because a short password could be recovered from it quickly.

- Log in with the account ID and the password, over PostgreSQL or HTTP Basic. `Authorization: Bearer` accepts generated tokens only. In the console, fill in **Account**.
- After five failed logins in a row, an account pauses new attempts for one second. Each further failure doubles the pause, up to 30 seconds. Clients whose password the server has already verified since its start are not affected.
- If a known account sends a password that is too short, the server log says so. The client only sees `invalid credentials`.

## MCP listener

Use the [setup guide](mcp.md#first-connection) to add a top-level `mcp` block. Validate the YAML with `monsterdb validate --config node.yaml` before restarting. Grant only the databases and actions intended for this client.

| Key under `mcp` | Meaning |
| --- | --- |
| `enabled`, `listen` | Explicit opt-in and a dedicated IP and port. Choose a different port on each local node. |
| `allowed_hosts` | Optional [server names and IP addresses](mcp.md#server-hostnames-and-addresses). Omit it or use `[]` for automatic detection, including on wildcard listeners. An explicit list replaces discovery. Use exact names or IPs without ports. |
| `allowed_origins` | Optional exact HTTPS browser origins for authenticated TLS deployments. Empty by default. |
| `tls` | `cert_file` and `key_file` for MCP. Required for OAuth and by default for remote access. |
| `auth` | Select `mode: none` for local loopback with `databases`, `mode: token` with `tokens`, or `mode: oauth` with `issuer`, `resource`, `grants` and optional issuer `ca_file`. |
| `allow_insecure_http` | Defaults to false. Explicit [plaintext token access](mcp.md#token-access-over-lan-http) requires a private IPv4 bind or 0.0.0.0, token authentication and a nonempty client allowlist. Incompatible with TLS and browser origins. |
| `allowed_cidrs` | Only for insecure LAN HTTP. Use private IPv4 networks with zero host bits, for example `192.168.1.0/24` or a single client `192.168.1.10/32`. Loopback is excluded. |
| `auto_approve` | Defaults to false. Write scopes require true. Each authorized client can apply its prepared changes immediately, including over TLS with token or OAuth authentication. Remove write scopes to return to read-only mode. |

MCP has independent credentials, grants and network policy. The [scope table](mcp.md#permissions-and-tools) covers `scopes` and `database_targets`. The query log includes MCP statement text and parameter counts. Use bound parameters to keep sensitive values out of the text.

## Query log

Each node keeps recent SQL, InfluxQL and PromQL statements and MCP tool calls in the same in-memory [query log](operations.md#query-log).

```yaml
query_log:
  entries: 5000
```

| Key under `query_log` | Default | Meaning |
| --- | ---: | --- |
| `entries` | 1,000 | Number of entries to keep, 0 through 10,000. Each tool call and each statement it runs count separately. 0 turns the log off. The largest log needs about 50 MB if all statements are long. |

## External file access

Set `storage.external_dir` to a dedicated directory, absolute or relative to the YAML file. Omit it to disable access. The directory must be separate from `storage.data_dir` and `storage.export_dir` and cannot contain either one or be inside them. Restart the node after changing the setting. The server checks links and file availability when accessing a file so startup can proceed with the mount offline. See [local copies and shared mounts](external-parquet.md#local-copies-and-shared-mounts).

## Editor validation

The examples point YAML Language Server to the [generated schema](../schemas/monsterdb-config.schema.json). Adjust the relative path after copying an example. The [Rust file types](../src/config/file.rs) define the schema. Regenerate it from the repository root with a UTF-8 shell after changing settings.

```sh
cargo run --locked --bin monsterdb -- config schema > schemas/monsterdb-config.schema.json
```

For Windows PowerShell 5, use the following command after building the release. It writes UTF-8 without a BOM.

```powershell
$schema = & .\target\release\monsterdb.exe config schema
if ($LASTEXITCODE -eq 0) {
  [IO.File]::WriteAllText((Join-Path $PWD "schemas/monsterdb-config.schema.json"), ($schema -join "`n") + "`n")
}
```

Run `npm test` in `api` for example checks and `npm run test:release` with `MONSTERDB_BIN` set to the rebuilt release executable for schema drift and CLI checks. Always run `validate` before deployment. It also checks relationships between settings, listener policy and TLS material.

## Upgrading an existing node

1. Save the original configuration and back up the data. Use the table above to regroup the original values in a new YAML file beside the old file. Keep the existing identity, profile, database, voter order, listener addresses, storage directory and credentials. Renaming a JSON file fails.
2. Update service arguments and scripts to use the new path. For a launcher lab, rewrite the plan as a block-style `cluster.yaml` with the original `cluster_id` and `base_port`, and regroup each node file. Preserve first-start markers and data directories.
3. Validate every YAML file with the new executable. Follow the [coordinated upgrade procedure](operations.md). Start existing nodes without `--bootstrap`. Verify membership, data and client access before resuming writes.
