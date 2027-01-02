# Approve MCP clients in the console

**Goal** — An AI client signs in with OAuth and asks for access. An administrator sees the request in the console, chooses databases and permissions, and approves or blocks it. The decision takes effect without editing YAML or restarting a node.

**Status** — Proposal. Nothing is implemented. The findings come from reading the code at commit `cd14b2e` and the [MCP authorization specification](https://modelcontextprotocol.io/specification/2026-07-28/basic/authorization) of 2026-07-28.

This extends the [OAuth mode](../docs/mcp.md#oauth) of the [MCP server](mcp-server.md). Token mode and anonymous mode stay as they are.

## Decisions for review

| Decision | Recommendation | Consequence |
| --- | --- | --- |
| Who signs users in | The external issuer, as today. MonsterDB only decides what a signed-in client may do. | Small change, no passwords or token signing in MonsterDB. An issuer is still required. See [built-in sign-in](#built-in-sign-in-later). |
| How to enable it | `mcp.auth.approvals: true` in OAuth mode. Default false. | Existing nodes behave as before. With approvals, `grants` may be empty. |
| What is approved | One user with one client | The same user needs a second approval for another client. |
| YAML grants | Keep working without approval | A token with a configured scope never appears as a request. A block in the console wins over a YAML grant. |
| Who may decide | Accounts with `CONFIG_WRITE`, which are unrestricted administrators | Same rule as the Settings page. |
| How long an approval lasts | 90 days by default. The administrator can choose 1, 30 or 90 days, or no end. | Forgotten clients lose access on their own. |

## What happens today

- [auth.rs](../src/mcp/auth.rs) verifies the token and maps its scopes to the grants in the YAML. The grants are read once at startup.
- A valid token without a configured scope gets HTTP 403. Nothing records the attempt, so an administrator has nothing to approve.
- `Claims` contains the subject and scopes, but not the client. Two clients of one user have the same identity.
- The console has no MCP page. The [query log](../docs/operations.md#query-log) shows tool calls after access was granted.

## How it works

1. The client signs in at the issuer and calls `/mcp` with its token. MonsterDB checks the signature, issuer, audience, type and lifetime as today.
2. If no YAML grant and no stored decision matches, the node records a request and accepts the connection **without any access**. The client sees only `get_status`, which returns `access: PENDING`, a code such as `3f9a1c20` and the advice to ask an administrator. It returns no version, node, database or replication details.
3. The administrator opens **MCP access**, compares the code with the one the user reports and selects **Review**.
4. The next call of the client uses the approved permissions. Clients that keep their tool list must reconnect. The `get_status` answer says so.

The specification does not describe waiting for an administrator. A limited session is better than a 403 here, because many clients answer a 403 with another sign-in, which cannot help.

| State | Answer to the client |
| --- | --- |
| Waiting | Connects, sees only `get_status` |
| Approved | Tools for the granted databases and permissions |
| Approved, but the call needs more | 403 with a scope if a YAML grant would allow it, otherwise a normal tool error |
| Expired or revoked | Becomes a new request |
| Blocked | 403 without a scope. No new request. |

## The page

Add a route `access` named **MCP access** to [console.js](../ui/console.js) and put the page in a new `ui/access.js`. Show it only in OAuth mode with approvals, or while stored decisions exist. The navigation entry shows the number of waiting requests.

```text
MCP access                                       Issuer login.example.com

Waiting for approval
  Code      Client                 User    First seen   Node
  3f9a1c20  claude-code            maria   2 min ago    1      [Review]

Approved clients
  Client       User    Access          Databases   Last used   Expires
  grafana-ai   jonas   Read            scada       5 min ago   in 61 days   [Change] [Revoke]

Blocked clients
  Client       User    Blocked by      Since
  test-agent   maria   admin           3 days ago                           [Unblock]
```

**Review** opens a dialog with the code, client ID, reported client name, user, subject, address and time. The administrator sets:

- **Databases** — One or more existing databases. Nothing is selected at first.
- **Access** — *Read*, *Read and write data*, or *Read, write and change schema*. *Read* is selected.
- **More** — Separate checkboxes for dropping objects and for replication status.
- **Expires** and an optional note.

The dialog has **Approve**, **Block** and **Cancel**. For write access it warns that the client applies changes immediately, without asking again. If `mcp.auto_approve` is false, the write options are disabled and explain why. Creating and dropping whole databases stays in the YAML, because those grants need explicit target names.

The client name and user name come from the client and the issuer. Show them as plain text, shortened and without control characters. Label the client name as reported by the client. Decisions use only the issuer, subject and client ID.

## Implementation

### 1. Identity and stored decisions

- Add `approvals` to `McpAuth::Oauth` in [config.rs](../src/mcp/config.rs). Allow empty `grants` only together with it, and omit an empty `scopes_supported` from the metadata.
- Read the client from `client_id`, or from `azp` if that is missing. With approvals enabled, refuse tokens that have neither or two different values.
- With approvals enabled, build the identity from issuer, subject and client ID. Otherwise one client could read the jobs of another client of the same user. Jobs and receipts from before the switch are then no longer reachable. Without approvals the identity does not change.
- Use the last eight characters of this identity as the code. The query log already shows the same characters, so a call can be matched to an entry on the page.
- Add a `Change` variant to [engine.rs](../src/engine.rs) that approves, changes, revokes or blocks one identity with an expected revision, like `Configure`. Store the decisions in `State`, at most 1,000. Repeat the grant rules of `check_grant` when a decision is applied.
- Append the decisions as the last optional field of `Image`. Without decisions the stored bytes stay the same. After the first decision an older version cannot open the data directory.
- Accept the change in [active.rs](../src/active.rs) on the catalog owner and include stored decisions in `active_digest`.
- Remove decisions from [backups](../src/backup.rs), like request receipts. Restoring an old backup must not bring back revoked access.

### 2. Checks on each request

- Give the guard in [http.rs](../src/mcp/http.rs) access to the current `State` when the listener starts serving. It is created before the database is loaded.
- Look up the decision on every request in the local state. Check the expiry against the local clock. Apply blocks in OAuth mode even if approvals are switched off.
- Ignore stored write permissions on a node whose YAML does not set `auto_approve`.
- Add a pending state to `Principal`. In this state [tools.rs](../src/mcp/tools.rs) offers only `get_status`, and the help tool and help resources are refused.

### 3. Waiting requests

Keep them in memory on the node that received them, not in the replicated log. A client could otherwise cause disk writes on all nodes without having any access.

- At most 100 per node and five per user. Further requests get the 403 of today. Never remove an older request to make room.
- A repeated call updates the time and not the list. A request disappears 24 hours after the last call, on a decision, or on restart. The client's next call creates it again.
- Keep the time of the last use of approved clients in memory as well.

### 4. Management API

Add these operations to [schema.graphql](../api/schema.graphql) and a new `src/management/access.rs`. All require an unrestricted administrator.

| Operation | Purpose |
| --- | --- |
| `mcpAccess` | Mode, issuer, permissions that can be granted, waiting requests, decisions and nodes that did not answer |
| `approveMcpClient` | Approve a waiting request or change an approval |
| `revokeMcpClient` | Remove a decision. Also used to unblock. |
| `blockMcpClient` | Refuse a client until it is unblocked |

- Collect waiting requests from all nodes, as `activeQueries` does. Show a notice for a node that does not answer.
- On approval read the request again from its node. Do not take names or the subject from the browser.
- Use `requestId`, receipts and the commit path of `applySettings`. Write each decision to the server log with the administrator, action and code.
- Add an example for each operation in `api/examples`. The schema test requires it.
- Return the number of waiting requests with the node status that the console already polls. It is null for other accounts.

### 5. Guides

Update [mcp.md](../docs/mcp.md), [configuration.md](../docs/configuration.md), [management.md](../docs/management.md) and [operations.md](../docs/operations.md). Regenerate the configuration schema. The test in [config.test.cjs](../api/config.test.cjs) expects exactly three YAML modes in the MCP guide, so adjust it if the guide gets a second OAuth example.

## Deployment modes

| Mode | Behavior |
| --- | --- |
| Standalone | Decisions apply immediately. |
| Cluster | A decision needs a majority. A node that is cut off keeps its last known decisions. |
| Active/passive | Decide on the active node. Requests that reached the passive node are listed there too. |
| Active-active | Decide on the catalog owner. The other writer follows once it is connected. |

A revoked client can therefore keep access on a disconnected node until that node catches up. For an urgent case also disable the user or client at the issuer and keep token lifetimes short.

## Limits

- **Local profile.** Every process on that machine is already an administrator and can approve itself. Approvals protect only nodes with accounts.
- **Issuer requirements.** Tokens need `typ: at+jwt` and the MCP address as audience. This is unchanged. Microsoft Entra ID [uses a client ID as audience](https://learn.microsoft.com/en-us/entra/identity-platform/claims-validation) in its v2.0 tokens and therefore does not fit as is.
- **New client IDs.** A client that registers itself again at the issuer gets a new ID and needs a new approval.
- **Running queries.** After a revocation a running query can finish, but the client cannot fetch its result. Prepared changes can no longer be executed.

## Built-in sign-in, later

Without an external issuer MonsterDB would have to be the authorization server itself. That is the convenient variant for a small site, but a separate project:

- Sign-in and consent pages, authorization codes with PKCE, and exact checks of redirect addresses
- Signing keys with rotation on all nodes, short access tokens and rotating refresh tokens
- Client ID metadata documents, which make the server fetch addresses chosen by a client and need protection against access to internal addresses
- HTTPS for all endpoints. Self-signed certificates are a hurdle for many clients.

The page, the stored decisions and the checks of this plan can be reused. Build them first and decide about this part afterwards.

## Tests

| Area | Checks |
| --- | --- |
| Rust | Decisions, expiry, conflicts, limits, blocked over YAML grant, missing or different client IDs, unchanged image without decisions, backup without decisions |
| [mcp-oauth.mjs](../api/mcp-oauth.mjs) | Request, pending session, approval without restart, more than the grant allows, revocation, block, two clients of one user, behavior without `approvals` |
| [ui.mjs](../api/ui.mjs) | Badge, review, approve, change, revoke, block, markup in names, readers without the page |
| [mcp-replication.mjs](../api/mcp-replication.mjs) | Request on one node and decision on another, passive node, catalog owner, disconnected writer. Run locally, not in the GitHub workflows. |

## Done when

- [ ] A client without a configured scope appears on the page and works after approval, without a restart.
- [ ] A waiting client can read nothing but its own status and code.
- [ ] Revoked, expired and blocked clients lose access with their next call on every connected node.
- [ ] No other account can see or decide requests through the console, GraphQL or MCP.
- [ ] Nodes without `approvals: true` pass the existing MCP and OAuth tests unchanged.
