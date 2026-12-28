// Real MCP client and operator calls for the process tests. Never print bearer credentials.
import assert from "node:assert/strict"
import { createHash, randomBytes, randomUUID } from "node:crypto"
import { readFile } from "node:fs/promises"
import { join } from "node:path"
import { setTimeout as delay } from "node:timers/promises"
import { Client } from "@modelcontextprotocol/sdk/client/index.js"
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js"
import { ports, until } from "./lab.mjs"

export const secret = () => randomBytes(32).toString("base64url")
export const digest = (value) => createHash("sha256").update(value).digest("hex")
export const reader = ["catalog.read", "data.read"]
export const writer = [...reader, "data.write", "catalog.write", "catalog.drop"]
export const full = [...writer, "monitor", "database.create", "database.drop"]
export function grant(id, value, scopes = reader, databases = ["lab"], extra = {}) {
  return { id, token_hash: digest(value), scopes, databases, ...extra }
}
export async function listener(node, tokens, reviewer, options = {}) {
  const [port] = await ports(1)
  node.config.mcp = {
    enabled: true,
    listen: "127.0.0.1:" + port,
    auth: tokens ? { mode: "token", tokens } : { mode: "none", databases: ["lab"] },
    ...(reviewer ? { approval_token_hash: digest(reviewer) } : {}),
    ...options,
  }
  return (node.config.mcp.tls ? "https://" : "http://") + node.config.mcp.listen + "/mcp"
}
export async function startChecked(node, bootstrap = true, opts = {}) {
  await node.start(bootstrap, opts)
  await Promise.race([
    until(async () => (await node.status()).ready, 90000, "node ready", 150),
    node.done.then(async (result) => {
      const log = await readFile(join(node.dir, "server.log"), "utf8")
      throw Error("process exited " + JSON.stringify(result) + " " + log.slice(-1200))
    }),
  ])
}
export async function connect(endpoint, token, options = {}) {
  const c = new Client({ name: "monsterdb-integration", version: "1.0" })
  const transport = new StreamableHTTPClientTransport(new URL(endpoint), {
    requestInit: token ? { headers: { Authorization: "Bearer " + token } } : {},
    ...options,
  })
  try {
    await c.connect(transport)
    // Load the advertised output schemas into the SDK for result validation.
    await c.listTools()
    return c
  } catch (e) {
    await c.close()
    throw e
  }
}
export async function call(c, name, args = {}, expectError = false) {
  const result = await c.callTool({ name, arguments: args }, undefined, { timeout: 65000 })
  const data = result.structuredContent
  assert.ok(data, name + " requires structured content")
  assert.equal(!!result.isError, expectError, name + " " + JSON.stringify(data).slice(0, 600))
  assert.ok(Buffer.byteLength(JSON.stringify(result)) <= 256 * 1024, name + " page too large")
  return data
}
export function timed(data) {
  assert.ok(typeof data.executionMs === "number" && data.executionMs >= 0, JSON.stringify(data).slice(0, 500))
}
export async function query(c, args, tool = "run_query") {
  let res = await call(c, tool, args)
  const next = {
    database: args.database,
    handle: res.handle,
    ...(args.pageSize ? { pageSize: args.pageSize } : {}),
  }
  const end = Date.now() + 65000
  while (res.state === "RUNNING") {
    assert.ok(Date.now() < end, "job stuck")
    assert.equal(res.executionMs, null)
    assert.ok(res.elapsedMs >= 0)
    await delay(res.pollAfterMs ?? 50)
    res = await call(c, "get_query_page", next)
  }
  assert.equal(res.state, "SUCCEEDED")
  timed(res)
  const result = { ...res, rows: [...res.rows], pages: 1, bytes: Buffer.byteLength(JSON.stringify(res)) }
  while (res.pageInfo.hasNextPage) {
    const cursor = res.pageInfo.endCursor
    assert.ok(cursor && result.pages <= 10000)
    res = await call(c, "get_query_page", { ...next, cursor })
    assert.equal(res.readIndex, result.readIndex)
    assert.equal(res.executionMs, result.executionMs)
    result.rows.push(...res.rows)
    result.pages++
    result.bytes += Buffer.byteLength(JSON.stringify(res))
  }
  return result
}
export async function discover(c, database, kind, pageSize = 50) {
  let cursor, revision
  const items = []
  do {
    const res = await call(c, "list_objects", { database, kind, pageSize, ...(cursor ? { cursor } : {}) })
    revision ??= res.catalogRevision
    assert.equal(res.catalogRevision, revision)
    items.push(...res.items)
    cursor = res.pageInfo.hasNextPage && res.pageInfo.endCursor
  } while (cursor)
  assert.equal(new Set(items.map((i) => i.id)).size, items.length)
  return items
}
export async function review(endpoint, reviewer, plan, approve = true) {
  const url = endpoint + "/approvals/" + encodeURIComponent(plan.planId)
  const headers = { Authorization: "Bearer " + reviewer, "Content-Type": "application/json" }
  const r = await fetch(url, { headers })
  assert.equal(r.status, 200)
  const preview = await r.json()
  assert.equal(preview.digest, plan.digest)
  assert.equal(preview.requestId, plan.requestId)
  assert.equal(preview.database, plan.database)
  if (plan.statement) assert.equal(preview.statement, plan.statement)
  const result = await fetch(url, {
    headers,
    method: "POST",
    body: JSON.stringify({ approve, digest: preview.digest }),
  })
  assert.equal(result.status, 200)
  assert.equal((await result.json()).approved, approve)
  return preview
}
export const execution = ({ database, planId, requestId }) => ({ database, planId, requestId })
export async function change(c, endpoint, reviewer, database, statement, parameters = [], more = {}) {
  const plan = await call(c, "prepare_change", {
    database,
    statement,
    parameters,
    requestId: randomUUID(),
    ...more,
  })
  if (plan.approvalRequired) await review(endpoint, reviewer, plan)
  const receipt = await call(c, "execute_change", execution(plan))
  assert.equal(receipt.state, "APPLIED", JSON.stringify(receipt).slice(0, 500))
  timed(receipt)
  return receipt
}
