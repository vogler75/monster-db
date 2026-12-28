// Every node has its own MCP address. Clients must choose their writer.
import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { Lab, until } from "./lab.mjs"
import {
  call,
  change,
  connect,
  execution,
  grant,
  listener,
  query,
  review,
  secret,
  timed,
  writer,
} from "./mcp-client.mjs"

const db = { database: "lab" }
const sql = (statement) => ({ ...db, statement })
const write = (statement) => ({ ...sql(statement), requestId: randomUUID() })
const create = "CREATE TABLE units (id INTEGER PRIMARY KEY, label TEXT)"
const series =
  "CREATE TIMESERIES TABLE meters (time TIMESTAMPTZ NOT NULL,unit TEXT,value DOUBLE PRECISION) TIME time TAGS (unit)"
const insert = (i) => "INSERT INTO units VALUES (" + i + ",'unit-" + i + "')"
const sample = (i) =>
  "INSERT INTO meters (time,unit,value) VALUES (TIMESTAMPTZ '2026-01-01 00:00:00+00','M" +
  i +
  "'," +
  i +
  ".5)"
const ids = "SELECT id FROM units ORDER BY id"
const watts = "SELECT value FROM meters ORDER BY unit"
const state = async (n) => (await call(n.mcp, "get_replication")).replication
const status = (n) => call(n.mcp, "get_status")
const rows = async (n, s) => (await query(n.mcp, sql(s))).rows.flat()
const preview = (n, s, fail = false) => call(n.mcp, "prepare_change", write(s), fail)
const execute = (n, p, fail = false) => call(n.mcp, "execute_change", execution(p), fail)
const operation = (n, p) => call(n.mcp, "get_operation", { ...db, requestId: p.requestId })
async function run(size, settings, test, controls = false) {
  const lab = await Lab.create({ size, controls, settings: { ...settings, checkpoint_seconds: 600 } })
  const reviewer = secret(),
    token = secret()
  try {
    for (const n of lab.nodes) {
      n.url = await listener(
        n,
        [grant("builder", token, [...writer, "monitor"], ["lab"], { preauthorize: ["insert"] })],
        reviewer
      )
      n.apply = (s) => change(n.mcp, n.admin + "/mcp", reviewer, "lab", s)
      n.approve = (p) => review(n.admin + "/mcp", reviewer, p)
      n.client = async () => {
        await n.mcp?.close()
        n.mcp = await connect(n.url, token)
      }
    }
    await test(lab, ...lab.nodes, token)
  } finally {
    await Promise.allSettled(lab.nodes.map((n) => n.mcp?.close()))
    await lab.close()
  }
}
async function majority(lab) {
  const leader = await lab.start()
  const [a, b] = lab.nodes.filter((n) => n !== leader)
  await Promise.all(lab.nodes.map((n) => n.client()))
  for (const n of lab.nodes) {
    const summary = await call(n.mcp, "get_replication")
    assert.equal(summary.mode, "MAJORITY")
    assert.equal(summary.replication.leaderId, String(leader.id))
    assert.equal(summary.replication.quorum, "AVAILABLE")
  }
  await leader.apply(create)
  await leader.apply(insert(1))
  assert.deepEqual(await rows(a, ids), [1])
  const plan = await preview(leader, insert(2))
  assert.equal((await status(a)).nodeWritable, false)
  await preview(a, insert(2), true)
  await execute(a, plan, true)
  const first = await query(leader.mcp, sql(ids))
  await call(b.mcp, "get_query_page", { ...db, handle: first.handle }, true)
  await Promise.all([a.kill(), b.kill()])
  await until(async () => (await state(leader)).quorum === "UNAVAILABLE", 20000, "lost majority", 250)
  assert.equal((await status(leader)).nodeWritable, false)
  await execute(leader, plan, true)
  await a.start()
  await lab.ready()
  await a.client()
  assert.deepEqual(await rows(a, ids), [1])
  await b.start()
  const writer = await lab.ready()
  await b.client()
  const prepared = await preview(writer, insert(3))
  const applied = await execute(writer, prepared)
  assert.equal(applied.state, "APPLIED")
  assert.equal(applied.delivery, "MAJORITY_COMMIT")
  await writer.kill()
  const elected = await lab.ready()
  assert.deepEqual(await rows(elected, ids), [1, 3])
  assert.equal((await operation(elected, prepared)).state, "UNKNOWN")
  await execute(elected, prepared, true)
  await writer.start()
  await lab.ready()
  await writer.client()
  assert.equal((await operation(writer, prepared)).state, "APPLIED")
  console.log("MCP majority, wrong-node handles, leader loss and restart passed")
}

const pairSync = (a, b) =>
  until(
    async () => {
      const [x, y] = await Promise.all([state(a), state(b)])
      return (
        x.state === "IN_SYNC" &&
        y.state === "IN_SYNC" &&
        x.role === "ACTIVE" &&
        y.role === "PASSIVE" &&
        x.localAppliedIndex === y.localAppliedIndex &&
        x.writable &&
        !y.writable
      )
    },
    30000,
    "pair synchronized",
    150
  )
async function pair(lab, a, b) {
  await a.start(true)
  await until(async () => (await a.status()).applied_index > 0)
  await b.start()
  await until(async () => await b.status())
  await a.client()
  await b.client()
  await pairSync(a, b)
  assert.equal((await status(a)).mode, "ACTIVE_PASSIVE")
  assert.equal((await status(b)).nodeWritable, false)
  await a.apply(create)
  await a.apply(series)
  await a.apply(insert(1))
  await pairSync(a, b)
  const passive = await query(b.mcp, sql(ids))
  assert.deepEqual(passive.rows, [[1]])
  assert.match(passive.warnings.join(" "), /passive/i)
  await preview(b, insert(2), true)
  await preview(b, "DROP TABLE units", true)
  await b.kill()
  await until(async () => (await state(a)).state !== "IN_SYNC", 10000, "peer outage")
  await a.apply(insert(2))
  await a.apply(sample(2))
  await b.start()
  await pairSync(a, b)
  assert.deepEqual(await rows(b, ids), [1, 2])
  assert.deepEqual(await rows(b, watts), [2.5])
  console.log("MCP active/passive read routing, passive denials and catch-up passed")
}

async function strict(lab, a, b, token) {
  await a.start(true)
  await until(async () => (await a.status()).applied_index > 0)
  await b.start()
  await until(async () => await b.status())
  await a.client()
  await b.client()
  await pairSync(a, b)
  await a.apply(create)
  await pairSync(a, b)
  const p = await preview(a, insert(1))
  await b.control("pause-flush")
  const pending = await execute(a, p)
  timed(pending)
  assert.equal(pending.state, "PENDING")
  assert.equal(pending.delivery, "SECOND_COPY_PENDING")
  assert.ok(pending.commitIndex)
  const check = await operation(a, p)
  assert.equal(check.state, "PENDING")
  assert.equal(check.delivery, "SECOND_COPY_PENDING")
  assert.equal(check.commitIndex, pending.commitIndex)
  assert.equal(check.attemptMs, pending.attemptMs)
  assert.deepEqual(await rows(a, ids), [1])
  await b.control("resume-flush")
  await pairSync(a, b)
  const confirmed = await until(
    async () => {
      const r = await operation(a, p)
      return r.state === "APPLIED" && r
    },
    15000,
    "second copy"
  )
  assert.ok(confirmed.commitIndex)
  assert.equal(confirmed.delivery, "TWO_COPIES")
  assert.deepEqual(await rows(b, ids), [1])
  const replay = await execute(a, p)
  assert.equal(replay.state, "APPLIED")
  assert.equal(replay.replayed, true)
  assert.equal(replay.delivery, "TWO_COPIES")
  assert.equal(replay.commitIndex, confirmed.commitIndex)
  // Drop the HTTP connection after the first commit and before the remote
  // durable acknowledgement. Recover through lookup without submitting again.
  const lost = await preview(a, insert(2))
  await b.control("pause-flush")
  const controller = new AbortController()
  const interrupted = fetch(a.url, {
    method: "POST",
    signal: controller.signal,
    headers: {
      Authorization: "Bearer " + token,
      "Content-Type": "application/json",
      Accept: "application/json, text/event-stream",
      "Mcp-Protocol-Version": "2025-11-25",
    },
    body: JSON.stringify({
      jsonrpc: "2.0",
      method: "tools/call",
      id: 12,
      params: { name: "execute_change", arguments: execution(lost) },
    }),
  }).then(
    (r) => r.status,
    (e) => e.name
  )
  await until(async () => (await rows(a, ids)).includes(2), 3000, "local write during HTTP request", 20)
  controller.abort()
  assert.equal(await interrupted, "AbortError")
  await b.control("resume-flush")
  await pairSync(a, b)
  const found = await until(
    async () => {
      const r = await operation(a, lost)
      return r.state === "APPLIED" && r.delivery === "TWO_COPIES" && r
    },
    15000,
    "lost reply"
  )
  assert.ok(found.commitIndex && found.lookupMs >= 0)
  assert.deepEqual(await rows(b, ids), [1, 2])
  const expired = await preview(a, insert(3))
  await a.control("expire-mcp-plans")
  assert.equal((await execute(a, expired, true)).error.code, "PLAN_EXPIRED")
  assert.equal((await operation(a, expired)).state, "UNKNOWN")
  assert.deepEqual(await rows(a, ids), [1, 2])
  const prior = await query(a.mcp, sql(ids))
  await a.control("expire-jobs")
  await call(a.mcp, "get_query_page", { ...db, handle: prior.handle }, true)
  console.log("MCP strict two-copy acknowledgement, lost HTTP reply, plan and job expiry passed")
}
async function dual(lab, a, b) {
  await Promise.all(lab.nodes.map((n) => n.start(true)))
  await until(async () => (await a.status()).ready && (await b.status()).ready)
  await a.client()
  await b.client()
  const sync = () =>
    until(
      async () => {
        const pair = await Promise.all([state(a), state(b)])
        return pair.every(
          (x) => x.state === "VERIFIED" && x.connected && x.queuedBatches === "0" && x.acceptingWrites
        )
      },
      30000,
      "writers verified",
      200
    )
  const pause = (paused) =>
    a.data("mutation Toggle($paused:Boolean!){setActiveActivePaused(paused:$paused){paused}}", { paused })
  await sync()
  assert.equal((await status(a)).mode, "ACTIVE_ACTIVE")
  assert.ok((await status(a)).catalogWritable)
  assert.equal((await status(b)).catalogWritable, false)
  await preview(b, create, true)
  await a.apply(create)
  await sync()
  await a.apply(series)
  await sync()
  await pause(true)
  await until(
    async () => !(await state(a)).connected && !(await state(b)).connected,
    15000,
    "network partition"
  )
  await preview(a, "DROP TABLE units", true)
  const settled = await Promise.all([a.apply(insert(1)), b.apply(insert(2))])
  assert.ok(settled.every((x) => x.state === "APPLIED"))
  assert.ok(settled.every((x) => x.delivery === "SECOND_COPY_PENDING"))
  await Promise.all([a.apply(sample(1)), b.apply(sample(2))])
  for (const n of [a, b]) {
    assert.ok((await state(n)).queuedBatches !== "0")
    const isolated = await query(n.mcp, sql(ids))
    assert.ok(isolated.warnings.length)
    n.isolatedJob = isolated.handle
    assert.deepEqual(isolated.rows, [[n.id]])
  }
  await pause(false)
  await sync()
  for (const n of [a, b]) {
    assert.equal((await operation(n, settled[n.id - 1])).delivery, "TWO_COPIES")
    const pinned = await call(n.mcp, "get_query_page", { ...db, handle: n.isolatedJob })
    assert.ok(pinned.snapshotWarnings.length)
    assert.deepEqual(pinned.warnings, pinned.snapshotWarnings)
    assert.deepEqual(pinned.currentWarnings, [])
    assert.deepEqual(pinned.rows, [[n.id]])
    assert.deepEqual(await rows(n, ids), [1, 2])
    assert.deepEqual(await rows(n, watts), [1.5, 2.5])
    assert.ok((await state(n)).verifiedPositions)
  }
  console.log("MCP active-active catalog owner, partitioned SQL/series writes and reconvergence passed")
}
const cases = {
  majority: () => run(3, {}, majority),
  pair: () => run(2, { profile: "local-pair", pair: { ack_timeout_ms: 1500 } }, pair),
  dual: () => run(2, { profile: "local-active-active", active_active: { catalog_owner: 1 } }, dual),
  strict: () =>
    run(2, { profile: "local-pair", pair: { ack_timeout_ms: 2000, require_two_copies: true } }, strict, true),
}
for (const [name, test] of Object.entries(cases)) {
  if (process.argv.length === 2 ? name !== "strict" : process.argv.slice(2).includes(name)) await test()
}
