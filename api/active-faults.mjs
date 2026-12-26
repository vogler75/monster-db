// Destructive operations are confined to Lab.create's fresh disposable nodes.
import assert from "node:assert/strict"
import { execFile } from "node:child_process"
import { promisify } from "node:util"
import { join } from "node:path"
import { writeFile, readFile } from "node:fs/promises"
import { Lab, binary, until } from "./lab.mjs"
import { nodeYaml } from "./node-config.mjs"

const cli = (...args) => promisify(execFile)(binary, args, { windowsHide: true, timeout: 60000 })
const settings = {
  profile: "local-active-active",
  active_active: { catalog_owner: 1, max_queue_bytes: 4096, ack_timeout_ms: 500 },
  checkpoint_interval: 100000,
  retained_logs: 1,
}
const setup = () => Lab.create({ size: 2, controls: true, settings })
const status = async (n) => (await n.status()).activeActive
async function ready(n) {
  await until(async () => (await n.status()).ready, 30000, "node " + n.id + " startup")
}
async function agree(a, b) {
  await until(
    async () => {
      const [x, y] = await Promise.all([status(a), status(b)])
      return x.state === "VERIFIED" && y.state === "VERIFIED" && x.verifiedDigest === y.verifiedDigest
    },
    30000,
    "both origins verified"
  )
}
const pause = async (n, paused) =>
  n.data("mutation Hold($paused:Boolean!){setActiveActivePaused(paused:$paused){paused}}", { paused })
const send = async (n, key, body) =>
  fetch(n.http + "/write?db=lab&precision=s", {
    method: "POST",
    headers: { "Idempotency-Key": key, "Content-Type": "text/plain" },
    body,
    signal: AbortSignal.timeout(10000),
  })
const line = (i, v = i) => "meter,tag=A value=" + v + ".0 " + i
const sendOk = async (n, i, v = i, key = "key-" + i) => {
  const response = await send(n, key, line(i, v))
  assert.equal(response.status, 204, await response.text())
  return response.headers.get("x-monsterdb-batch")
}
async function recover(n) {
  const failed = await until(
    async () => n.child.exitCode != null && (await n.done),
    15000,
    "injected failure"
  )
  assert.equal(failed.code, 86)
  await n.kill()
  await n.start()
  await ready(n)
}
const rows = async (n) => {
  const c = await n.pg()
  try {
    return (await c.query("SELECT value FROM meter ORDER BY time")).rows.map((r) => r.value)
  } finally {
    await c.end()
  }
}
// Destroy one writer with changes still queued for it. Seed a new pair from
// the survivor alone and keep the old writer out of both deployments.
async function lostWriter() {
  const lab = await setup()
  const [a, b] = lab.nodes
  const declare = "mutation Lost($input:DeclareWriterLost!){declareWriterLost(input:$input){state peerLost}}"
  const input = { lostNodeId: "1", confirmFenced: true, acceptPossibleDataLoss: true }
  const backup = () => fetch(b.admin + "/cluster/backup", { method: "POST" })
  try {
    await Promise.all([a.start(true), b.start(true)])
    await agree(a, b)
    const client = await a.pg()
    await client.query(
      "CREATE TIMESERIES TABLE meter(time TIMESTAMPTZ NOT NULL,tag TEXT,value DOUBLE PRECISION) TIME time TAGS(tag)"
    )
    await client.end()
    await sendOk(a, 1)
    await agree(a, b)
    assert.match((await b.graphql(declare, { input })).errors[0].message, /still answers/)
    // A paused writer is alive, too.
    await pause(a, true)
    await until(async () => !(await status(b)).connected, 15000, "paused peer")
    assert.match((await b.graphql(declare, { input })).errors[0].message, /still answers/)
    await a.kill()
    await sendOk(b, 2)
    assert.notEqual((await status(b)).queuedBatches, "0")
    assert.notEqual((await backup()).status, 200)
    for (const wrong of [{ lostNodeId: "2" }, { confirmFenced: false }, { acceptPossibleDataLoss: false }])
      assert((await b.graphql(declare, { input: { ...input, ...wrong } })).errors)
    assert.equal((await status(b)).peerLost, false)
    const lost = (await b.data(declare, { input })).declareWriterLost
    assert.deepEqual(lost, { state: "PEER_LOST", peerLost: true })
    await b.kill()
    await b.start()
    await ready(b)
    assert.equal((await status(b)).state, "PEER_LOST")
    await sendOk(b, 3)
    // The old writer returns by mistake. Nothing may flow in either direction.
    await a.start()
    await ready(a)
    await pause(a, false)
    await new Promise((ok) => setTimeout(ok, 2500))
    assert.deepEqual(await rows(a), [1])
    assert.equal((await status(a)).connected, false)
    assert.equal((await status(b)).state, "PEER_LOST")
    await a.kill()
    const answer = await backup()
    assert.equal(answer.status, 200)
    const path = join(lab.dir, "survivor.mdbpack")
    await writeFile(path, new Uint8Array(await answer.arrayBuffer()), { flag: "wx" })
    assert(JSON.parse((await cli("verify", "--backup", path)).stdout).verified)
    const next = await setup()
    try {
      for (const n of next.nodes) {
        const cfg = join(next.dir, "writer" + n.id + ".yaml")
        await writeFile(cfg, nodeYaml({ ...n.config, data_dir: join(n.dir, "data") }))
        await cli("restore", "--config", cfg, "--backup", path)
        await n.start()
      }
      const [x, y] = next.nodes
      await agree(x, y)
      await sendOk(x, 4)
      await sendOk(y, 5)
      await agree(x, y)
      for (const n of [x, y]) assert.deepEqual(await rows(n), [1, 2, 3, 4, 5])
    } finally {
      await next.close()
    }
    console.info("PASS permanent writer loss, survivor export and a new verified pair")
  } finally {
    await lab.close()
  }
}
async function trial(lab) {
  const [a, b] = lab.nodes
  await a.start(true)
  await ready(a)
  assert.equal((await status(a)).enrolled, false)
  const client = await a.pg()
  const ddl =
    "CREATE TIMESERIES TABLE meter(time TIMESTAMPTZ NOT NULL,tag TEXT,value DOUBLE PRECISION) TIME time TAGS(tag)"
  await assert.rejects(client.query(ddl), { code: "57P03" })
  await b.start(true)
  await agree(a, b)
  await client.query(ddl)
  await client.query(
    "CREATE TABLE sites (region TEXT, id INT, capacity INT NOT NULL, PRIMARY KEY(region,id))"
  )
  await client.query("INSERT INTO sites VALUES ('east',1,25)")
  await client.end()
  await agree(a, b)
  await pause(a, true)
  await until(async () => !(await status(b)).connected)
  for (const [i, name] of [
    [1, "crash-before-manifest"],
    [2, "crash-after-manifest"],
  ]) {
    await sendOk(a, i)
    await a.control(name)
    await a.control("compact").catch(() => {})
    await recover(a)
    const s = await status(a)
    assert(s.paused && Number(s.queuedBatches) === i && s.oldestQueuedAt)
    assert.equal((await rows(a)).length, i)
  }
  await a.control("crash-before-response")
  await sendOk(a, 3).catch(() => {})
  await recover(a)
  await sendOk(a, 3)
  assert.deepEqual(await rows(a), [1, 2, 3])
  assert.equal((await status(a)).queuedBatches, "3")
  const denied = await fetch(a.admin + "/cluster/backup", { method: "POST" })
  assert(!denied.ok)
  console.info(
    "PASS crash before and after checkpoint switch, persistent pause, lost acknowledgment, backup gate"
  )
  let fullAt = 0
  for (let i = 4; i < 100; i++) {
    const answer = await send(a, "key-" + i, line(i))
    if (answer.status === 503) {
      assert.match(await answer.text(), /queue full/)
      fullAt = i
      break
    }
    assert.equal(answer.status, 204)
  }
  assert(fullAt > 4)
  assert.equal((await rows(a)).length, fullAt - 1)
  await a.persist()
  await b.control("crash-active-receive")
  await pause(a, false)
  await recover(b)
  await agree(a, b)
  await sendOk(a, fullAt)
  await agree(a, b)
  assert.deepEqual(await rows(a), await rows(b))
  assert.equal((await rows(a)).length, fullAt)
  console.info("PASS backpressure and retry, receiver crash in a checkpointed run, partial continuation")
  await pause(b, true)
  await until(async () => !(await status(a)).connected)
  await sendOk(a, 500, 130, "collision")
  await sendOk(b, 500, 135, "collision")
  await pause(b, false)
  await agree(a, b)
  for (const n of [a, b]) assert.equal((await status(n)).requestIncidents, "1")
  const incidents =
    "{activeActiveIncidents{ id producer requestId versions { writer sequence fingerprint } }}"
  const conflictReport = await a.data(incidents)
  assert.deepEqual(conflictReport, await b.data(incidents))
  const [incident] = conflictReport.activeActiveIncidents
  assert.equal(incident.requestId, "collision")
  assert.deepEqual(
    incident.versions.map((v) => v.writer),
    ["1", "2"]
  )
  assert.notEqual(incident.versions[0].fingerprint, incident.versions[1].fingerprint)
  const query = '{activeActiveConflicts(databaseId:"db-lab"){id candidates}}'
  const [dispute] = (await a.data(query)).activeActiveConflicts
  const correction =
    'mutation Decide($id:ID!){resolveActiveActive(input:{requestId:"operation-1",databaseId:"db-lab",conflictId:$id,candidateIndex:1}){chosen}}'
  await a.control("crash-active-reserve")
  await a.graphql(correction, { id: dispute.id }).catch(() => {})
  await until(async () => a.child.exitCode === 86)
  assert.equal((await send(b, "during-fence", line(500))).status, 503)
  await sendOk(b, 501)
  await recover(a)
  await agree(a, b)
  assert.deepEqual(await a.data(incidents), conflictReport)
  await until(
    async () => {
      const response = await a.graphql(correction, { id: dispute.id })
      return response.data?.resolveActiveActive?.chosen === 135
    },
    15000,
    "resumed correction after owner crash",
    300
  )
  await agree(a, b)
  assert.equal((await rows(b)).at(-2), 135)
  console.info(
    "PASS cross-endpoint ID incident, crash after peer reservation, unaffected writes and correction retry"
  )

  const backup = await fetch(a.admin + "/cluster/backup", { method: "POST" })
  assert.equal(backup.status, 200)
  const path = join(lab.dir, "test.mdbpack")
  const data = await backup.arrayBuffer()
  assert(data.byteLength < 4_000_000)
  await writeFile(path, new Uint8Array(data), { flag: "wx" })
  assert(JSON.parse((await cli("verify", "--backup", path)).stdout).verified)
  const expected = await rows(a)
  const token = await sendOk(a, 502)
  await agree(a, b)
  // Same cluster, policy and empty seed, but a new writer incarnation at
  // the original port. It cannot replace either history via auto-enrollment.
  await b.kill()
  b.config.data_dir = "wrong-incarnation"
  await b.start(true)
  await until(async () => (await status(a)).state === "BLOCKED" && (await status(b)).state === "BLOCKED")
  assert.equal((await send(a, "blocked", line(503))).status, 503)
  assert.equal((await status(b)).enrolled, false)
  await Promise.all([a.kill(), b.kill()])
  b.config.data_dir = "data"
  b.config.active_active = { ...settings.active_active, reserve_bytes: 2 ** 50 }
  await Promise.all([a.start(), b.start()])
  await agree(a, b)
  assert.deepEqual(await rows(b), [...expected, 502])
  assert.equal((await status(b)).acceptingWrites, false)
  const noSpace = await send(b, "low-space", line(503))
  assert.equal(noSpace.status, 503)
  assert.match(await noSpace.text(), /disk reserve/)
  assert.deepEqual(await rows(a), await rows(b))
  console.info("PASS unknown writer rejected, restart with original identities and disk reserve admission")
  await lab.stop()
  for (const mismatch of [true, false]) {
    const next = await setup()
    const [x, y] = next.nodes
    try {
      for (const n of next.nodes) {
        if (mismatch && n === y) {
          await n.start(true)
          continue
        }
        const cfg = join(next.dir, "writer" + n.id + ".yaml")
        await writeFile(cfg, nodeYaml({ ...n.config, data_dir: join(n.dir, "data") }))
        await cli("restore", "--config", cfg, "--backup", path)
        await n.start()
      }
      if (mismatch) {
        await until(
          async () => (await status(x)).state === "BLOCKED" && (await status(y)).state === "BLOCKED"
        )
        assert.equal((await status(x)).enrolled, false)
        assert.deepEqual(await rows(x), expected)
      } else {
        await agree(x, y)
        const catalog = await y.data("{activeActive{sharedTables}}")
        assert.deepEqual(catalog.activeActive.sharedTables.sort(), ["meter", "sites"])
        const pf = await y.pg()
        await pf.query("UPDATE sites SET capacity=27 WHERE id=1 AND region='east'")
        await pf.end()
        await agree(x, y)
        const check = await x.pg()
        assert.deepEqual((await check.query("SELECT * FROM sites")).rows, [
          { region: "east", id: 1, capacity: 27 },
        ])
        await check.end()
        const staleToken = await x.graphql(
          "query Seen($token:ID!){activeActiveBatch(token:$token,waitMs:0)}",
          { token }
        )
        assert.match(staleToken.errors[0].message, /invalid active-active batch token/)
        assert.deepEqual(await y.data(incidents), conflictReport)
        assert.deepEqual(await rows(y), expected)
        await sendOk(y, 500, 130, "delayed")
        await agree(x, y)
        assert.deepEqual(await rows(x), expected)
        await y.kill()
        y.config.active_active = { ...settings.active_active, catalog_owner: 2 }
        await y.start()
        await until(async () => y.child.exitCode != null)
        assert.match(await readFile(join(y.dir, "server.log"), "utf8"), /another cluster, node or database/)
      }
    } finally {
      await next.close()
    }
  }
  console.info(
    "PASS backup, restore, correction floors, mismatched baseline and catalog owner change refusal"
  )
}

await lostWriter()
if (!process.argv.includes("--loss")) {
  const lab = await setup()
  let success = false
  try {
    await trial(lab)
    success = true
  } finally {
    await lab.close(!success)
  }
}
