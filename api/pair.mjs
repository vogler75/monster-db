// Acceptance runner for the pair contract. Never emulate a passive with a second standalone.
import assert from "node:assert/strict"
import { execFile } from "node:child_process"
import { randomUUID } from "node:crypto"
import { readFile, readdir, realpath, writeFile } from "node:fs/promises"
import { join } from "node:path"
import { promisify } from "node:util"
import { setTimeout as delay } from "node:timers/promises"
import pg from "pg"
import { binary, Lab, Server, until, subscribeOnce } from "./lab.mjs"
import { nodeYaml, parseNode } from "./node-config.mjs"
import { inventory } from "./pair-inventory.mjs"

const mode = process.argv[2]
assert(["--fixture", "--small", "--scada", "--recheck"].includes(mode))
const recheck = mode === "--recheck"
const large = mode === "--scada" || recheck
const faults = !large && process.env.MDB_PAIR_FAULTS === "1"
const database = large ? "scada" : "lab"
const cli = (...args) => promisify(execFile)(binary, args, { windowsHide: true, timeout: 3600000 })
let pairId = "pair-" + randomUUID()
const deadline = large ? 3600000 : 90000
const prefix = "redu_" + randomUUID().replaceAll("-", "").slice(0, 10)
const devices = prefix + "_assets",
  points = prefix + "_power"
const open = new Set()
async function connect(n) {
  const c = new pg.Client({
    host: "127.0.0.1",
    port: Number(n.config.postgres.split(":").at(-1)),
    user: database,
    database,
    ssl: false,
    connectionTimeoutMillis: 5000,
    query_timeout: 30000,
  })
  c.on("error", (err) => {
    c.lastError = err
  })
  c.once("end", () => open.delete(c))
  await c.connect()
  open.add(c)
  return c
}

async function initial(n) {
  const c = await connect(n)
  await c.query("CREATE TABLE " + devices + " (id INTEGER PRIMARY KEY, label TEXT, payload JSONB)")
  await c.query("INSERT INTO " + devices + " VALUES (1,'pump','{\"rev\":1}'),(2,'retired','{}')")
  await n.lp(points + ",unit=A watts=10.0 1735689600", "s", database, prefix + "-base")
  await c.end()
}
async function outageWrites(n) {
  const c = await connect(n)
  await c.query("BEGIN")
  await c.query("UPDATE " + devices + " SET label='pump-v2', payload='{\"rev\":2}'::jsonb WHERE id=1")
  await c.query("DELETE FROM " + devices + " WHERE id=2")
  await c.query("INSERT INTO " + devices + " VALUES (3,'motor','{\"rev\":1}')")
  await c.query("COMMIT")
  await c.query("BEGIN")
  await c.query("INSERT INTO " + devices + " VALUES (4,'rollback','{}')")
  await c.query("ROLLBACK")
  await c.query("CREATE TABLE " + prefix + "_events (id INTEGER PRIMARY KEY, event_name TEXT)")
  await c.query("INSERT INTO " + prefix + "_events VALUES (11,'service')")
  await c.end()
  const batch = points + ",unit=A watts=30.0 1735689660\n" + points + ",unit=A watts=20.0 1735689630"
  for (let i = 0; i < 2; i++) await n.lp(batch, "s", database, prefix + "-offline")
}
async function check(n, updated) {
  const c = await connect(n)
  try {
    const { rows } = await c.query("SELECT id,label,payload->>'rev' AS rev FROM " + devices + " ORDER BY id")
    assert.deepEqual(
      rows,
      updated
        ? [
            { id: 1, label: "pump-v2", rev: "2" },
            { id: 3, label: "motor", rev: "1" },
          ]
        : [
            { id: 1, label: "pump", rev: "1" },
            { id: 2, label: "retired", rev: null },
          ]
    )
    if (updated)
      assert.deepEqual((await c.query("SELECT * FROM " + prefix + "_events")).rows, [
        { id: 11, event_name: "service" },
      ])
    assert.deepEqual(
      (await c.query("SELECT watts FROM " + points + " ORDER BY time")).rows.map((r) => Number(r.watts)),
      updated ? [10, 20, 30] : [10]
    )
    const result = await n.influx("SELECT mean(watts) FROM " + points, "ms", database)
    assert.equal(result.results[0].series[0].values[0][1], updated ? 20 : 10)
  } finally {
    await c.end()
  }
}

async function fixture() {
  const lab = await Lab.create({ size: 1, controls: false })
  try {
    const n = await lab.start()
    await initial(n)
    await check(n, false)
    await outageWrites(n)
    await check(n, true)
    await lab.stop()
    await n.start()
    await lab.ready()
    await check(n, true)
    console.log("PASS standalone workload and restart only. No replication exercised.")
  } finally {
    await lab.close()
  }
}

async function status(n) {
  const data = await n.data(
    "{redundancy{pairId localNodeId activeNodeId role writable epoch state localAppliedIndex localDurableIndex lastVerifiedIndex}}"
  )
  const s = data.redundancy
  assert.equal(s.pairId, pairId)
  assert.equal(s.localNodeId, String(n.id))
  return s
}
async function synchronized(a, b) {
  return until(
    async () => {
      const [x, y] = await Promise.all([status(a), status(b)])
      return (
        x.state === "IN_SYNC" &&
        y.state === "IN_SYNC" &&
        x.role === "ACTIVE" &&
        y.role === "PASSIVE" &&
        x.writable &&
        !y.writable &&
        x.epoch === y.epoch &&
        x.activeNodeId === String(a.id) &&
        y.activeNodeId === x.activeNodeId &&
        BigInt(y.localAppliedIndex) >= BigInt(x.localAppliedIndex) &&
        BigInt(y.localDurableIndex) >= BigInt(x.localAppliedIndex) &&
        x
      )
    },
    deadline,
    "durable and applied on node " + b.id,
    500
  )
}
// Read the same fields as both dashboards, in both directions. The normal
// pair role heartbeat alone would miss a voter-only management endpoint.
async function assertPairMonitoring(a, b) {
  for (const [node, peer] of [
    [a, b],
    [b, a],
  ]) {
    const data = await until(
      async () => {
        const { cluster } = await node.data(
          "{cluster{leaderId quorum nodes{id ready health logicalCpus backgroundTasks tagIndexes{totalTables readyTables} latest{cpuCores activeQueries}}}}"
        )
        return (
          cluster.nodes.every((n) => n.ready && n.health === "HEALTHY" && n.latest?.cpuCores != null) &&
          cluster
        )
      },
      15000,
      "both nodes visible with CPU samples from node " + node.id
    )
    assert.equal(data.quorum, "AVAILABLE")
    assert.equal(data.leaderId, String(a.id))
    assert.deepEqual(
      data.nodes.map((n) => n.id),
      ["1", "2"]
    )
    for (const n of data.nodes) {
      assert(n.logicalCpus >= 1 && n.latest.cpuCores >= 0)
      assert(Array.isArray(n.backgroundTasks))
      assert(n.tagIndexes.readyTables <= n.tagIndexes.totalTables)
    }
    const now = Date.now()
    const { metrics } = await node.data(
      "query History($id:ID!,$from:Instant!,$to:Instant!){metrics(nodeId:$id,from:$from,to:$to,stepSeconds:1){cpuCores}}",
      {
        id: String(peer.id),
        from: new Date(now - 30000).toISOString(),
        to: new Date(now + 1000).toISOString(),
      }
    )
    assert(metrics.some((m) => Number.isFinite(m.cpuCores)))
  }
}
async function rejectWrites(c, n) {
  assert.equal((await fetch(n.admin + "/health/ready")).status, 200)
  assert.equal((await fetch(n.admin + "/health/leader")).status, 503)
  for (const name of ["in_hot_standby", "default_transaction_read_only", "transaction_read_only"])
    assert.equal((await c.query("SHOW " + name)).rows[0][name], "on")
  await assert.rejects(c.query("CREATE TABLE " + prefix + "_blocked (id INTEGER PRIMARY KEY)"), {
    code: "25006",
  })
  await assert.rejects(c.query("DELETE FROM " + devices + " WHERE id=1"), { code: "25006" })
  const r = await fetch(n.http + "/write?db=" + database, {
    method: "POST",
    body: points + ",unit=A watts=777.0 1735689700000000000",
    redirect: "manual",
  })
  assert.equal(r.status, 409)
  assert.equal((await r.json()).code, "READ_ONLY")
  const bulk = await fetch(n.admin + "/bulk?db=" + database + "&table=" + points, {
    method: "POST",
    body: "invalid payload",
    redirect: "manual",
  })
  assert.equal(bulk.status, 409)
  assert.equal((await bulk.json()).code, "READ_ONLY")
  const result = await n.graphql(
    "mutation Denied($input:ExecuteStatement!){executeStatement(input:$input){state}}",
    {
      input: {
        requestId: randomUUID(),
        databaseId: "db-" + database,
        statement: "DELETE FROM " + devices + " WHERE id=1",
      },
    }
  )
  assert.equal(result.errors?.[0]?.extensions?.code, "READ_ONLY")
}
async function failures(a, b) {
  const before = await a.status()
  await b.control("pause-flush")
  let done = false
  const writing = a.lp("sync_probe,device=p n=1i 1000").then(() => {
    done = true
  })
  try {
    await until(
      async () => (await b.status()).waiting_index > before.applied_index,
      1800,
      "passive blocked before sync",
      10
    )
    assert(!done)
  } finally {
    await b.control("resume-flush")
  }
  await writing
  await synchronized(a, b)
  await b.control("isolate")
  const start = performance.now()
  await a.lp("sync_probe,device=p n=2i 2000")
  assert(performance.now() - start >= 1900, "ack before timeout")
  assert.equal((await status(a)).state, "ALONE")
  await a.lp("second_probe,device=p n=1i 1000")
  for (let i = 0; i < 80; i++)
    await a.lp(
      Array.from({ length: 200 }, (_, j) => "sync_probe,device=x n=" + j + "i " + (i * 1000 + j)).join("\n")
    )
  await a.control("compact")
  await b.control("crash-in-snapshot")
  await b.control("connect")
  await until(() => b.child.exitCode === 86, 30000, "passive crash in snapshot")
  await b.kill()
  await b.start()
  await a.lp("sync_probe,device=p n=3i 3000")
  await synchronized(a, b)
  const c = await connect(b)
  assert.equal((await c.query("SELECT count(*) n FROM sync_probe")).rows[0].n, "16003")
  await c.end()
  console.info("PASS delayed flush, partition, timeout, log purge, interrupted snapshot and recovery")
}

async function restartInjected(n, where) {
  await until(() => n.child.exitCode === 86, 30000, "injected failure at " + where)
  await n.kill()
  await n.start()
}
async function interruptedSwitch(a, b, phase) {
  const before = await synchronized(a, b)
  const crash = phase === "fence" ? b : a
  await crash.control("crash-pair-" + phase)
  const input = {
    requestId: randomUUID(),
    pairId,
    expectedEpoch: before.epoch,
    expectedActiveNodeId: String(a.id),
    targetNodeId: String(b.id),
  }
  const mutation = "mutation Transfer($input:SwitchActiveInput!){switchActive(input:$input){phase}}"
  await a.graphql(mutation, { input }).catch(() => {})
  await restartInjected(crash, phase)
  const after = await synchronized(b, a)
  assert.equal(BigInt(after.epoch), BigInt(before.epoch) + 1n)
  assert.equal((await a.data(mutation, { input })).switchActive.phase, "SUCCEEDED")
  console.info("PASS restart at switch " + phase)
}

// The crashed node never completes the switch. Recover the survivor alone,
// then let the lost node return with its stale intent or a completed switch.
async function lostDuringSwitch(a, b, survivor, where) {
  const before = await synchronized(a, b)
  const lost = survivor === a ? b : a
  const crash = where === "intent" ? a : b
  await crash.control("crash-pair-" + where)
  const input = {
    requestId: randomUUID(),
    pairId,
    expectedEpoch: before.epoch,
    expectedActiveNodeId: String(a.id),
    targetNodeId: String(b.id),
  }
  await a
    .graphql("mutation Transfer($input:SwitchActiveInput!){switchActive(input:$input){phase}}", { input })
    .catch(() => {})
  await until(() => crash.child.exitCode === 86, 30000, "injected loss at " + where)
  // Keep a running survivor alive, since its monitor may be mid-transfer.
  await lost.kill()
  if (survivor === crash) {
    await survivor.kill()
    await survivor.start()
  }
  const fenced = await until(
    async () => {
      const s = await status(survivor)
      return s.localAppliedIndex !== "0" && s
    },
    15000,
    "survivor restart"
  )
  assert(!fenced.writable)
  if (where === "fence") assert.equal(fenced.state, "SWITCHING")
  const promote = "mutation Promote($input:PromotePassiveInput!){promotePassive(input:$input){phase}}"
  const request = {
    requestId: randomUUID(),
    pairId,
    expectedEpoch: fenced.epoch,
    fencedNodeId: String(lost.id),
    confirmFenced: true,
    acceptPossibleDataLoss: true,
  }
  assert((await survivor.graphql(promote, { input: { ...request, confirmFenced: false } })).errors)
  assert((await survivor.graphql(promote, { input: { ...request, acceptPossibleDataLoss: false } })).errors)
  if (process.env.MDB_PAIR_UI && where === "fence" && survivor === a) await dashboardRecovery(survivor, lost)
  else
    await until(
      async () => !(await survivor.graphql(promote, { input: request })).errors,
      20000,
      "promotion of the survivor"
    )
  const active = await until(
    async () => {
      const s = await status(survivor)
      return s.writable && s
    },
    30000,
    "survivor accepts writes"
  )
  // The target may have completed the switch in the next epoch before it died.
  const skipped = where === "intent" ? 1n : 2n
  assert.equal(BigInt(active.epoch), BigInt(before.epoch) + skipped)
  const table = prefix + "_loss"
  const c = await connect(survivor)
  await c.query("CREATE TABLE IF NOT EXISTS " + table + " (id INTEGER PRIMARY KEY)")
  await c.query("INSERT INTO " + table + " VALUES (" + active.epoch + ")")
  const expected = (await c.query("SELECT id FROM " + table + " ORDER BY id")).rows
  await c.end()
  await lost.start()
  await synchronized(survivor, lost)
  const r = await connect(lost)
  assert.deepEqual((await r.query("SELECT id FROM " + table + " ORDER BY id")).rows, expected)
  await rejectWrites(r, lost)
  await r.end()
  assert.equal((await status(survivor)).epoch, active.epoch)
  console.info("PASS node " + lost.id + " lost during switch at " + where)
}

async function openBrowser() {
  const { chromium } = await import("playwright-core")
  return chromium.launch({
    executablePath: process.env.CHROME_PATH || "C:/Program Files/Google/Chrome/Application/chrome.exe",
    headless: true,
  })
}
async function dashboardRecovery(survivor, lost) {
  const browser = await openBrowser()
  try {
    const page = await browser.newPage()
    await page.goto(survivor.admin + "/ui/#redundancy")
    const dialog = page.locator("#dialog")
    await page.getByRole("button", { name: "Emergency promotion", exact: true }).click({ timeout: 20000 })
    await dialog.getByRole("textbox").fill(String(lost.id))
    await dialog.getByRole("button", { name: "Promote with possible data loss", exact: true }).click()
    await dialog.waitFor({ state: "hidden", timeout: 10000 })
    console.info("PASS dashboard recovery of an interrupted switch")
  } finally {
    await browser.close()
  }
}
async function dashboardSwitch(a, b) {
  const browser = await openBrowser()
  const errors = []
  try {
    const [active, passive] = await Promise.all(
      [a, b].map(async (n) => {
        const page = await browser.newPage()
        page.on("pageerror", (err) => errors.push(err.message))
        await page.goto(n.admin + "/ui/")
        await page
          .locator(".stat")
          .filter({ hasText: "Ready nodes" })
          .getByText("2 / 2", { exact: true })
          .waitFor({ timeout: 15000 })
        assert.equal(await page.locator(".work-panel .cpu").count(), 2)
        assert.equal(await page.getByLabel("Metric", { exact: true }).inputValue(), "cpuCores")
        await page.getByLabel("Monitored node").selectOption(String(3 - n.id))
        await page.locator(".activity .plot svg").waitFor({ timeout: 15000 })
        await page.getByRole("link", { name: "Redundancy" }).click()
        await page.locator(".work-panel .cpu").first().waitFor({ timeout: 10000 })
        const button = page.locator(".page").getByRole("button", { name: "Switch active", exact: true })
        await button.waitFor({ timeout: 10000 }).catch((err) => {
          throw Error(err + " " + errors + " " + page.url())
        })
        return { page, button }
      })
    )
    assert(await passive.button.isDisabled())
    await active.button.click()
    await active.page.locator("#dialog").getByRole("button", { name: "Switch active", exact: true }).click()
    await until(
      async () => (await active.button.isDisabled()) && (await passive.button.isEnabled()),
      30000,
      "dashboard role reversal"
    )
    assert.deepEqual(errors, [])
    console.log("PASS dashboard switch and live role changes")
  } finally {
    await browser.close()
  }
}

async function checkPeerLogs(active, passive) {
  const file = join(active.dir, "server.log")
  // Two complete outages exercise retry suppression and reset on recovery.
  for (let cycle = 0; cycle < 2; cycle++) {
    const offset = (await readFile(file)).length
    await passive.kill()
    await until(async () => (await status(active)).state === "ALONE", 15000, "peer outage")
    // Keep an append pending through multiple retries, alongside heartbeats.
    await active.lp("log_probe,unit=test n=" + cycle + "i " + (1000 + cycle))
    await delay(3000)
    await passive.start()
    await synchronized(active, passive)
    const lines = (await readFile(file)).subarray(offset).toString().split(/\r?\n/)
    const events = lines.filter((s) => /replication peer (unreachable|reachable again)/.test(s))
    assert.equal(events.length, 2, lines.join("\n"))
    assert.match(events[0], /WARN .*replication peer unreachable.*target=2/)
    assert.match(events[1], /INFO .*replication peer reachable again.*target=2.*outage_ms=/)
    assert(
      !lines.some((s) => /WARN openraft::.*(Unreachable node|MonsterDB append RPC)/.test(s)),
      lines.join("\n")
    )
  }
  console.info("PASS one peer outage warning and one recovery per disconnect")
}

async function run() {
  const schema = JSON.parse((await cli("config", "schema")).stdout)
  assert(
    schema.definitions.Profile.enum.includes("local-pair"),
    "Pair mode unavailable in this binary. Use --fixture for workload checks only."
  )
  const lab = large ? new Lab() : await Lab.create({ size: 1, controls: false })
  if (large) {
    assert.equal(process.platform, "win32")
    lab.dir = "D:\\MonsterDB\\redu"
  }
  const endpoint = (p) => "127.0.0.1:" + p
  const base = large ? 24180 : 24280
  // Exercise both grants on the ordinary small pair without exposing the lab.
  const grant = !large && !faults ? { allowed_cidrs: ["192.168.1.0/24"], database } : undefined
  const nodes = [base, base + 10].map(
    (port, i) =>
      new Server(
        join(lab.dir, "node" + (i + 1)),
        {
          profile: "local-pair",
          anonymous_read_access: grant,
          anonymous_write_access: grant && { ...grant, allowed_cidrs: [...grant.allowed_cidrs] },
          test_controls: faults,
          ...(faults ? { checkpoint_interval: 8, retained_logs: 1 } : {}),
          pair: { ack_timeout_ms: 2000 },
          database,
          cluster_id: pairId,
          node_id: i + 1,
          voters: [base + 2, base + 12].map(endpoint),
          http: endpoint(port),
          postgres: endpoint(port + 1),
          raft: endpoint(port + 2),
          admin: endpoint(port + 3),
          data_dir: "data",
          snapshot_bytes_per_second: 256 * 1024 * 1024,
        },
        lab
      )
  )
  lab.nodes = lab.initial = nodes
  const [a, b] = nodes
  try {
    if (recheck) {
      for (const n of nodes) {
        assert.equal(await realpath(n.dir), n.dir)
        const cfg = parseNode(await readFile(join(n.dir, "node.yaml"), "utf8"))
        if (n === a) pairId = cfg.cluster_id
        assert.match(pairId, /^pair-[0-9a-f-]{36}$/)
        for (const key of [
          "profile",
          "database",
          "data_dir",
          "node_id",
          "admin",
          "http",
          "postgres",
          "raft",
          "voters",
        ])
          assert.deepEqual(cfg[key], n.config[key])
        assert.equal(cfg.cluster_id, pairId)
        n.config = cfg
      }
      const seed = JSON.parse(await readFile(join(a.dir, "seed.json"), "utf8"))
      for (const n of nodes) await n.start(false, { preserveConfig: true })
      const start = await until(
        async () => {
          const p = await status(a)
          return p.state === "IN_SYNC" && p
        },
        deadline,
        "SCADA restart"
      )
      const [writer, reader] = start.writable ? [a, b] : [b, a]
      await synchronized(writer, reader)
      await assertPairMonitoring(writer, reader)
      const verify = async (n) => {
        const catalog = await inventory(n)
        assert.deepEqual(
          catalog.filter((x) => seed.inventory.some((y) => x.name === y.name)),
          seed.inventory
        )
        console.info("PASS SCADA catalog and counts", n.id, seed.inventory.length)
      }
      for (const n of nodes) await verify(n)
      await writer.data("mutation Switch($input:SwitchActiveInput!){switchActive(input:$input){phase}}", {
        input: {
          requestId: randomUUID(),
          pairId,
          expectedEpoch: start.epoch,
          expectedActiveNodeId: String(writer.id),
          targetNodeId: String(reader.id),
        },
      })
      const end = await synchronized(reader, writer)
      await assertPairMonitoring(reader, writer)
      assert.equal(BigInt(end.epoch), BigInt(start.epoch) + 1n)
      console.info("PASS SCADA cold restart and switch", end)
      return
    }
    let seed
    if (large) {
      for (const n of nodes) assert.equal(await realpath(n.dir), n.dir)
      assert.deepEqual(await readdir(b.dir), [])
      assert.deepEqual((await readdir(a.dir)).sort(), ["scada.mdbpack", "seed.json"])
      seed = JSON.parse(await readFile(join(a.dir, "seed.json"), "utf8"))
      assert(seed.backup.verified && seed.inventory.length)
      const config = join(a.dir, "node.yaml")
      await writeFile(config, nodeYaml(a.config), { flag: "wx" })
      await cli("restore", "--config", config, "--backup", join(a.dir, "scada.mdbpack"))
    }
    await a.start(!large)
    await until(async () => (await status(a)).writable, deadline, "initial active", 500)
    if (large) assert.deepEqual(await inventory(a), seed.inventory)
    await initial(a)
    await b.start()
    const joined = await synchronized(a, b)
    await assertPairMonitoring(a, b)
    if (!large && !faults && !process.env.RUST_LOG) await checkPeerLogs(a, b)
    const observed = await subscribeOnce(
      b,
      "PairChanged",
      "subscription PairChanged {redundancyChanged{pairId role writable}}"
    )
    assert.deepEqual(observed, { pairId, role: "PASSIVE", writable: false })
    assert(joined.lastVerifiedIndex && BigInt(joined.lastVerifiedIndex) >= BigInt(seed?.backup.index ?? 1))
    if (large) {
      assert.deepEqual(await inventory(b, prefix), seed.inventory)
    }
    for (const n of nodes) await check(n, false)
    if (faults) await failures(a, b)
    await b.kill()
    await outageWrites(a)
    assert.equal((await status(a)).state, "ALONE")
    await b.start()
    const before = await synchronized(a, b)
    for (const n of nodes) await check(n, true)
    if (!large) {
      const update = {
        requestId: randomUUID(),
        pairId,
        expectedEpoch: before.epoch,
        expectedRevision: "1",
        ackTimeoutMs: 750,
      }
      const change =
        "mutation TestSettings($input:RedundancySettingsInput!){updateRedundancySettings(input:$input){phase}}"
      for (let retry = 0; retry < 2; retry++)
        assert.equal((await a.data(change, { input: update })).updateRedundancySettings.phase, "SUCCEEDED")
      const stale = await a.graphql(change, { input: { ...update, requestId: randomUUID() } })
      assert.equal(stale.errors[0].extensions.code, "REVISION_CONFLICT")
    }
    const old = await connect(a),
      next = await connect(b)
    await rejectWrites(next, b)
    await old.query("BEGIN")
    await old.query("INSERT INTO " + prefix + "_events VALUES (66,'aborted')")
    const input = {
      requestId: randomUUID(),
      pairId,
      expectedEpoch: before.epoch,
      expectedActiveNodeId: "1",
      targetNodeId: "2",
    }
    if (process.env.MDB_PAIR_UI) await dashboardSwitch(a, b)
    else
      await a.data(
        "mutation Switch($input:SwitchActiveInput!){switchActive(input:$input){requestId phase}}",
        {
          input,
        }
      )
    const after = await synchronized(b, a)
    await assertPairMonitoring(b, a)
    assert.equal(BigInt(after.epoch), BigInt(before.epoch) + 1n)
    await assert.rejects(old.query("COMMIT"), { code: "25006" })
    await old.query("ROLLBACK")
    await rejectWrites(old, a)
    for (const n of nodes) await check(n, true)
    await next.query("INSERT INTO " + prefix + "_events VALUES (12,'switched')")
    await synchronized(b, a)
    assert.equal(
      (await old.query("SELECT event_name FROM " + prefix + "_events WHERE id=12")).rows[0].event_name,
      "switched"
    )
    await old.end()
    await next.end()
    await a.kill()
    const current = await connect(b)
    await current.query("INSERT INTO " + prefix + "_events VALUES (13,'reverse')")
    await current.end()
    await b.lp(points + ",unit=A watts=40.0 1735689690", "s", database, prefix + "-reverse")
    await a.start()
    await synchronized(b, a)
    for (const n of nodes) {
      const c = await connect(n)
      const events = await c.query("SELECT id FROM " + prefix + "_events ORDER BY id")
      assert.deepEqual(
        events.rows.map((r) => r.id),
        [11, 12, 13]
      )
      const powers = await c.query("SELECT watts FROM " + points + " ORDER BY time")
      assert.deepEqual(
        powers.rows.map((r) => Number(r.watts)),
        [10, 20, 30, 40]
      )
      await c.end()
    }
    console.info(
      "PASS initial sync, passive restart, SQL, Line Protocol, read-only and switch",
      pairId,
      prefix
    )
    if (!large) {
      const settings = await b.data("{redundancy{settings{ackTimeoutMs revision}}}")
      assert.deepEqual(settings.redundancy.settings, { ackTimeoutMs: 750, revision: "2" })
      // In the fault suite leave one acknowledged row only on the failed
      // active. It must be archived, never merged into the promoted history.
      if (faults) {
        await a.kill()
        const divergent = await connect(b)
        await divergent.query("INSERT INTO " + prefix + "_events VALUES (99,'divergent')")
        await divergent.end()
      }
      await b.kill()
      if (faults) {
        await a.start()
        await until(async () => (await status(a)).role === "PASSIVE", 15000, "restart passive")
      }
      const offline = await a.data("{cluster{quorum leaderId nodes{id health ready}}}")
      assert.equal(offline.cluster.leaderId, null)
      assert.equal(offline.cluster.quorum, "UNAVAILABLE")
      assert.equal(offline.cluster.nodes[1].health, "UNREACHABLE")
      assert.equal(offline.cluster.nodes[0].ready, true)
      if (process.env.MDB_PAIR_UI) {
        const browser = await openBrowser()
        try {
          const page = await browser.newPage()
          await page.goto(a.admin + "/ui/")
          await page
            .locator("#notice")
            .getByText("Waiting for the active node.", { exact: false })
            .waitFor({ timeout: 15000 })
          const message = await page.locator("#notice").innerText()
          assert.match(message, /Local reads remain available/)
          assert.doesNotMatch(message, /quorum/i)
          console.info("PASS passive dashboard explains stale reads during an active outage")
        } finally {
          await browser.close()
        }
      }
      const standby = await connect(a)
      assert.equal((await standby.query("SELECT count(*) n FROM " + prefix + "_events")).rows[0].n, "3")
      await rejectWrites(standby, a)
      await standby.end()
      const promote = "mutation Promote($input:PromotePassiveInput!){promotePassive(input:$input){phase}}"
      const req = {
        requestId: randomUUID(),
        pairId,
        expectedEpoch: after.epoch,
        fencedNodeId: "2",
        confirmFenced: true,
        acceptPossibleDataLoss: true,
      }
      assert((await a.graphql(promote, { input: { ...req, confirmFenced: false } })).errors)
      if (faults) {
        await a.control("crash-pair-promote")
        await a.graphql(promote, { input: req }).catch(() => {})
        await restartInjected(a, "promotion")
      } else await a.data(promote, { input: req })
      await until(async () => (await status(a)).writable, 30000, "emergency promotion", 250)
      const promoted = await connect(a)
      await promoted.query("INSERT INTO " + prefix + "_events VALUES (14,'recovered')")
      await promoted.end()
      if (faults) await a.kill()
      await b.start()
      if (faults) {
        await until(
          async () => (await status(b)).state === "WAITING_FOR_CONFIRMATION",
          15000,
          "former active restart"
        )
        await b.control("crash-pair-archive")
        await a.start()
        await restartInjected(b, "archive")
      }
      await synchronized(a, b)
      const recovered = await connect(b)
      assert.deepEqual(
        (await recovered.query("SELECT id FROM " + prefix + "_events ORDER BY id")).rows.map((r) => r.id),
        [11, 12, 13, 14]
      )
      await recovered.end()
      assert((await b.data("{redundancy{preservedEpochs}}")).redundancy.preservedEpochs.includes(after.epoch))
      for (const first of [a, b]) {
        await Promise.all(nodes.map((n) => n.kill()))
        await first.start()
        await until(async () => !(await status(first)).writable, 15000, "restart fenced")
        await (first === a ? b : a).start()
        await synchronized(a, b)
      }
      await b.kill()
      await a.kill()
      await a.start()
      const isolated = await until(
        async () => {
          const s = await status(a)
          return s.state === "WAITING_FOR_CONFIRMATION" && s
        },
        15000,
        "isolated restart"
      )
      assert(!isolated.writable)
      await a.data("mutation Confirm($input:ConfirmActiveInput!){confirmActive(input:$input){phase}}", {
        input: {
          requestId: randomUUID(),
          pairId,
          expectedEpoch: isolated.epoch,
          fencedNodeId: "2",
          confirmFenced: true,
        },
      })
      await until(async () => (await status(a)).writable, 15000, "isolated active")
      await b.start()
      await synchronized(a, b)
      if (faults) {
        await interruptedSwitch(a, b, "intent")
        await interruptedSwitch(b, a, "fence")
        await interruptedSwitch(a, b, "settled")
        await lostDuringSwitch(b, a, b, "fence")
        await lostDuringSwitch(b, a, a, "fence")
        await lostDuringSwitch(a, b, b, "intent")
        await lostDuringSwitch(b, a, b, "settled")
      }
      console.info(
        "PASS settings, emergency promotion, preserved state, both restart orders and isolated confirmation"
      )
    }
  } finally {
    await Promise.all([...open].map((c) => c.end().catch(() => {})))
    await lab.close(true)
  }
}
if (mode === "--fixture") await fixture()
else await run()
