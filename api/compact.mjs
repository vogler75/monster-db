// Manual consolidation of files, built with --features test-controls.
// Pass "node", "cluster" or "pair" to run only that part.
import assert from "node:assert/strict"
import { execFile } from "node:child_process"
import { createHash, randomUUID } from "node:crypto"
import { mkdir, readFile, readdir, utimes, writeFile } from "node:fs/promises"
import { join } from "node:path"
import { promisify } from "node:util"
import { parse, print, separateOperations } from "graphql"
import { Lab, binary, testLab, until } from "./lab.mjs"
import { nodeYaml } from "./node-config.mjs"

const part = process.argv[2]
const catalog = separateOperations(
  parse(await readFile(new URL("examples/dashboard.graphql", import.meta.url), "utf8"))
)
const call = async (n, name, variables) =>
  Object.values(await n.data(print(catalog[name]), variables, name))[0]
async function refused(n, name, variables, code) {
  const answer = await n.graphql(print(catalog[name]), variables, name)
  assert.equal(answer.errors?.[0]?.extensions?.code, code, JSON.stringify(answer))
}
const query = async (n, sql) => {
  const c = await n.pg()
  try {
    return (await c.query(sql)).rows
  } finally {
    await c.end()
  }
}
const epoch = 1735689600
const DAY = 86400
const names = async (n) => (await readdir(join(n.dir, "data", "tables"))).sort()
const inventory = async (n) => (await fetch(n.admin + "/bulk?db=lab&table=history")).json()
const listed = (n, id, within) => call(n, "TableSegments", { id, within })
const count = async (n, id) => Number((await listed(n, id)).totalCount)
const tableId = async (n, name) =>
  (await n.data('{tables(databaseId:"db-lab",first:100){items{id name}}}')).tables.items.find(
    (t) => t.name === name
  ).id
const preview = (n, id, mode, within) => call(n, "CompactionPreview", { id, mode, within })
const begin = (n, plan, requestId = randomUUID()) =>
  call(n, "StartCompaction", { planId: plan.id, requestId })
const ended = (n, job) =>
  until(
    async () => {
      const latest = await call(n, "CompactionStatus", { id: job.id })
      return latest.state !== "RUNNING" && latest
    },
    30000,
    "compaction"
  )
async function combine(n, id, mode, within) {
  const job = await ended(n, await begin(n, await preview(n, id, mode, within)))
  assert.equal(job.state, "SUCCEEDED", JSON.stringify(job.issue))
  return job
}
const removed = (n, job) =>
  until(
    async () => (await call(n, "CompactionStatus", { id: job.id })).filesAwaitingRemoval === "0",
    15000,
    "removal of replaced files"
  )
/** Checkpoint files for some days, and one upload per hour for `history`. */
async function load(n, days = 3, uploads = 6) {
  await query(
    n,
    "CREATE TIMESERIES TABLE live (time TIMESTAMPTZ NOT NULL, k TEXT NOT NULL, v FLOAT8) TIME time TAGS (k)"
  )
  await query(
    n,
    "CREATE TIMESERIES TABLE history (time TIMESTAMPTZ NOT NULL, k TEXT NOT NULL, v FLOAT8) TIME time TAGS (k)"
  )
  for (let i = 0; i < 4; i++) {
    const lines = Array.from({ length: days * 300 }, (_, j) => {
      const at = epoch + (j % days) * DAY + (j % 7) * 3600 + j + i * 100
      return `live,k=t${j % 5} v=${i * 1000 + j} ${at}`
    })
    await n.lp(lines.join("\n"))
    const { applied_index: index } = await n.status()
    for (const node of n.lab.live()) {
      await until(async () => (await node.status()).applied_index >= index, 10000, "applied rows")
      await node.persist()
    }
  }
  const id = await tableId(n, "live")
  const files = []
  for (let hour = 0; hour < uploads; hour++) {
    const at = (h) => new Date((epoch + h * 3600) * 1000).toISOString()
    const input = { tableId: id, from: at(hour), to: at(hour + 1), requestId: randomUUID() }
    let job = await call(n, "ExportRange", { input })
    job = await until(
      async () => {
        const latest = await call(n, "ExportStatus", { id: job.id })
        return latest.state !== "RUNNING" && latest
      },
      20000,
      "export"
    )
    assert.equal(job.state, "SUCCEEDED", JSON.stringify(job.issue))
    files.push(await readFile(job.path))
    assert((await upload(n, files.at(-1))) > 0)
  }
  await n.persist()
  return { live: id, history: await tableId(n, "history"), files }
}
async function upload(n, body) {
  const r = await fetch(n.admin + "/bulk?db=lab&table=history", { method: "POST", body })
  const text = await r.text()
  assert.equal(r.status, 200, text)
  return JSON.parse(text).affected
}
const facts = (n) =>
  Promise.all(
    ["live", "history"].flatMap((t) => [
      query(
        n,
        `SELECT k,count(*)::int AS n,sum(v) AS s,min(time) AS a,max(time) AS b FROM ${t} GROUP BY k ORDER BY k`
      ),
      query(n, `SELECT time,v FROM ${t} WHERE k='t2' ORDER BY time DESC LIMIT 5`),
      query(n, `SELECT count(*)::int AS n FROM ${t} WHERE time < '2025-01-01T03:00:00Z'`),
    ])
  )
async function restarted(n) {
  await n.done
  n.child = null
  await n.start()
  await until(async () => (await n.status()).ready, 30000, "restart")
}

async function single(lab, n) {
  const { live, history, files } = await load(n)
  const before = await facts(n)
  const runs = (await inventory(n)).runs

  // Nothing changes before the start, and only a valid plan starts.
  const plan = await preview(n, history, "MERGE_BULK")
  assert.deepEqual([plan.groups, plan.filesBefore, plan.filesAfter], [1, "6", "1"])
  await refused(n, "StartCompaction", { planId: "plan-1-unknown", requestId: "x" }, "REVISION_CONFLICT")
  await refused(n, "CompactionPreview", { id: history, mode: "MERGE_BULK", within: "2025-13" }, "22023")
  const sized = (mode, options) => ({ id: history, mode, ...options })
  for (const wrong of [
    sized("MERGE_BULK", { maxFileBytes: "1000" }),
    sized("MERGE_BULK", { maxFileBytes: String(2 ** 30) }),
    sized("MERGE_LIVE", { maxFileBytes: String(2 ** 26) }),
    sized("MERGE_LIVE", { filePeriod: "DAY" }),
  ])
    await refused(n, "CompactionPreview", wrong, "22023")
  const yearly = sized("MERGE_BULK", { maxFileBytes: String(2 ** 29), filePeriod: "YEAR" })
  assert.equal((await call(n, "CompactionPreview", yearly)).groups, 1)
  assert.equal(await count(n, history), 6)
  const originals = (await listed(n, history)).items.map((f) => f.fileName)

  // Queries and writes finish while a slow job works, also on the same files.
  await n.control("slow-compact")
  const request = randomUUID()
  const job = await begin(n, plan, request)
  assert.equal(job.state, "RUNNING")
  assert.equal((await begin(n, plan, request)).id, job.id)
  const other = await preview(n, live, "MERGE_LIVE")
  await refused(n, "StartCompaction", { planId: other.id, requestId: randomUUID() }, "BUSY")
  const started = Date.now()
  await n.lp(`live,k=t0 v=0 ${epoch}`)
  assert.deepEqual((await facts(n))[3], before[3])
  const elapsed = Date.now() - started
  const during = await call(n, "CompactionStatus", { id: job.id })
  assert.equal(during.state, "RUNNING", "the job outlasts a write and several queries in " + elapsed + " ms")
  const seen = new Set()
  await until(
    async () => {
      const latest = await call(n, "CompactionStatus", { id: job.id })
      if (latest.state === "RUNNING") seen.add(latest.processedBytes)
      return latest.state !== "RUNNING"
    },
    30000,
    "slow job"
  )
  assert(seen.size > 2, "progress: " + [...seen])
  await n.control("fast-compact")
  const merged = await ended(n, job)
  assert.deepEqual([merged.state, merged.filesBefore, merged.filesAfter], ["SUCCEEDED", "6", "1"])
  await removed(n, merged)
  console.info(
    "PASS one file from six uploads with progress, concurrent queries and writes, a retry and a busy node"
  )

  // The table still knows every upload, but has one ordinary Parquet file.
  assert.deepEqual((await inventory(n)).runs, runs)
  const page = await listed(n, history)
  const rows = runs.reduce((sum, r) => sum + r.segment.rows, 0)
  assert.deepEqual([page.totalCount, page.totalRows], ["1", String(rows)])
  const [{ fileName }] = page.items
  const disk = await names(n)
  assert(disk.includes(fileName) && !disk.some((f) => originals.includes(f)))
  const r = await fetch(`${n.admin}/tables/${encodeURIComponent(history)}/files/${fileName}`)
  const data = Buffer.from(await r.arrayBuffer())
  assert.equal(data.subarray(0, 4).toString() + data.subarray(-4).toString(), "PAR1PAR1")
  assert.equal(createHash("sha256").update(data).digest("hex") + ".parquet", fileName)
  for (const file of files) assert.equal(await upload(n, file), 0)
  await assert.rejects(query(n, "INSERT INTO history VALUES ('2025-01-01T00:05:00Z','t1',1)"))
  assert.deepEqual(await facts(n), before)
  await n.persist()
  await n.kill()
  await n.start()
  await until(async () => (await n.status()).ready, 30000, "restart")
  assert.deepEqual(await facts(n), before)
  assert.equal((await listed(n, history)).items[0].fileName, fileName)
  // The repeated uploads have no use, also after a restart.
  await until(async () => !(await names(n)).some((f) => originals.includes(f)), 15000, "cleanup")
  await refused(n, "StartCompaction", { planId: other.id, requestId: randomUUID() }, "REVISION_CONFLICT")
  console.info("PASS identity of merged uploads, download, closed ranges and a restart")

  // A cancelled job keeps the finished days. Each crash leaves a valid state.
  const replaced = (await listed(n, live)).items.map((f) => f.fileName)
  await n.control("slow-compact")
  const merge = await begin(n, await preview(n, live, "MERGE_LIVE", "2025-01"))
  assert.equal(merge.totalGroups, 3)
  await call(n, "CancelCompaction", { id: merge.id })
  const stopped = await ended(n, merge)
  assert.equal(stopped.state, "CANCELLED")
  assert(stopped.publishedGroups < 3)
  await n.control("fast-compact")
  const day = (i) => new Date((epoch + i * DAY) * 1000).toISOString().slice(0, 10)
  for (const [i, crash] of [
    "crash-after-compact",
    "crash-before-manifest",
    "crash-after-manifest",
  ].entries()) {
    // The same value again adds a file without another result.
    await n.lp(`live,k=t${i} v=${i} ${epoch + i * DAY + i * 3600 + i}`)
    await n.persist()
    const files = (await listed(n, live, day(i))).totalCount
    const plan = await preview(n, live, "MERGE_LIVE", day(i))
    assert.equal(plan.groups, 1)
    await n.control(crash)
    await begin(n, plan).catch(() => {})
    await restarted(n)
    assert.deepEqual(await facts(n), before, crash)
    const now = (await listed(n, live, day(i))).totalCount
    assert.equal(now, i === 2 ? "1" : files, crash)
    if (i < 2) await combine(n, live, "MERGE_LIVE", day(i))
    assert.equal((await listed(n, live, day(i))).totalCount, "1")
  }
  assert.deepEqual(await facts(n), before)
  const kept = new Set((await listed(n, live)).items.map((f) => f.fileName))
  const old = replaced.filter((f) => !kept.has(f))
  assert(old.length >= 9)
  await until(async () => !(await names(n)).some((f) => old.includes(f)), 15000, "removed inputs")
  assert((await names(n)).includes(fileName))
  console.info("PASS cancellation, three crash points and cleanup after each")

  // A backup has the merged files and still knows every upload.
  const answer = await fetch(n.admin + "/cluster/backup", { method: "POST" })
  assert.equal(answer.status, 200)
  const backup = join(lab.dir, "backup.mdbpack")
  await writeFile(backup, Buffer.from(await answer.arrayBuffer()))
  const cli = (...args) => promisify(execFile)(binary, args, { windowsHide: true, timeout: 60000 })
  assert(JSON.parse((await cli("verify", "--backup", backup)).stdout).verified)
  const target = await Lab.create({ size: 1 })
  try {
    const [copy] = target.nodes
    await mkdir(copy.dir, { recursive: true })
    const config = join(copy.dir, "node.yaml")
    await writeFile(config, nodeYaml(copy.config))
    await cli("restore", "--config", config, "--backup", backup)
    await copy.start()
    await target.ready()
    assert.deepEqual(await facts(copy), before)
    assert.deepEqual((await inventory(copy)).runs, runs)
    assert.equal(await count(copy, history), 1)
    for (const file of files) assert.equal(await upload(copy, file), 0)
  } finally {
    await target.close()
  }
  console.info("PASS backup and restore of merged uploads")
}

async function cluster(lab, leader) {
  const { live, history } = await load(leader, 2, 3)
  const before = await facts(leader)
  const [follower, lagging] = lab.nodes.filter((n) => n !== leader)
  const same = async () => {
    const prints = await until(
      async () => {
        const all = await Promise.all(lab.live().map((n) => n.control("fingerprint")))
        return all.every((p) => p.index === all[0].index) && all
      },
      20000,
      "one index"
    )
    assert.equal(new Set(prints.map((p) => p.hash)).size, 1)
  }
  await until(async () => (await inventory(follower)).runs.length === 3, 20000, "uploads")
  await Promise.all(lab.nodes.map((n) => n.persist()))
  // The job belongs to one node. Every node can observe it.
  await combine(follower, history, "MERGE_BULK")
  const merged = await combine(follower, live, "MERGE_LIVE")
  assert.equal(merged.ownerNodeId, String(follower.id))
  for (const n of lab.nodes) {
    const jobs = await call(n, "CompactionJobs", { id: live })
    assert.deepEqual(
      jobs.map((j) => j.id),
      [merged.id]
    )
    assert.equal(await count(n, history), n === follower ? 1 : 3)
    assert.deepEqual(await facts(n), before)
  }
  await same()
  console.info("PASS one follower combines files, equal contents on all nodes")

  // The node with the merged file becomes the source of a snapshot.
  await lagging.kill()
  await call(leader, "TransferLeadership", {
    input: {
      clusterId: leader.config.cluster_id,
      expectedLeaderId: String(leader.id),
      targetNodeId: String(follower.id),
    },
  })
  await until(async () => (await follower.status()).leader_id === follower.id, 20000, "new leader")
  for (let i = 0; i < 60; i++) await follower.lp(`other,k=x v=${i} ${epoch + i}`)
  await follower.persist()
  await until(async () => (await follower.status()).checkpoint_index > 0, 5000, "checkpoint")
  await lagging.start()
  await lab.ready()
  assert.deepEqual(await facts(lagging), before)
  await same()
  // It has the files of its source now. The other one still has its own.
  assert.deepEqual([await count(lagging, history), await count(leader, history)], [1, 3])
  await combine(leader, history, "MERGE_BULK")
  await same()
  console.info("PASS a node with a merged file brings another one up to date")
}

// Both nodes of a pair have files of their own, also the one that is read-only.
async function pair() {
  const lab = await Lab.create({
    size: 2,
    settings: { profile: "local-pair", pair: { ack_timeout_ms: 2000 } },
  })
  let success = false
  try {
    const [active, passive] = lab.nodes
    await active.start(true)
    await passive.start()
    await until(async () => (await active.status()).ready && (await passive.status()).ready, 30000, "pair")
    const { live, history } = await load(active, 2, 3)
    const before = await facts(active)
    await until(async () => (await inventory(passive)).runs.length === 3, 20000, "uploads")
    await passive.persist()
    for (const n of [passive, active]) {
      await combine(n, history, "MERGE_BULK")
      await combine(n, live, "MERGE_LIVE")
      assert.equal(await count(n, history), 1)
      assert.deepEqual(await facts(n), before)
    }
    await active.lp(`live,k=t1 v=5 ${epoch + 5}`)
    await until(
      async () => (await passive.status()).applied_index >= (await active.status()).applied_index,
      10000,
      "replicated write"
    )
    assert.deepEqual(await facts(passive), await facts(active))
    success = true
    console.info("PASS both nodes of a pair combine their files")
  } finally {
    await lab.close(!success)
  }
}

// Slices of a past day, a checkpoint file beside them and points that arrive later.
async function slices(lab, n) {
  await query(
    n,
    "CREATE TIMESERIES TABLE live (time TIMESTAMPTZ NOT NULL, k TEXT NOT NULL, v FLOAT8) TIME time TAGS (k)"
  )
  const live = await tableId(n, "live")
  const sources = async () => {
    const found = {}
    for (const f of (await listed(n, live)).items) found[f.source] = (found[f.source] || 0) + 1
    return found
  }
  for (const minute of [0, 1, 2]) {
    const lines = Array.from(
      { length: 5000 },
      (_, i) => `live,k=t${i % 100} v=${i} ${epoch + minute * 60 + Math.floor(i / 100)}`
    )
    await n.lp(lines.join("\n"))
    const rows = (minute + 1) * 5000
    await until(async () => (await n.control("footprint")).slicedRows >= rows, 30000, "slice")
  }
  await n.lp(`live,k=t1 v=1 ${epoch + 600}`)
  await n.persist()
  const old = await names(n)
  assert((await sources()).slice >= 3 && (await sources()).checkpoint === 1, JSON.stringify(await sources()))
  const total = async () => (await query(n, "SELECT count(*)::int AS n, sum(v) AS s FROM live"))[0]
  const before = await total()

  // A crash before the checkpoint leaves the old files in use.
  await n.control("crash-after-compact")
  await begin(n, await preview(n, live, "MERGE_LIVE")).catch(() => {})
  await restarted(n)
  assert.deepEqual(await total(), before)
  assert((await sources()).slice >= 3)

  await n.control("slow-compact")
  const job = await begin(n, await preview(n, live, "MERGE_LIVE", "2025-01"))
  await n.lp(`live,k=t1 v=1000 ${epoch + 660}\nlive,k=t1 v=8 ${epoch}`)
  const changed = await total()
  assert.equal(changed.n, before.n + 1)
  await n.control("fast-compact")
  const done = await ended(n, job)
  assert.deepEqual([done.state, done.filesAfter, done.changedGroups], ["SUCCEEDED", "1", 0])
  await removed(n, done)
  assert.equal((await sources()).slice, 1)
  assert.deepEqual(await total(), changed)
  await combine(n, live, "MERGE_LIVE")
  assert.deepEqual(await sources(), { slice: 1 })
  await removed(n, done)
  assert(!(await names(n)).some((f) => old.includes(f)))
  await n.kill()
  await restarted(n)
  assert.deepEqual(await sources(), { slice: 1 })
  assert.deepEqual(await total(), changed)
  const again = await preview(n, live, "MERGE_LIVE")
  assert.deepEqual([again.groups, again.skipped[0].reason], [0, "SINGLE"])
  console.info("PASS slices and checkpoint files of a day become one slice, with later points and a crash")

  // The current day too, while it still receives values.
  await query(
    n,
    "CREATE TIMESERIES TABLE today (time TIMESTAMPTZ NOT NULL, k TEXT NOT NULL, v FLOAT8) TIME time TAGS (k)"
  )
  const today = await tableId(n, "today")
  const start = Math.floor(Date.now() / 86400000) * 86400
  for (let i = 0; i < 4; i++) {
    await n.lp(`today,k=a v=${i} ${start + i}\ntoday,k=b v=${i} ${start + i}`)
    await n.persist()
  }
  const open = await preview(n, today, "MERGE_LIVE")
  assert.deepEqual([open.filesBefore, open.filesAfter, open.skipped], ["4", "1", []])
  await n.control("slow-compact")
  const current = await begin(n, open)
  await n.lp(`today,k=a v=100 ${start}\ntoday,k=a v=7 ${start + 60}`)
  await n.control("fast-compact")
  assert.equal((await ended(n, current)).state, "SUCCEEDED")
  await n.lp(`today,k=b v=50 ${start + 1}\ntoday,k=b v=7 ${start + 61}`)
  await n.persist()
  const sum = () => query(n, "SELECT count(*)::int AS n, sum(v) AS s FROM today")
  const expected = [{ n: 10, s: 2 * 6 + 100 + 7 + 50 - 1 + 7 }]
  assert.deepEqual(await sum(), expected)
  assert((await listed(n, today)).items.some((f) => f.source === "slice" && Number(f.rowCount) >= 8))
  await combine(n, today, "MERGE_LIVE")
  assert.equal((await listed(n, today)).totalCount, "1")
  assert.deepEqual(await sum(), expected)
  console.info("PASS the current day becomes one slice and still receives values")
}

// Finished days of a table with merge_period = 'month', on three nodes.
async function months(lab, leader) {
  const create = (name, options) =>
    query(
      leader,
      `CREATE TIMESERIES TABLE ${name} (time TIMESTAMPTZ NOT NULL, k TEXT NOT NULL, v FLOAT8) TIME time TAGS (k) ${options}`
    )
  await create("live", "WITH (merge_period = 'month')")
  await assert.rejects(create("wrong", "WITH (merge_period = 'week')"), /merge_period/)
  // Tables that merge by day, at once and after ten years.
  await create("daily", "")
  await create("waits", "WITH (merge_after = '3650 days')")
  const live = await tableId(leader, "live")
  const [daily, waits] = [await tableId(leader, "daily"), await tableId(leader, "waits")]
  const point = (d, i, v) => `live,k=t${i % 5} v=${v} ${epoch + d * DAY + i * 60}`
  // 20 days of January and 5 of February, in two files each.
  const days = [...Array(20).keys(), ...Array.from({ length: 5 }, (_, i) => 31 + i)]
  for (const part of [0, 1]) {
    await leader.lp(
      days.flatMap((d) => Array.from({ length: 40 }, (_, i) => point(d, 2 * i + part, i))).join("\n")
    )
    const other = (name) =>
      [0, 1, 2].flatMap((d) =>
        Array.from({ length: 5 }, (_, i) => `${name},k=a v=${i} ${epoch + d * DAY + 2 * i + part}`)
      )
    await leader.lp([...other("daily"), ...other("waits")].join("\n"))
    await settled()
    await Promise.all(lab.nodes.map((n) => n.persist()))
  }
  async function settled() {
    const states = await Promise.all(lab.live().map((n) => n.status()))
    const index = Math.max(...states.map((s) => s.applied_index))
    for (const n of lab.live())
      await until(async () => (await n.status()).applied_index >= index, 20000, "replication")
  }
  const all = async (n) => [
    await query(n, "SELECT k,count(*)::int AS n,sum(v) AS s FROM live GROUP BY k ORDER BY k"),
    await query(n, "SELECT count(*)::int AS n FROM live WHERE time >= '2025-01-05' AND time < '2025-01-06'"),
    await query(n, "SELECT time,v FROM live WHERE k='t2' ORDER BY time DESC LIMIT 5"),
  ]
  // Files of a past day count as finished after an hour. Make them older.
  const age = async (hours) => {
    await Promise.all(lab.nodes.map((n) => n.kill()))
    const then = new Date(Date.now() - hours * 3600000)
    for (const n of lab.nodes) {
      const dir = join(n.dir, "data", "tables")
      for (const f of await readdir(dir)) await utimes(join(dir, f), then, then)
    }
    await Promise.all(lab.nodes.map((n) => n.start()))
    await lab.ready()
  }
  const merged = (n) =>
    until(
      async () => {
        const { items } = await listed(n, live)
        return items.length === 2 && items.every((f) => f.source === "slice") && items
      },
      60000,
      "files for two months"
    )
  const automatic = (n, id) => call(n, "AutomaticMerge", { id })
  const sources = async (n, id) => {
    const { items } = await listed(n, id)
    return items.map((f) => f.source).sort()
  }
  let before = await all(leader)
  const crashed = lab.nodes.find((n) => n !== leader)
  assert.equal(Number((await listed(crashed, live)).totalCount), 50)
  await age(2)
  for (const n of lab.nodes) {
    const items = await merged(n)
    assert.deepEqual(items.map((f) => Number(f.rowCount)).sort(), [1600, 400])
    assert.deepEqual(await all(n), before)
  }
  const hashes = async () => {
    await settled()
    const prints = await Promise.all(lab.nodes.map((n) => n.control("fingerprint")))
    if (prints.every((p) => p.index === prints[0].index))
      assert.equal(new Set(prints.map((p) => p.hash)).size, 1)
  }
  await hashes()
  const others = await query(leader, "SELECT count(*)::int AS n,sum(v) AS s FROM daily")
  assert.equal(others[0].n, 30)
  for (const n of lab.nodes) {
    await until(async () => (await listed(n, daily)).totalCount === "3", 30000, "one file per day")
    assert.deepEqual(await sources(n, daily), ["slice", "slice", "slice"])
    assert.deepEqual(await sources(n, waits), Array(6).fill("checkpoint"))
    assert.deepEqual(await query(n, "SELECT count(*)::int AS n,sum(v) AS s FROM daily"), others)
    assert.deepEqual(await query(n, "SELECT count(*)::int AS n,sum(v) AS s FROM waits"), others)
  }
  for (const n of lab.nodes) {
    const done = await until(
      async () => {
        const found = await automatic(n, daily)
        return !found.waitingForCheckpoint && !found.dueDays && found.last && found
      },
      20000,
      "end of the automatic merge"
    )
    assert.equal(done.nodeId, String(n.id))
    assert.deepEqual([done.running, done.nextPeriod, done.nextAt], [null, null, null])
    assert.match(done.last.period, /^2025-01-0[123]$/)
    assert.deepEqual([done.last.filesBefore, done.last.filesAfter, done.last.rowCount], ["2", "1", "10"])
    // Ten years after the first day.
    const held = await automatic(n, waits)
    assert.deepEqual([held.last, held.dueDays, held.nextPeriod], [null, 0, "2025-01-01"])
    assert.equal(held.nextAt, new Date((epoch + 3651 * DAY) * 1000).toISOString().replace(".000", ""))
  }
  console.info("PASS finished days become one slice each, and a table can wait longer")
  console.info("PASS 25 finished days become one file for each of two months on every node")

  // A late value has a file of its own until its day has been quiet. One node
  // stops when it has written the day again.
  await leader.lp(point(4, 1, 1000) + "\n" + point(4, 1001, 7))
  await settled()
  await Promise.all(lab.nodes.map((n) => n.persist()))
  before = await all(crashed)
  assert.equal(Number((await listed(crashed, live)).totalCount), 3)
  await Promise.all(lab.nodes.map((n) => n.kill()))
  const then = new Date(Date.now() - 30 * 3600000)
  for (const n of lab.nodes) {
    const dir = join(n.dir, "data", "tables")
    for (const f of await readdir(dir)) await utimes(join(dir, f), then, then)
  }
  await Promise.all(lab.nodes.map((n) => n.start()))
  // The merge starts up to a second after the node is ready.
  await until(
    () =>
      crashed.control("crash-slice-merge").then(
        () => true,
        () => false
      ),
    20000,
    "crash point"
  )
  await until(() => crashed.child.exitCode != null, 20000, "crash while merging")
  await restarted(crashed)
  await lab.ready()
  for (const n of lab.nodes) {
    const items = await merged(n)
    assert.equal(
      items.map((f) => Number(f.rowCount)).reduce((a, b) => a + b),
      2001
    )
    assert.deepEqual(await all(n), before)
  }
  await hashes()
  const files = await names(crashed)
  await until(async () => (await names(crashed)).length <= files.length, 5000, "cleanup")
  console.info("PASS a late value joins the file of its month, also after a crash")

  // A node that was away for too long gets the files of the leader.
  const source = await until(
    async () => {
      const id = (await lab.nodes[0].status()).leader_id
      return lab.nodes.find((n) => n.id === id)
    },
    20000,
    "leader"
  )
  const lagging = lab.nodes.find((n) => n !== source)
  await lagging.kill()
  for (let i = 0; i < 60; i++) await source.lp(`other,k=x v=${i} ${epoch + i}`)
  await source.persist()
  await lagging.start()
  await lab.ready()
  await settled()
  assert.deepEqual(await all(lagging), before)
  const fileNames = async (n) => (await listed(n, live)).items.map((f) => f.fileName).sort()
  assert.deepEqual(await fileNames(lagging), await fileNames(source))
  await hashes()
  console.info("PASS a node that catches up gets the files for a month")

  // Another reader sees ordinary Parquet files.
  const [file] = (await merged(leader)).filter((f) => Number(f.rowCount) > 400)
  const script =
    "import sys,pyarrow.parquet as p; t=p.read_table(sys.argv[1]); print(t.num_rows, len(set(zip(t['k'].to_pylist(), t['time'].cast('int64').to_pylist()))), sum(t['v'].to_pylist()))"
  const found = await promisify(execFile)(
    process.env.MDB_PYTHON || "python",
    ["-c", script, join(leader.dir, "data", "tables", file.fileName)],
    { windowsHide: true }
  ).catch((e) => ({ problem: String(e.stderr || e) }))
  if (/No module named|ENOENT/.test(found.problem)) console.info("SKIP PyArrow is not installed")
  else {
    const [january] = await query(
      leader,
      "SELECT count(*)::int AS n, sum(v) AS s FROM live WHERE time < '2025-02-01'"
    )
    const [rows, keys, sum] = (found.stdout || "").trim().split(" ").map(Number)
    assert.deepEqual([rows, keys, sum], [january.n, january.n, january.s], found.problem)
    console.info("PASS PyArrow reads the same rows from a file for a month")
  }

  const answer = await fetch(leader.admin + "/cluster/backup", { method: "POST" })
  assert.equal(answer.status, 200)
  const backup = join(lab.dir, "months.mdbpack")
  await writeFile(backup, Buffer.from(await answer.arrayBuffer()))
  const cli = (...args) => promisify(execFile)(binary, args, { windowsHide: true, timeout: 60000 })
  assert(JSON.parse((await cli("verify", "--backup", backup)).stdout).verified)
  const target = await Lab.create({ size: 1 })
  try {
    const [copy] = target.nodes
    await mkdir(copy.dir, { recursive: true })
    const config = join(copy.dir, "node.yaml")
    await writeFile(config, nodeYaml(copy.config))
    await cli("restore", "--config", config, "--backup", backup)
    await copy.start()
    await target.ready()
    assert.deepEqual(await all(copy), before)
    assert.equal(Number((await listed(copy, live)).totalCount), 2)
  } finally {
    await target.close()
  }
  console.info("PASS backup and restore of files for a month")
}

const parts = {
  node: () => testLab(single, { size: 1 }),
  cluster: () => testLab(cluster, { settings: { checkpoint_interval: 8, retained_logs: 1 } }),
  pair,
  months: () => testLab(months, { settings: { checkpoint_interval: 8, retained_logs: 1 } }),
  slices: () => testLab(slices, { size: 1, settings: { index_memory_bytes: 1 << 20 } }),
}
assert(!part || Object.hasOwn(parts, part), "Choose " + Object.keys(parts).join(", "))
for (const [name, run] of Object.entries(parts)) if (!part || part === name) await run()
