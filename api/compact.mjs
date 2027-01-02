// Manual consolidation of files, built with --features test-controls.
// Pass "node", "cluster" or "pair" to run only that part.
import assert from "node:assert/strict"
import { execFile } from "node:child_process"
import { createHash, randomUUID } from "node:crypto"
import { mkdir, readFile, readdir, writeFile } from "node:fs/promises"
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
const packs = async (n) => (await names(n)).filter((name) => name.endsWith(".mdbbulk"))
const inventory = async (n) => (await fetch(n.admin + "/bulk?db=lab&table=history")).json()
const listed = (n, id, within) => call(n, "TableSegments", { id, within })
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
  const plan = await preview(n, history, "PACK_BULK")
  assert.deepEqual([plan.groups, plan.filesBefore, plan.filesAfter], [1, "6", "1"])
  await refused(n, "StartCompaction", { planId: "plan-1-unknown", requestId: "x" }, "REVISION_CONFLICT")
  await refused(n, "CompactionPreview", { id: history, mode: "PACK_BULK", within: "2025-13" }, "22023")
  assert.equal((await packs(n)).length, 0)

  // Queries and writes finish while a slow job works, also on the same files.
  await n.control("slow-compact")
  const request = randomUUID()
  const job = await begin(n, plan, request)
  assert.equal(job.state, "RUNNING")
  assert.equal((await begin(n, plan, request)).id, job.id)
  const other = await preview(n, live, "MERGE_CHECKPOINTS")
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
  const packed = await ended(n, job)
  assert.deepEqual([packed.state, packed.filesBefore, packed.filesAfter], ["SUCCEEDED", "6", "1"])
  await removed(n, packed)
  console.info("PASS one pack with progress, concurrent queries and writes, a retry and a busy node")

  // Uploads keep their names, bytes, versions and closed ranges.
  assert.deepEqual((await inventory(n)).runs, runs)
  const page = await listed(n, history)
  assert.deepEqual([page.totalCount, page.storageFileCount], ["6", "1"])
  const [pack] = await packs(n)
  const disk = await names(n)
  for (const { fileName, sizeBytes } of page.items) {
    assert(!disk.includes(fileName))
    const r = await fetch(`${n.admin}/tables/${encodeURIComponent(history)}/files/${fileName}`)
    const data = Buffer.from(await r.arrayBuffer())
    assert.equal(data.length, Number(sizeBytes))
    assert.equal(createHash("sha256").update(data).digest("hex") + ".parquet", fileName)
    assert(files.some((f) => f.equals(data)))
  }
  for (const file of files) assert.equal(await upload(n, file), 0)
  await assert.rejects(query(n, "INSERT INTO history VALUES ('2025-01-01T00:05:00Z','t1',1)"))
  assert.deepEqual(await facts(n), before)
  await n.persist()
  await n.kill()
  await n.start()
  await until(async () => (await n.status()).ready, 30000, "restart")
  assert.deepEqual(await facts(n), before)
  assert.deepEqual(await packs(n), [pack])
  // The repeated uploads have no use, also after a restart.
  await until(
    async () => !(await names(n)).some((f) => page.items.some((i) => i.fileName === f)),
    15000,
    "cleanup"
  )
  await refused(n, "StartCompaction", { planId: other.id, requestId: randomUUID() }, "REVISION_CONFLICT")
  console.info("PASS identity of packed uploads, downloads, closed ranges and a restart")

  // A cancelled job keeps the finished days. Each crash leaves a valid state.
  const replaced = (await listed(n, live)).items.map((f) => f.fileName)
  await n.control("slow-compact")
  const merge = await begin(n, await preview(n, live, "MERGE_CHECKPOINTS", "2025-01"))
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
    const plan = await preview(n, live, "MERGE_CHECKPOINTS", day(i))
    assert.equal(plan.groups, 1)
    await n.control(crash)
    await begin(n, plan).catch(() => {})
    await restarted(n)
    assert.deepEqual(await facts(n), before, crash)
    const now = (await listed(n, live, day(i))).totalCount
    assert.equal(now, i === 2 ? "1" : files, crash)
    if (i < 2) await combine(n, live, "MERGE_CHECKPOINTS", day(i))
    assert.equal((await listed(n, live, day(i))).totalCount, "1")
  }
  assert.deepEqual(await facts(n), before)
  const kept = new Set((await listed(n, live)).items.map((f) => f.fileName))
  const old = replaced.filter((f) => !kept.has(f))
  assert(old.length >= 9)
  await until(async () => !(await names(n)).some((f) => old.includes(f)), 15000, "removed inputs")
  assert((await packs(n)).includes(pack))
  console.info("PASS cancellation, three crash points and cleanup after each")

  // A backup has the original uploads and restores without packs.
  const r = await fetch(n.admin + "/cluster/backup", { method: "POST" })
  assert.equal(r.status, 200)
  const backup = join(lab.dir, "backup.mdbpack")
  await writeFile(backup, Buffer.from(await r.arrayBuffer()))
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
    assert.equal((await packs(copy)).length, 0)
    assert.equal((await listed(copy, history)).storageFileCount, "6")
  } finally {
    await target.close()
  }
  console.info("PASS backup and restore of packed uploads")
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
  await combine(follower, history, "PACK_BULK")
  const merged = await combine(follower, live, "MERGE_CHECKPOINTS")
  assert.equal(merged.ownerNodeId, String(follower.id))
  for (const n of lab.nodes) {
    const jobs = await call(n, "CompactionJobs", { id: live })
    assert.deepEqual(
      jobs.map((j) => j.id),
      [merged.id]
    )
    assert.equal((await packs(n)).length, n === follower ? 1 : 0)
    assert.deepEqual(await facts(n), before)
  }
  await same()
  console.info("PASS one follower combines files, equal contents on all nodes")

  // The node with the pack becomes the source of a snapshot.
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
  assert.equal((await packs(follower)).length, 1)
  await combine(lagging, history, "PACK_BULK")
  await same()
  console.info("PASS a node with a pack brings another one up to date")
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
      await combine(n, history, "PACK_BULK")
      await combine(n, live, "MERGE_CHECKPOINTS")
      assert.equal((await packs(n)).length, 1)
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

const parts = {
  node: () => testLab(single, { size: 1 }),
  cluster: () => testLab(cluster, { settings: { checkpoint_interval: 8, retained_logs: 1 } }),
  pair,
}
assert(!part || Object.hasOwn(parts, part), "Choose " + Object.keys(parts).join(", "))
for (const [name, run] of Object.entries(parts)) if (!part || part === name) await run()
