// A bounded replay of a real SCADA signal at new timestamps. Keep only the
// sample, one request per writer, and summary counters in the test client.
import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { readdir, stat } from "node:fs/promises"
import { join } from "node:path"
import { setTimeout as delay } from "node:timers/promises"
import { until } from "./lab.mjs"

const rounded = (n) => Number(n.toFixed(2))
const rate = (count, ms) => Math.floor((count * 1000) / ms)
const p95 = (samples) =>
  rounded([...samples].sort((a, b) => a - b)[Math.min(samples.length - 1, Math.floor(samples.length * 0.95))])
const started = () => performance.now()
async function samples(c, large) {
  if (!large) return [10, 20, 30, 40, 50]
  const r = await c.query({
    text: 'SELECT * FROM "PV.Calc.FlowWatt" ORDER BY time DESC LIMIT 256',
    rowMode: "array",
  })
  assert.equal(r.rows.length, 256)
  const value = r.fields.findIndex(
    (f) => [20, 21, 23, 700, 701, 1700].includes(f.dataTypeID) && f.name !== "occurrence"
  )
  assert(
    value >= 0,
    "expected numeric SCADA value column: " + JSON.stringify(r.fields.map((f) => [f.name, f.dataTypeID]))
  )
  const values = r.rows
    .map((row) => row[value])
    .filter((v) => v != null)
    .map(Number)
    .filter(Number.isFinite)
  assert(values.length > 0)
  return values
}

// Independent verification. A parallel floating-point aggregate may sum in
// different orders. Always compare *every* replayed sample and time exactly
// with the source, using bounded result pages, on both writers.
async function checkReplay(c, tag, expected, sample) {
  const page = 4000
  const base = 1767225600000
  for (let offset = 0; offset < expected; offset += page) {
    const last = Math.min(offset + page, expected)
    const iso = (i) => new Date(base + i * 1000).toISOString()
    const text =
      "SELECT time,watts FROM aa_power WHERE tag=$1 AND time>='" +
      iso(offset) +
      "' AND time<'" +
      iso(last) +
      "' ORDER BY time"
    const result = await c.query({ text, values: [tag], rowMode: "array" })
    assert.equal(result.rows.length, last - offset)
    for (let i = 0; i < result.rows.length; i++) {
      const [time, value] = result.rows[i]
      assert.equal(new Date(time).getTime(), base + (offset + i) * 1000)
      assert.equal(value, sample[(offset + i) % sample.length])
    }
  }
}
export async function verifyReplays(c) {
  const sample = await samples(c, true)
  const streams = (
    await c.query(
      "SELECT tag,count(*) n FROM aa_power WHERE tag LIKE 'perf%' OR tag LIKE 'live%' GROUP BY tag ORDER BY tag"
    )
  ).rows
  assert(streams.length >= 2)
  for (const stream of streams) {
    assert.equal(Number(stream.n), stream.tag.startsWith("live") ? 132000 : 120000)
    await checkReplay(c, stream.tag, Number(stream.n), sample)
  }
  console.info("PASS exact SCADA values and timestamps across", streams.length, "replayed signals")
}

async function diskUsage(node) {
  const dirs = [join(node.dir, "data")]
  let bytes = 0,
    parquetBytes = 0,
    parquetFiles = 0
  while (dirs.length) {
    const dir = dirs.pop()
    for (const entry of await readdir(dir, { withFileTypes: true })) {
      const file = join(dir, entry.name)
      if (entry.isDirectory()) dirs.push(file)
      if (!entry.isFile()) continue
      // Checkpoint retirement can race this diagnostic walk.
      const value = await stat(file).catch((e) => {
        if (e.code !== "ENOENT") throw e
      })
      if (!value) continue
      bytes += value.size
      if (entry.name.endsWith(".parquet")) {
        parquetBytes += value.size
        parquetFiles++
      }
    }
  }
  return { writer: node.id, bytes, parquetBytes, parquetFiles }
}

export async function activeLoad({ a, b, connect, put, partition, status, large }) {
  const [x, y] = await Promise.all([connect(a), connect(b)])
  const sample = await samples(x, large)
  const run = "perf" + randomUUID().replaceAll("-", "").slice(0, 8)
  const count = large ? 240000 : 12000
  const batch = large ? 3000 : 1000
  const latency = [],
    read = [],
    hot = []
  const reference = async (c) => {
    if (!large) return
    const t = started()
    const rows = (await c.query('SELECT count(*) n FROM "PV.Calc.FlowWatt"')).rows
    assert.equal(rows[0].n, "96177453")
    read.push(started() - t)
  }
  await partition(a, b, true)
  const diskBefore = large ? await Promise.all([a, b].map(diskUsage)) : undefined
  const before = await Promise.all([status(a), status(b)])
  const start = started()
  const write = async (n, c) => {
    const tag = run + n.id
    for (let i = 0; i < count / 2; i += batch) {
      let body = ""
      for (let k = i; k < i + batch; k++) {
        body += "aa_power,tag=" + tag + " watts=" + sample[k % sample.length] + " " + (1767225600 + k) + "\n"
      }
      const t = started()
      const answer = await put(n, body, tag + "-" + i)
      assert.equal(answer.copies, 1)
      latency.push(started() - t)
      if (i % (batch * 4) === 0) {
        const begin = started()
        const [latest] = await Promise.all([
          c.query("SELECT watts FROM aa_power WHERE tag=$1 ORDER BY time DESC LIMIT 1", [tag]),
          reference(c),
        ])
        assert.equal(latest.rows[0].watts, sample[(i + batch - 1) % sample.length])
        hot.push(started() - begin)
      }
    }
  }
  await Promise.all([write(a, x), write(b, y)])
  const elapsed = started() - start
  await Promise.all(
    [a, b].map(async (n) => {
      if (n.config.test_controls) await n.persist(n === a)
      else {
        const index = (await n.status()).applied_index
        await until(
          async () => (await n.status()).checkpoint_index >= index,
          150000,
          "outbox in durable checkpoint",
          500
        )
      }
    })
  )
  const queues = await Promise.all([status(a), status(b)])
  const queued = queues.reduce((sum, p) => sum + Number(p.queuedBytes), 0)
  assert(queues.every((p) => Number(p.queuedBatches) > 0 && p.oldestQueuedAt))
  const diskQueued = large ? await Promise.all([a, b].map(diskUsage)) : undefined
  const begin = started()
  await partition(a, b, false)
  const end = started()
  const after = await Promise.all([status(a), status(b)])
  const traffic = after.reduce((sum, p, i) => sum + Number(p.sentBytes) - Number(before[i].sentBytes), 0)
  // Delivery counts encoded write payloads. The already verified history
  // has no transfer path in this protocol, even after independent compaction.
  assert.equal(traffic, queued)
  for (const c of [x, y]) {
    const stats = (
      await c.query(
        "SELECT tag,count(*) AS n, sum(watts) AS total FROM aa_power WHERE tag IN ($1,$2) GROUP BY tag ORDER BY tag",
        [run + "1", run + "2"]
      )
    ).rows
    assert.equal(stats.length, 2)
    assert(stats.every((row) => Number(row.n) === count / 2))
    const sum =
      sample.reduce((s, n) => s + n, 0) * Math.floor(count / 2 / sample.length) +
      sample.slice(0, (count / 2) % sample.length).reduce((s, n) => s + n, 0)
    for (const entry of stats) {
      assert(Math.abs(entry.total - sum) <= Math.max(1, Math.abs(sum)) * 1e-10, "unexpected aggregate")
      await checkReplay(c, entry.tag, count / 2, sample)
    }
    await reference(c)
    await c.end()
  }
  const measurement = {
    diskBefore,
    diskQueued,
    run,
    points: count,
    perRequest: batch,
    ingestMs: rounded(elapsed),
    pointsPerSecond: rate(count, elapsed),
    ackP95Ms: p95(latency),
    reads: hot.length,
    latestP95Ms: p95(hot),
    historicalCountP95Ms: read.length ? p95(read) : null,
    queuedBytes: queued,
    encodedBytesPerPoint: rounded(queued / count),
    payloadBytesSent: traffic,
    verifiedMs: rounded(end - begin),
    catchupPointsPerSecond: rate(count, end - begin),
    digest: after[0].verifiedDigest,
  }
  console.info("PASS split load, concurrent reads, persisted packs, drain and verification", measurement)
  return measurement
}

// Continue accepting observations on both sides while old work drains.
// Up to two requests per node can be outstanding at once.
export async function streamingLoad({ a, b, connect, put, partition, connected, status, large }) {
  const clients = await Promise.all([connect(a), connect(b)])
  const sample = await samples(clients[0], large)
  const run = "live" + randomUUID().replaceAll("-", "").slice(0, 8)
  const batch = large ? 1000 : 200,
    offline = large ? 36 : 4,
    rounds = large ? 96 : 8
  const responses = [],
    latency = [],
    reads = []
  async function write(n, index) {
    const tag = run + n.id
    let body = ""
    for (let i = index * batch; i < (index + 1) * batch; i++) {
      body += "aa_power,tag=" + tag + " watts=" + sample[i % sample.length] + " " + (1767225600 + i) + "\n"
    }
    const start = started()
    const reply = await put(n, body, tag + "-" + index)
    if (index < offline) {
      assert.equal(reply.copies, 1)
      return
    }
    latency.push(started() - start)
    responses.push(reply.copies)
  }
  await partition(a, b, true)
  for (let i = 0; i < offline; i++) await Promise.all([write(a, i), write(b, i)])
  const original = await Promise.all([status(a), status(b)])
  const backlog = original.map((s, i) => BigInt(s.positions[i].sequence))
  const target = large ? 8000 : 4000
  const start = started()
  await partition(a, b, false, false)
  let drained, verified, last
  async function writer(n, lane) {
    for (let i = lane; i < rounds; i += 2) {
      const wait = start + (i * 2 * batch * 1000) / target - started()
      if (wait > 0) await delay(wait)
      await write(n, i + offline)
    }
  }
  async function monitor() {
    do {
      last = await Promise.all([status(a), status(b)])
      assert(!last.some((s) => s.state === "BLOCKED"), JSON.stringify(last))
      if (!drained && last.every((s, i) => BigInt(s.acknowledged) >= backlog[i])) drained = started() - start
      if (
        !verified &&
        last[0].verifiedDigest === last[1].verifiedDigest &&
        last.every((s) => s.verifiedPositions?.every((p, i) => BigInt(p.sequence) >= backlog[i]))
      )
        verified = started() - start
      const t = started()
      const check = await clients[0].query(
        "SELECT time,watts FROM aa_power WHERE tag=$1 ORDER BY time DESC LIMIT 1",
        [run + 1]
      )
      const point = (new Date(check.rows[0].time).getTime() - 1767225600000) / 1000
      assert.equal(check.rows[0].watts, sample[point % sample.length])
      if (large)
        assert.equal(
          (await clients[1].query('SELECT count(*) n FROM "PV.Calc.FlowWatt"')).rows[0].n,
          "96177453"
        )
      reads.push(started() - t)
      await delay(large ? 250 : 85)
    } while (responses.length < rounds * 2 && started() - start < 180000)
  }
  const monitorDone = monitor()
  const writing = Promise.all([writer(a, 0), writer(a, 1), writer(b, 0), writer(b, 1)]).then(
    () => started() - start
  )
  const [elapsed] = await Promise.all([writing, monitorDone])
  const state = await connected(a, b)
  const verifiedAtEnd = started() - start
  assert.equal(responses.length, rounds * 2)
  assert(responses.every((c) => c === 1 || c === 2))
  const metrics = {
    run,
    disconnectedPoints: offline * batch * 2,
    livePoints: rounds * batch * 2,
    elapsedMs: rounded(elapsed),
    pointsPerSecond: rate(rounds * batch * 2, elapsed),
    oneCopy: responses.filter((c) => c === 1).length,
    twoCopies: responses.filter((c) => c === 2).length,
    ackP95Ms: p95(latency),
    reads: reads.length,
    readP95Ms: p95(reads),
    backlogDrainedMs: drained ? rounded(drained) : null,
    commonCutMs: verified ? rounded(verified) : null,
    verifiedAfterFinalWriteMs: rounded(verifiedAtEnd - elapsed),
    digest: state.verifiedDigest,
  }
  console.info("Live intake and catch-up", metrics)
  if (large) {
    assert(drained && drained < elapsed, "backlog should drain while new points arrive")
    assert(verified && verified < elapsed, "expected a common verified cut while streaming")
    assert(metrics.pointsPerSecond >= 6000, "live SCADA ingestion target missed")
    assert(metrics.twoCopies > 0, "two-copy acknowledgments did not resume")
  }
  for (const c of clients) {
    for (const id of [1, 2]) {
      const tag = run + id
      const count = (await c.query("SELECT count(*) AS n FROM aa_power WHERE tag=$1", [tag])).rows[0].n
      assert.equal(Number(count), (offline + rounds) * batch)
      await checkReplay(c, tag, Number(count), sample)
    }
    await c.end()
  }
  console.info("PASS bidirectional catch-up under live writes, exact values on both nodes")
  return metrics
}

export async function offline({ a, b, connect, put, connected, status, ready, large }) {
  const run = randomUUID()
  for (const [writer, down] of [
    [a, b],
    [b, a],
  ]) {
    await down.kill()
    await until(async () => !(await status(writer)).connected, 30000, "loss of partner", 250)
    const key = "offline" + writer.id + run
    const result = await put(writer, "aa_quality,tag=" + key + " quality=99i 1735690000", key)
    assert.equal(result.copies, 1)
    const db = await connect(writer)
    const eventId = Math.max(20, Number((await db.query("SELECT max(id) n FROM aa_events")).rows[0].n) + 1)
    await db.query("INSERT INTO aa_events VALUES($1,$2)", [eventId, writer.id])
    await db.end()
    await down.start(false, { preserveConfig: large })
    await ready(down)
    await connected(a, b)
    const c = await connect(down)
    const q = await c.query("SELECT quality FROM aa_quality WHERE tag=$1", [key])
    assert.equal(q.rows[0].quality, "99")
    assert.equal(
      (await c.query("SELECT asset FROM aa_events WHERE id=$1", [eventId])).rows[0].asset,
      writer.id
    )
    await c.end()
    console.info("PASS restarted node", down.id, "with its original storage and received offline changes")
    await delay(50)
  }
}
