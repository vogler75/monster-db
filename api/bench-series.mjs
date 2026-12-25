// SQL/InfluxQL acceptance at scale. All expected results are computed
// independently from the generated samples before the timed runs.
import assert from "node:assert/strict"
import { setTimeout as delay } from "node:timers/promises"
import { testLab } from "./lab.mjs"
import {
  now,
  round,
  summary,
  measure,
  quick,
  runs,
  compare,
  persist,
  restart,
  resources,
  publish,
} from "./bench-lab.mjs"

const days = 30,
  minute = 60_000,
  hour = 60 * minute,
  day = 24 * hour,
  base = Date.UTC(2025, 0, 1),
  end = base + days * day
const ticks = quick ? 1000 : 10_000,
  devices = quick ? 20 : 100,
  count = devices * ticks
const machine = (d) => "D" + String(d).padStart(3, "0")
const when = (t) => base + Math.floor(((t + 1) * days * day) / ticks) - 1000
const value = (t, d) => (80 + ((t * 3 + d * 17) % 64)) / 4
const sample = (t, d) =>
  `sensors,machine=${machine(d)} temperature=${value(t, d)},pressure=${(300 + ((t * 11 + d * 5) % 48)) / 64} ${when(t)}`
function bucket(map, time, interval, v) {
  const key = Math.floor(time / interval) * interval
  let row = map.get(key)
  if (!row) {
    row = { min: v, max: v, sum: 0, count: 0 }
    map.set(key, row)
  }
  row.min = Math.min(row.min, v)
  row.max = Math.max(row.max, v)
  row.sum += v
  row.count++
}
const average = (v) => Number(Number(v).toFixed(9))
const single = new Map(),
  trend = new Map()
for (let t = 0; t < ticks; t++) {
  const ts = when(t)
  if (ts >= end - day) bucket(single, ts, minute, value(t, 7))
  for (let d = 0; d < 10; d++) bucket(trend, ts, hour, value(t, d))
}
const machines = Array.from({ length: devices }, (_, d) => [machine(d), "site-" + (d % 4)])
const expected = {
  single: [...single].map(([time, r]) => [time, average(r.sum / r.count)]),
  overview: machines.map(([m], d) => [m, when(ticks - 1), value(ticks - 1, d)]),
  trend: [...trend].map(([time, r]) => [time, r.min, r.max, average(r.sum / r.count)]),
  lookup: [[machine(7), "site-3"]],
  join: machines.map(([m, site], d) => [m, site, 1, value(ticks - 1, d)]),
}
function bounds(span, sql, alias = "") {
  const col = alias + '"time"'
  const stamp = (t) => (sql ? `TIMESTAMPTZ '${new Date(t).toISOString()}'` : t + "ms")
  return `${col} >= ${stamp(end - span)} AND ${col} < ${stamp(end)}`
}
const bin = (unit) => `date_bin(INTERVAL '1 ${unit}', "time", TIMESTAMPTZ '1970-01-01 00:00:00+00')`
const query = {
  single: [
    `SELECT ${bin("minute")} AS bucket,avg(temperature) AS v FROM sensors WHERE machine='D007' AND ${bounds(day, true)} GROUP BY 1 ORDER BY 1`,
    `SELECT mean(temperature) AS v FROM sensors WHERE machine='D007' AND ${bounds(day, false)} GROUP BY time(1m) fill(none)`,
  ],
  overview: [
    `SELECT machine, max("time") AS last_at, last_value(temperature ORDER BY "time") AS v FROM sensors WHERE ${bounds(15 * minute, true)} GROUP BY machine ORDER BY machine`,
    `SELECT last(temperature) AS v FROM sensors WHERE ${bounds(15 * minute, false)} GROUP BY machine`,
  ],
  trend: [
    `SELECT ${bin("hour")} AS bucket,min(temperature) AS lo,max(temperature) AS hi,avg(temperature) AS v FROM sensors WHERE machine LIKE 'D00_' AND ${bounds(30 * day, true)} GROUP BY 1 ORDER BY 1`,
    `SELECT min(temperature) AS lo,max(temperature) AS hi,mean(temperature) AS v FROM sensors WHERE machine =~ /^D00[0-9]$/ AND ${bounds(30 * day, false)} GROUP BY time(1h) fill(none)`,
  ],
  lookup: ["SELECT machine,site FROM machines WHERE machine='D007'"],
  join: [
    `SELECT m.machine,m.site,count(*) AS points,avg(s.temperature) AS v FROM machines m JOIN sensors s ON s.machine=m.machine WHERE ${bounds(minute, true, "s.")} GROUP BY m.machine,m.site ORDER BY m.machine`,
  ],
}
function reads(node, pg) {
  const tests = []
  for (const [name, [sql, influx]] of Object.entries(query)) {
    tests.push({
      name,
      protocol: "sql",
      text: sql,
      run: async () => {
        const rows = (await pg.query({ text: sql, rowMode: "array" })).rows
        return rows.map((row) => {
          if (name === "lookup") return row
          if (name === "join") return [row[0], row[1], Number(row[2]), average(row[3])]
          if (name === "overview") return [row[0], +row[1], row[2]]
          return [+row[0], ...row.slice(1, -1), average(row.at(-1))]
        })
      },
    })
    if (influx)
      tests.push({
        name,
        protocol: "influx",
        text: influx,
        run: async () => {
          const {
            results: [r],
          } = await node.influx(influx)
          assert(!r.error, r.error)
          if (name === "overview")
            return r.series
              .map((s) => [s.tags.machine, ...s.values[0]])
              .sort((a, b) => a[0].localeCompare(b[0]))
          assert.equal(r.series.length, 1)
          return r.series[0].values.map((row) => [...row.slice(0, -1), average(row.at(-1))])
        },
      })
  }
  return tests
}
async function ingest(node) {
  const requests = []
  let bytes = 0,
    lines = []
  const start = now()
  const send = async () => {
    const body = lines.join("\n")
    bytes += Buffer.byteLength(body)
    lines = []
    const t = now()
    await node.lp(body, "ms")
    requests.push(now() - t)
    if (requests.length % 200 === 0) console.info("Committed", requests.length * 1000, "time-series rows")
  }
  // Five percent late. Keep the second pass in the same timestamp range.
  for (const late of [false, true]) {
    for (let t = 0; t < ticks; t++)
      for (let d = 0; d < devices; d++) {
        if (((17 * t + d) % 20 === 0) !== late) continue
        lines.push(sample(t, d))
        if (lines.length === 1000) await send()
      }
    if (lines.length) await send()
  }
  return {
    bytes,
    ms: round(now() - start),
    pointsPerSecond: round((count * 1000) / (now() - start)),
    ackMs: summary(requests),
  }
}
async function bench() {
  await testLab(
    async (lab, leader) => {
      const pg = await leader.pg()
      await pg.query("CREATE TABLE machines(machine TEXT PRIMARY KEY,site TEXT NOT NULL)")
      await pg.query("INSERT INTO machines VALUES " + machines.map(([m, s]) => `('${m}','${s}')`).join(","))
      const load = await resources(lab, async () => {
        const input = await ingest(leader)
        const storage = await persist(lab, leader)
        return { input, storage }
      })
      for (const n of load.value.storage) assert.equal(n.liveRows, devices + count)
      const compaction = await resources(lab, () => persist(lab, leader, "compact"))
      const io = compaction.perNode.map((n, i) => ({
        node: n.node,
        applicationWriteRatio: round(
          (load.perNode[i].logBytesAppended + load.perNode[i].parquetBytesWritten + n.parquetBytesWritten) /
            load.value.input.bytes
        ),
        parquetRewriteRatio: round(
          (load.perNode[i].parquetBytesWritten + n.parquetBytesWritten) / compaction.value[i].parquetBytes
        ),
      }))
      console.info("Verified replica row counts", count, load.value.input.pointsPerSecond, "points/s")
      const report = {
        points: count,
        devices,
        ticks,
        days,
        latePercent: 5,
        load,
        compaction,
        io,
        checks: [],
        cold: [],
      }
      const tests = reads(leader, pg)
      for (const { name, protocol, text, run } of tests) {
        const stats = await compare(leader, run, (rows) => assert.deepEqual(rows, expected[name]))
        const { indexed, full } = stats
        if (name === "trend") assert.equal(indexed.rowsDecoded, 10 * ticks)
        if (name === "single" || name === "overview" || name === "join" || name === "lookup") {
          assert(indexed.rowsDecoded < full.rowsDecoded, `${protocol} ${name} did not prune input rows`)
        }
        const warm = await measure(run, expected[name])
        report.checks.push({ name, protocol, text, rows: expected[name].length, ...stats, warm })
        console.info(
          `${protocol} ${name}: ${indexed.rowsDecoded} / ${full.rowsDecoded} decoded rows, warm p95 ${warm.p95}ms`
        )
      }
      // A separate measurement lets the fixed read window remain invariant
      // while commits and snapshots use the same executor, disks and quorum.
      let seq = 0,
        stop = false
      const writer = async () => {
        const acks = []
        while (!stop) {
          const body = Array.from(
            { length: 100 },
            () => `continuous,machine=X value=${seq}i ${end + seq++}`
          ).join("\n")
          const t = now()
          await leader.lp(body, "ms")
          acks.push(now() - t)
        }
        return acks
      }
      const baseline = writer()
      await delay(quick ? 300 : 2000)
      stop = true
      const before = await baseline
      stop = false
      const concurrent = writer()
      try {
        for (const row of report.checks) {
          const test = tests.find((t) => t.name === row.name && t.protocol === row.protocol)
          row.duringWrites = await measure(test.run, expected[test.name])
        }
      } finally {
        stop = true
      }
      const during = await concurrent
      assert.equal(Number((await pg.query("SELECT COUNT(*) AS n FROM continuous")).rows[0].n), seq)
      report.ack100 = { baseline: summary(before), withQueries: summary(during), verifiedRows: seq }
      await persist(lab, leader)
      // Process restarts clear process caches only. The OS may cache file pages.
      for (let rep = 0; rep < 5; rep++) {
        const { node, ms } = await restart(lab)
        const client = await node.pg()
        const checks = {}
        for (const test of reads(node, client)) {
          const start = now()
          const got = await test.run()
          checks[test.protocol + "-" + test.name] = round(now() - start)
          assert.deepEqual(got, expected[test.name])
        }
        report.cold.push({ rep: rep + 1, restartMs: ms, firstQueryMs: checks })
        console.info("Cold restart", rep + 1, "passed")
      }
      await publish("bench-series", report)
    },
    { settings: { checkpoint_interval: 256, retained_logs: 32 } }
  )
}
await bench()
