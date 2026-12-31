// Live line-protocol ingestion. Event time advances independently of wall
// time. Set MDB_RATE to pace the producer in points per real second.
import assert from "node:assert/strict"
import { readdir, utimes } from "node:fs/promises"
import { join } from "node:path"
import { setTimeout as delay } from "node:timers/promises"
import { testLab } from "./lab.mjs"
import { account, measure, now, publish, quick, round, summary, timed } from "./bench-lab.mjs"

const recentOnly = process.argv.includes("--recent")
const days = recentOnly ? 1 : Number(process.env.MDB_DAYS ?? 3)
const ticks = recentOnly ? 600 : Number(process.env.MDB_TICKS ?? (quick ? 40 : 2000))
const rate = recentOnly ? 10000 : Number(process.env.MDB_RATE ?? 0)
const limit = Number(process.env.MDB_INDEX_MIB ?? (quick ? 2 : 64))
assert(Number.isSafeInteger(days) && days > 0)
assert(Number.isSafeInteger(ticks) && ticks >= 5 && ticks % 5 === 0 && ticks <= 86400000)
assert(Number.isSafeInteger(rate) && rate >= 0)
assert(Number.isSafeInteger(limit) && limit >= 1)
const series = 1000,
  batch = 5000,
  day = 86400000
const points = days * ticks * series
const time = (tick) => (recentOnly ? tick * 100 : Math.floor((tick * day) / ticks))
const stamp = (tick) => `TIMESTAMPTZ '${new Date(time(tick)).toISOString()}'`
const report = {
  eventSeconds: time(ticks * days) / 1000,
  ticks,
  rate,
  limitMiB: limit,
  points,
  series,
  batch,
  retries: 0,
  progress: [],
}
const settings = limit === 1024 ? {} : { index_memory_bytes: limit * 2 ** 20 }

await testLab(
  async (lab, node) => {
    let pg = await node.pg()
    const count = async (where) =>
      Number((await pg.query("SELECT count(v) AS n FROM m WHERE " + where)).rows[0].n)
    const latency = { newest: [], recent: [], all: [] }
    let sent = 0,
      peak = 0,
      peakRss = 0,
      samples = 0
    const sample = async () => {
      const data = await node.data("{cluster{nodes{latest{indexBytes indexLimitBytes}}}}")
      const latest = data.cluster.nodes[0].latest
      if (!latest) return
      assert.equal(Number(latest.indexLimitBytes), limit * 2 ** 20)
      peak = Math.max(peak, Number(latest.indexBytes))
      peakRss = Math.max(peakRss, (await node.control("usage")).rssBytes)
      samples++
    }
    let seed = 42
    const start = now()
    let next = start
    while (sent < points) {
      const body = Array.from({ length: batch }, (_, i) => {
        seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
        return `m,k=t${i % series} v=${seed / 2 ** 32} ${time(Math.floor((sent + i) / series))}`
      }).join("\n")
      if (rate) await delay(Math.max(0, start + (1000 * (sent + batch)) / rate - now()))
      for (let retry = 0; ; retry++) {
        try {
          await node.lp(body, "ms")
          break
        } catch (e) {
          if (e.actual !== 503 || retry >= 100) throw e
          report.retries++
          await delay(100)
        }
      }
      sent += batch
      if (now() >= next || sent === points) {
        await sample()
        const end = sent / series
        const one = Math.min(end, recentOnly ? 50 : 5)
        const all = Math.min(end, recentOnly ? 20 : 5)
        for (const [key, fn, expected] of [
          [
            "newest",
            async () =>
              +(await pg.query("SELECT time FROM m WHERE k='t7' ORDER BY time DESC LIMIT 1")).rows[0].time,
            time(end - 1),
          ],
          ["recent", () => count(`k='t7' AND time >= ${stamp(end - one)}`), one],
          ["all", () => count(`time >= ${stamp(end - all)}`), all * series],
        ]) {
          const { ms, value } = await timed(fn)
          assert.equal(value, expected)
          if (!recentOnly || end > 300) latency[key].push(ms)
        }
        next = now() + 250
      }
      if (sent % (ticks * series) === 0) {
        const row = { sent, seconds: round((now() - start) / 1000), peak, peakRss, retries: report.retries }
        report.progress.push(row)
        console.info(row)
      }
    }
    report.pointsPerSecond = round((points * 1000) / (now() - start))
    report.recentMs = Object.fromEntries(Object.entries(latency).map(([k, v]) => [k, summary(v)]))
    await node.control("checkpoint", 135000)
    await delay(1100)
    await sample()
    assert(samples > 0)
    Object.assign(report, {
      peakIndexBytes: peak,
      peakRssBytes: peakRss,
      samples,
      overLimit: peak > limit * 2 ** 20,
    })
    if (recentOnly) {
      assert.equal(await count("true"), points)
      return publish("bench-recent-" + limit, report)
    }
    const firstDay = () => count(`k='t7' AND time >= ${stamp(0)} AND time < ${stamp(ticks)}`)
    async function scan() {
      const { value, stats } = await account(node, firstDay)
      assert.equal(value, ticks)
      return { stats, ms: await measure(firstDay, ticks) }
    }
    report.before = await scan()
    // Simulate the one-hour settling period only on this stopped, private lab.
    await lab.stop()
    const dir = join(node.dir, "data", "tables")
    const old = new Date(Date.now() - 7200000)
    for (const name of await readdir(dir))
      if (name.endsWith(".parquet")) await utimes(join(dir, name), old, old)
    await node.start()
    await lab.ready()
    pg = await node.pg()
    // A worker can take several passes. Record the observed files even
    // when the policy leaves an unbalanced range unmerged.
    const deadline = now() + 30000
    do {
      await delay(1000)
      const { stats, value } = await account(node, firstDay)
      assert.equal(value, ticks)
      if (stats.files === 1) break
    } while (now() < deadline)
    report.after = await scan()
    assert.equal(await count("true"), points)
    await publish("bench-slices-" + limit, report)
  },
  { size: 1, settings }
)
