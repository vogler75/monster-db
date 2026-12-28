// A graph-free query baseline. Set GRAPH_BASELINE_BIN to the previous
// MonsterDB executable for an in-place, stopped-server upgrade in this lab.
import assert from "node:assert/strict"
import { resolve } from "node:path"
import { Lab, binary } from "./lab.mjs"
import { gql, script } from "./graph-lab.mjs"

const old = process.env.GRAPH_BASELINE_BIN && resolve(process.env.GRAPH_BASELINE_BIN)
const repeats = Number(process.env.GRAPH_REPEATS ?? 10)
assert(Number.isInteger(repeats) && repeats > 0 && repeats <= 100)
const lab = await Lab.create({ size: 1, controls: false })
const [n] = lab.nodes
const epoch = 1735689600
const check = async (label) => {
  const pg = await n.pg()
  const sql = "SELECT count(*) AS n, avg(temperature) AS mean FROM readings WHERE machine = 'M7'"
  const instant = new URLSearchParams({
    query: 'readings_temperature{machine="M7"}',
    time: String(epoch + 3590),
  })
  const cases = {
    sql: async () => {
      const rows = (await pg.query(sql)).rows
      assert.equal(rows.length, 1)
      assert.equal(Number(rows[0].n), 360)
      assert.equal(Number(rows[0].mean), 186.5)
    },
    influxql: async () => {
      const r = (await n.influx("SELECT mean(temperature) FROM readings WHERE machine = 'M7'")).results[0]
      assert.equal(r.series[0].values[0][1], 186.5)
    },
    promql: async () => {
      const r = await (
        await fetch(n.http + "/api/v1/query?" + instant, { signal: AbortSignal.timeout(15000) })
      ).json()
      assert.equal(r.data.result.length, 1)
      assert.equal(Number(r.data.result[0].value[1]), 366)
    },
    joined: async () => {
      const r = (await n.influx("SELECT count(temperature) FROM plant WHERE site = 'Workshop'")).results[0]
      assert.equal(r.series[0].values[0][1], 720)
    },
  }
  const metrics = {}
  for (const [name, run] of Object.entries(cases)) {
    const durations = []
    for (let i = 0; i <= repeats; i++) {
      const start = performance.now()
      await run()
      durations.push(Math.round(100 * (performance.now() - start)) / 100)
    }
    const first = durations.shift()
    durations.sort((a, b) => a - b)
    const p = (q) => durations[Math.ceil(repeats * q) - 1]
    metrics[name] = { first, p50: p(0.5), p95: p(0.95) }
    assert(p(0.95) < 5000, label + " " + name + " exceeded 5 s")
  }
  await pg.end()
  console.log("Graph compatibility", JSON.stringify({ label, repeats, metrics }))
  return metrics
}

try {
  await n.start(true, { executable: old || binary })
  await lab.ready()
  const pg = await n.pg()
  await pg.query("CREATE TABLE places (id TEXT PRIMARY KEY,site TEXT)")
  await pg.query("INSERT INTO places VALUES ('M7','Workshop'),('M9','Workshop'),('M3','Shed')")
  for (let m = 0; m < 16; m++) {
    await n.lp(
      Array.from(
        { length: 360 },
        (_, i) => "readings,machine=M" + m + " temperature=" + (m + i) + ".0 " + (epoch + 10 * i)
      ).join("\n")
    )
  }
  await pg.query(
    "CREATE MEASUREMENT plant ON readings LEFT JOIN places ON places.id = readings.machine TAGS (places.site AS site) FIELDS (temperature)"
  )
  await n.persist()
  let previous
  if (old) {
    previous = await check("previous")
    await lab.stop()
    await n.start()
    await lab.ready()
  }
  const defs = () => gql(n, "Graphs", { databaseId: "db-lab" })
  assert.equal((await defs()).totalCount, 0)
  const current = await check("graph-free")
  if (previous)
    for (const [name, m] of Object.entries(current)) {
      assert(m.p50 <= previous[name].p50 * 2 + 20, name + " median regressed")
    }
  const upgraded = await n.pg()
  await script(upgraded, "plant")
  await n.persist()
  await lab.stop()
  await n.start()
  await lab.ready()
  assert.equal((await defs()).totalCount, 1)
  await check("after-graph-restart")
  console.log("PASS graph-free SQL, InfluxQL, PromQL and joined measurement before and after the first graph")
} finally {
  await lab.close()
}
