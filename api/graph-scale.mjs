// Compare ordinary SQL, fixed GRAPH_TABLE, repeated Rust walks and a bounded
// recursive CTE. This fixture has no dependency on an existing data directory.
import assert from "node:assert/strict"
import { Lab } from "./lab.mjs"
import { peakMiB } from "./graph-bench.mjs"
import { script } from "./graph-lab.mjs"

const from = "2026-12-24T12:00:00Z",
  switchAt = "2026-12-24T12:00:30Z"
const lab = await Lab.create({ size: 1, controls: true })
const repeats = Number(process.env.GRAPH_REPEATS ?? 5)
assert(Number.isInteger(repeats) && repeats > 0 && repeats <= 100)
const percentile = (v, p) => [...v].sort((a, b) => a - b)[Math.ceil(p * v.length) - 1]
function plans(feed, at) {
  const instant = "TIMESTAMPTZ '" + at + "'"
  const live = (l) =>
    l +
    ".kind='SUPPLIES' AND " +
    l +
    ".valid_from <= " +
    instant +
    " AND (" +
    l +
    ".valid_to IS NULL OR " +
    instant +
    " < " +
    l +
    ".valid_to)"
  const select =
    "SELECT m.id AS mid FROM assets t JOIN links a ON a.src=t.id JOIN links b ON b.src=a.dst JOIN assets m ON b.dst=m.id WHERE t.id='" +
    feed +
    "' AND m.kind='METER' AND " +
    live("a") +
    " AND " +
    live("b") +
    " ORDER BY 1"
  const fixed =
    "SELECT mid FROM GRAPH_TABLE(plant MATCH (t IS asset)-[a WHERE a.kind='SUPPLIES']->(bus)-[b WHERE b.kind='SUPPLIES']->(m) WHERE t.id='" +
    feed +
    "' AND m.kind='METER' COLUMNS(m.id AS mid,a.valid_from AS lo1,a.valid_to AS hi1,b.valid_from AS lo2,b.valid_to AS hi2)) AS hops WHERE lo1<=" +
    instant +
    " AND (hi1 IS NULL OR " +
    instant +
    "<hi1) AND lo2<=" +
    instant +
    " AND (hi2 IS NULL OR " +
    instant +
    "<hi2) ORDER BY 1"
  const walk =
    "SELECT mid FROM GRAPH_TABLE(plant MATCH (t IS asset)-[a WHERE a.kind='SUPPLIES']->{2,2}(m) WHERE t.id='" +
    feed +
    "' AND m.kind='METER' COLUMNS(m.id AS mid, max(a.valid_from) AS lo,min(a.valid_to) AS hi)) AS hops WHERE lo<=" +
    instant +
    " AND (hi IS NULL OR " +
    instant +
    "<hi) ORDER BY 1"
  const recursive =
    "WITH RECURSIVE paths(id, depth) AS (SELECT id, CAST(0 AS BIGINT) AS depth FROM assets WHERE id='" +
    feed +
    "' UNION ALL SELECT a.dst, p.depth+1 FROM paths p JOIN links a ON a.src=p.id WHERE p.depth<2 AND " +
    live("a") +
    ") SELECT m.id AS mid FROM paths p JOIN assets m ON m.id=p.id WHERE p.depth=2 AND m.kind='METER' ORDER BY 1"
  return { select, fixed, walk, recursive }
}
async function run(n, pg, feeders, buses, sensors) {
  const assets = [],
    links = []
  const vertex = (id, kind) => assets.push("('" + id + "','" + kind + "','" + id + "')")
  function link(src, dst, start = from, end = null, kind = "SUPPLIES") {
    links.push(
      "('line" +
        links.length +
        "','" +
        src +
        "','" +
        dst +
        "','" +
        kind +
        "','" +
        start +
        "'," +
        (end ? "'" + end + "'" : "NULL") +
        ")"
    )
  }
  for (let f = 0; f < feeders; f++) {
    vertex("F" + f, "FEEDER")
    for (let b = 0; b < buses; b++) {
      const branch = "B" + f + "_" + b
      vertex(branch, "SWITCH")
      link("F" + f, branch)
      link(branch, "F" + f)
      for (let m = 0; m < sensors; m++) {
        const id = "M" + f + "_" + b + "_" + m
        vertex(id, "METER")
        if (m === 0) {
          link(branch, id, from, switchAt)
          link("B" + ((f + 1) % feeders) + "_" + b, id, switchAt)
        } else link(branch, id)
      }
    }
  }
  link("F0", "B1_0", from, null, "STANDBY")
  link("B0_0", "M1_0_1", from, null, "MONITORS")
  for (const [table, cols, rows] of [
    ["assets", "id,kind,name", assets],
    ["links", "id,src,dst,kind,valid_from,valid_to", links],
  ]) {
    for (let offset = 0; offset < rows.length; offset += 250)
      await pg.query(
        "INSERT INTO " + table + "(" + cols + ") VALUES " + rows.slice(offset, offset + 250).join(",")
      )
  }
  await n.persist()
  const summary = {
    vertices: assets.length,
    edges: links.length,
    repeats,
    initialPeakMiB: peakMiB(n),
    plans: {},
  }
  const cache = []
  for (const at of [from, switchAt]) {
    const expected = []
    for (let b = 0; b < buses; b++)
      for (let m = 0; m < sensors; m++)
        expected.push("M" + (m === 0 && at === switchAt ? feeders - 1 : 0) + "_" + b + "_" + m)
    expected.sort()
    for (const [name, sql] of Object.entries(plans("F0", at))) {
      const time = performance.now()
      let result
      try {
        result = await pg.query(sql)
      } catch (e) {
        if (
          name !== "recursive" ||
          !/recursive|not supported|not implemented|table.*paths.*not found/i.test(e.message)
        )
          throw e
        summary.plans[name] = { unsupported: e.code, message: e.message.slice(0, 160) }
        continue
      }
      const elapsed = performance.now() - time
      assert.deepEqual(
        result.rows.map((r) => r.mid),
        expected,
        name + " at " + at
      )
      if (at === from) {
        const explain = (await pg.query({ text: "EXPLAIN " + sql, rowMode: "array" })).rows
        const plan = explain.find((row) => row[0] === "graph")?.[1]
        if (name === "walk") assert.match(plan, /GraphWalk/)
        if (name === "fixed" && feeders === 2) assert.match(plan, /GraphJoin/)
        summary.plans[name] = { firstMs: Math.round(elapsed), plan, rows: result.rowCount }
        cache.push({ name, sql, expected, samples: [] })
      }
    }
  }
  for (let k = 0; k < repeats; k++)
    for (const c of k % 2 ? [...cache].reverse() : cache) {
      const t = performance.now()
      const result = await pg.query(c.sql)
      c.samples.push(Math.round(performance.now() - t))
      assert.deepEqual(
        result.rows.map((r) => r.mid),
        c.expected
      )
    }
  for (const { name, samples } of cache)
    Object.assign(summary.plans[name], { p50: percentile(samples, 0.5), p95: percentile(samples, 0.95) })
  summary.peakMiB = peakMiB(n)
  console.info("Graph scale", JSON.stringify(summary))
  if (summary.peakMiB) assert(summary.peakMiB - summary.initialPeakMiB < 512)
  for (const p of cache)
    assert(summary.plans[p.name].p95 < 5000, "topology query exceeded the debug time budget")
  const pgWalk = plans("F0", from).walk
  await assert.rejects(
    pg.query(pgWalk.replace("{2,2}", "{1,32}").replace("m.kind='METER'", "m.kind='FEEDER'")),
    /limit|exceed|budget/i
  )
  assert.equal((await pg.query(pgWalk)).rowCount, buses * sensors)
  console.info("PASS bounded cyclic traversal failure followed by a successful query")
}
try {
  const n = await lab.start(),
    pg = await n.pg()
  await script(pg, "plant")
  await run(n, pg, 2, 4, 8)
  for (const table of ["links", "assets"]) await pg.query("DELETE FROM " + table)
  await run(n, pg, 64, 8, 16)
} finally {
  await lab.close()
}
