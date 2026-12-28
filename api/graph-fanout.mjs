// Many channels in a single series table. The membership SQL must cover all
// pages. Filtering by individual dimensions is insufficient for a tag tuple.
import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { Lab } from "./lab.mjs"
import { minute, read, replay } from "./graph-lab.mjs"
import { peakMiB } from "./graph-bench.mjs"

const lab = await Lab.create({ size: 1, controls: false })
const graphId = "feeder"
let rev
const site = (i) => "site" + (i % 4)
const device = (i) => "device" + i
const patch = async (n, changes) => {
  const request = rev
    ? { graphId, expectedRevision: rev }
    : {
        graph: graphId,
        mode: "TREE",
        createIfMissing: true,
        expectedRevision: "ABSENT",
        nodes: [{ id: "root", name: "Feeder" }],
        root: "root",
      }
  const r = await read(n, "ApplyGraph", {
    ...request,
    requestId: randomUUID(),
    effectiveAt: minute.start,
    ...changes,
  })
  assert.equal(r.state, "APPLIED", JSON.stringify(r.issues))
  rev = r.graph.revision
}
try {
  const n = await lab.start(),
    pg = await n.pg()
  await pg.query(
    "CREATE TIMESERIES TABLE samples(time TIMESTAMPTZ NOT NULL,site TEXT NOT NULL, meter TEXT NOT NULL, occurrence TEXT, status TEXT, value DOUBLE PRECISION) TIME time TAGS (site,meter,occurrence,status)"
  )
  const before = peakMiB(n)
  let begin = 0
  for (const size of [16, 128, 1024, 1025]) {
    for (let start = begin; start < size; start += 128) {
      const indexes = Array.from({ length: Math.min(size - start, 128) }, (_, k) => start + k)
      const points = []
      const measurements = []
      for (const i of indexes) {
        const put = (room, occurrence, status, value) =>
          points.push(
            "samples,site=" +
              room +
              ",meter=" +
              device(i) +
              ",occurrence=" +
              occurrence +
              status +
              " value=" +
              value +
              ".0 1767268829"
          )
        put(site(i), "1", "", i)
        if (i % 2 === 0) put(site(i), "2", "", i)
        put(site(i + 1), "1", "", 4444)
        put(site(i), "1", ",status=bad", 5555)
        measurements.push({
          parent: "root",
          id: "l" + i,
          newSignal: {
            id: "s" + i,
            name: "Power " + i,
            unit: "W",
            binding: {
              source: "samples",
              field: "value",
              deviceId: device(i),
              allowFanout: true,
              tags: [
                { name: "site", value: site(i) },
                { name: "meter", value: device(i) },
                { name: "occurrence", mode: "ANY" },
                { name: "status", mode: "ABSENT" },
              ],
            },
          },
        })
      }
      await n.lp(points.join("\n"))
      await patch(n, { measurements })
    }
    await n.persist()
    const select = async (nodeId) => {
      const r = await read(n, "ResolveGraph", { selectors: [{ graphId, nodeId }], ...minute, first: 1 })
      assert.equal(r.totalCount, nodeId === "root" ? size : 1)
      return r.templates[1]
    }
    const plan = await select("root")
    if (size === 1024) {
      const cursorPages = async (name, visit) => {
        let after
        const unique = new Set()
        do {
          const r = await read(n, name, { graphId, nodeId: "root", asOf: minute.start, first: 250, after })
          for (const id of visit(r)) {
            assert(!unique.has(id))
            unique.add(id)
          }
          after = r.pageInfo.hasNextPage ? r.pageInfo.endCursor : null
        } while (after)
        return unique
      }
      const links = await cursorPages("GraphLinks", (p) => p.items.map((l) => l.id))
      assert.equal(links.size, size)
      assert.deepEqual(await cursorPages("Neighborhood", (p) => p.edges.map((e) => e.id)), links)
    }
    if (size > 1024) {
      await assert.rejects(replay(pg, plan), /1024 signal bindings/)
      assert.equal((await replay(pg, await select("signal:s0"))).length, 2)
      console.log("PASS binding cap, rejected aggregate and healthy selective retry")
      break
    }
    const start = performance.now()
    const rows = await replay(pg, plan)
    const ms = Math.round(performance.now() - start)
    assert.equal(rows.length, size * 1.5)
    const seen = new Set()
    for (const [, id, key, unit, count, value] of rows) {
      const i = Number(id.slice(1))
      assert(i >= 0 && i < size && unit === "W" && Number(count) === 1 && Number(value) === i)
      assert(!seen.has(key))
      seen.add(key)
    }
    const peak = peakMiB(n)
    console.log(
      "Graph fanout",
      JSON.stringify({ channels: size, rows: rows.length, ms, peakMiB: peak, initialPeakMiB: before })
    )
    if (peak) assert(peak - before < 512)
    assert(ms < 10000)
    const details = (await replay(pg, { ...plan, statement: "EXPLAIN " + plan.statement })).find(
      (r) => r[0] === "graph"
    )?.[1]
    assert.match(details, /sample_sources=1, scan_groups=1,/)
    if (size === 128) {
      // A concrete occurrence overlaps ANY even though their map keys
      // differ. A different site, however, really is an independent tuple.
      for (const [which, expected] of [
        [0, "REJECTED"],
        [1, "PREVIEW"],
      ]) {
        const tags = [
          { name: "site", value: site(which) },
          { name: "meter", value: device(0) },
          { name: "occurrence", value: "1" },
          { name: "status", mode: "ABSENT" },
        ]
        const trial = await read(n, "PreviewGraph", {
          requestId: randomUUID(),
          graphId,
          expectedRevision: rev,
          effectiveAt: minute.start,
          signals: [{ id: "check", name: "Check", binding: { source: "samples", field: "value", tags } }],
        })
        assert.equal(trial.state, expected, JSON.stringify(trial.issues))
        if (!which) assert.match(trial.issues[0].message, /already bound/)
      }
    }
    begin = size
  }
} finally {
  await lab.close()
}
