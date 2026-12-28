// A table-per-sensor SCADA deployment has many distinct SQL providers.
// This is separate from the many-tags-on-one-source case in graph-fanout.
import assert from "node:assert/strict"
import { Lab } from "./lab.mjs"
import { minute, read, replay } from "./graph-lab.mjs"
import { peakMiB } from "./graph-bench.mjs"

const lab = await Lab.create({ size: 1, controls: true })
try {
  const n = await lab.start()
  const pg = await n.pg()
  const graphId = "workshop"
  const before = peakMiB(n)
  let begin = 0,
    revision
  for (const size of [16, 128, 256]) {
    const measurements = []
    const points = []
    for (let i = begin; i < size; i++) {
      const source = "Machine_" + i + ".Current"
      points.push(source + ",Type=live value=" + i + ".0 1767268829")
      points.push(source + ",Type=other value=-1.0 1767268829")
      measurements.push({
        parent: "root",
        id: "e" + i,
        newSignal: {
          id: "s" + i,
          name: "Current " + i,
          unit: "A",
          binding: { source, field: "value", tags: [{ name: "Type", value: "live" }] },
        },
      })
    }
    await n.lp(points.join("\n"))
    const update = await read(n, "ApplyGraph", {
      ...(revision
        ? { graphId, expectedRevision: revision }
        : {
            graph: graphId,
            mode: "TREE",
            createIfMissing: true,
            expectedRevision: "ABSENT",
            nodes: [{ id: "root", name: "Workshop" }],
            root: "root",
          }),
      requestId: "sensor-list-" + size,
      effectiveAt: minute.start,
      measurements,
    })
    assert.equal(update.state, "APPLIED", JSON.stringify(update.issues))
    revision = update.graph.revision
    const plan = async (nodeId) => {
      const r = await read(n, "ResolveGraph", { selectors: [{ graphId, nodeId }], ...minute, first: 1 })
      assert.equal(r.totalCount, nodeId === "root" ? size : 1)
      return r.templates[1]
    }
    const query = await plan("root")
    const started = performance.now()
    const rows = await replay(pg, query)
    const ms = Math.round(performance.now() - started)
    assert.equal(rows.length, size)
    assert.equal(new Set(rows.map((r) => r[1])).size, size)
    for (const [, id, , unit, count, value] of rows) {
      const i = Number(id.slice(1))
      assert(i >= 0 && i < size && Number(value) === i && unit === "A" && Number(count) === 1)
    }
    const peak = peakMiB(n)
    console.log(
      "Graph per table",
      JSON.stringify({ channels: size, rows: rows.length, ms, peakMiB: peak, initialPeakMiB: before })
    )
    if (peak) assert(peak - before < 512)
    const narrow = await plan("signal:s0")
    const details = (await replay(pg, { ...narrow, statement: "EXPLAIN " + narrow.statement })).find(
      (r) => r[0] === "graph"
    )?.[1]
    assert.match(details, /sample_sources=1, scan_groups=1,/)
    assert.equal((await replay(pg, narrow)).length, 1)
    begin = size
  }
  await pg.end()
} finally {
  await lab.close()
}
