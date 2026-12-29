// End-to-end examples that combine time-valid equipment relationships
// with independent signal classifications and process states.
import assert from "node:assert/strict"
import { Lab } from "./lab.mjs"
import { graphChange, graphQuery, load, replay, resolve, script } from "./graph-lab.mjs"
import { connect, grant, listener, secret, startChecked, writer } from "./mcp-client.mjs"

const night = { start: "2026-01-01T22:00:00Z", end: "2026-01-02T06:00:00Z" }
const midnight = "2026-01-02T00:00:00Z"
const lab = await Lab.create({ size: 1, controls: false })
const [n] = lab.nodes
let c
try {
  const credential = secret()
  const endpoint = await listener(n, [grant("industrial", credential, writer)])
  await startChecked(n)
  c = await connect(endpoint, credential)
  const pg = await n.pg()
  await script(pg, "telemetry")
  const nodes = (ids) => ids.map((id) => ({ id, name: id }))
  const edge = (from, to, kind, validTo) => ({ from, to, kind, validTo })
  const attach = (parent, kind, id, unit, field = "reading") => ({
    parent,
    kind,
    id: "link-" + id,
    newSignal: {
      id,
      name: id,
      quantity: kind,
      unit: unit || undefined,
      binding: {
        source: "telemetry",
        field,
        deviceId: parent,
        tags: [{ name: "probe", value: id }],
      },
    },
  })
  const common = { expectedRevision: "ABSENT", createIfMissing: true, effectiveAt: night.start }
  const installed = await graphChange(c, {
    ...common,
    graph: "equipment",
    mode: "NETWORK",
    root: "plant",
    edgeLabel: "relation",
    edgeKind: "CONTAINS",
    nodes: nodes([
      "plant",
      "Line-2",
      "Line-3",
      "Pump-A",
      "Pump-B",
      "Pump-C",
      "V7",
      "Supply",
      "Branch",
      "AHU-1",
      "AHU-2",
      "Lab",
      "Office",
      "Lobby",
    ]),
    edges: [
      ...["Line-2", "Line-3", "Supply", "AHU-1", "AHU-2"].map((k) => edge("plant", k, "CONTAINS")),
      edge("Line-2", "Pump-A", "CONTAINS", midnight),
      edge("Line-2", "Pump-B", "CONTAINS"),
      edge("Line-3", "Pump-C", "CONTAINS"),
      edge("Supply", "V7", "FLOWS_TO"),
      edge("V7", "Branch", "FLOWS_TO"),
      edge("AHU-1", "Lab", "SERVES"),
      edge("AHU-1", "Office", "SERVES"),
      edge("AHU-2", "Lobby", "SERVES"),
    ],
    measurements: [
      attach("Pump-A", "CONTAINS", "bearing-a", "°C"),
      attach("Pump-B", "CONTAINS", "bearing-b", "°C"),
      attach("Pump-C", "CONTAINS", "bearing-c", "°C"),
      attach("Supply", "FLOWS_TO", "upstream", "bar"),
      attach("Branch", "FLOWS_TO", "pipe-1", "bar"),
      attach("Branch", "FLOWS_TO", "pipe-2", "bar"),
      attach("V7", "STATE", "valve-position", "", "running"),
      attach("AHU-1", "STATE", "ventilation", "", "running"),
      attach("Lab", "CO2", "air-1", "ppm"),
      attach("Office", "CO2", "air-2", "ppm"),
      attach("Lobby", "CO2", "air-3", "ppm"),
    ],
  })
  assert.equal(installed.state, "APPLIED", JSON.stringify(installed.issues))
  const functionGraph = await graphChange(c, {
    ...common,
    graph: "metrics",
    mode: "TREE",
    root: "sensors",
    edgeKind: "GROUPS",
    nodes: nodes(["sensors", "bearings", "pressure"]),
    edges: [edge("sensors", "bearings", "GROUPS"), edge("sensors", "pressure", "GROUPS")],
    measurements: ["bearing-a", "bearing-b", "bearing-c", "pipe-1", "pipe-2", "upstream"].map((signalId) => ({
      parent: signalId.startsWith("bearing-") ? "bearings" : "pressure",
      id: signalId,
      signalId,
    })),
  })
  assert.equal(functionGraph.state, "APPLIED", JSON.stringify(functionGraph.issues))
  const equipment = (nodeId, ...edgeKinds) => ({ graphId: "equipment", nodeId, edgeKinds })
  const metrics = (nodeId) => ({ graphId: "metrics", nodeId })
  const raw = async (selectors, window = night) => {
    const selection = await resolve(c, { selectors, combine: "ALL", aggregate: "RAW", ...window })
    return selection.templates.find((t) => t.kind === "SAMPLES")
  }
  // Wrap the generated SQL in ordinary SQL to identify the hottest
  // observation along with its device and timestamp, even across a move.
  const hot = await raw([equipment("Line-2"), metrics("bearings")])
  const peaks = await graphQuery(c, {
    ...hot,
    statement:
      "SELECT device_id,time,value FROM (" +
      hot.statement +
      ") picked WHERE unit='°C' AND value > 80 ORDER BY value DESC, time LIMIT 1",
  })
  assert.equal(peaks.rows.length, 1)
  assert.equal(peaks.rows[0][0], "Pump-A")
  assert.equal(Date.parse(peaks.rows[0][1]), Date.parse("2026-01-01T23:15:00Z"))
  assert.equal(+peaks.rows[0][2], 84)
  console.info("PASS night shift peak excludes the 120 °C sample at the removal boundary and the other line")

  const state = await graphQuery(c, await raw([equipment("V7", "STATE")]))
  const closed = state.rows.find((r) => String(r[5]) === "false")[0]
  assert.equal(Date.parse(closed), Date.parse(midnight))
  const affected = [equipment("V7", "FLOWS_TO"), metrics("pressure")]
  const means = async (start, end) => {
    const set = await resolve(c, {
      selectors: affected,
      combine: "ALL",
      start,
      end,
      aggregate: "AVG",
      bucket: "1 minute",
    })
    const points = await graphQuery(c, set.templates[1])
    return Object.fromEntries(points.rows.map((r) => [r[1], +r[5]]))
  }
  assert.deepEqual(await means("2026-01-01T23:59:00Z", closed), { "pipe-1": 42, "pipe-2": 18 })
  assert.deepEqual(await means(closed, "2026-01-02T00:01:00Z"), { "pipe-1": 30, "pipe-2": 18 })
  console.info("PASS pressure comparison uses the valve state boundary and excludes upstream points")

  const all = ["air-1", "air-2", "ventilation"]
  for (const [selector, expected] of [
    [{ graphId: "equipment", nodeId: "AHU-1" }, all],
    [equipment("AHU-1"), all],
    [equipment("AHU-1", "STATE"), ["ventilation"]],
    [equipment("AHU-1", "SERVES", "CO2"), ["air-1", "air-2"]],
  ]) {
    const air = await resolve(c, { selectors: [selector], asOf: midnight })
    assert.deepEqual(air.items.map((r) => r.id).sort(), expected)
    const inventory = await graphQuery(c, air.templates[0])
    assert.deepEqual(inventory.rows.map((r) => r[0]).sort(), expected)
  }
  console.info("PASS MCP default and filtered mixed-kind traversal agrees with inventory SQL")
  const alerts = { statement: await load("ventilation.sql"), parameters: [] }
  for (const rows of [await replay(pg, alerts), (await graphQuery(c, alerts)).rows]) {
    assert.equal(rows.length, 1)
    assert.equal(rows[0][0], "Lab")
    assert.equal(Date.parse(rows[0][1]), Date.parse(midnight))
    assert.equal(+rows[0][2], 1050)
  }
  console.info(
    "PASS ventilation state intervals, CO2 threshold, two-hop equipment mapping and two SQL clients"
  )
  await pg.end()
} finally {
  await c?.close()
  await lab.close()
}
