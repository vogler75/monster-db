// Temporal, directed, cyclic and disconnected graphs. Each expectation is
// independent of the graph planner. SQL uses real inserts and the PG protocol.
import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { Lab } from "./lab.mjs"
import { read, minute, cutoff, asOf, ids, replay, script, load } from "./graph-lab.mjs"

const lab = await Lab.create({ size: 1 })
try {
  const n = await lab.start()
  const pg = await n.pg()
  const apply = async (edit) => {
    const r = await read(n, "ApplyGraph", { requestId: randomUUID(), ...edit })
    assert.equal(r.state, "APPLIED", JSON.stringify(r))
    return r.graph
  }
  const link = (from, to, when = {}, kind = "SUPPLIES") => ({ from, to, kind, ...when })
  const place = (parent, signalId, when = {}, kind = "SUPPLIES") => ({
    id: randomUUID(),
    parent,
    signalId,
    kind,
    ...when,
  })
  const net = (graph, nodes, edges, measurements, extra = {}) =>
    apply({
      graph,
      createIfMissing: true,
      expectedRevision: "ABSENT",
      mode: "NETWORK",
      root: nodes[0],
      edgeKind: "SUPPLIES",
      effectiveAt: minute.start,
      nodes: nodes.map((id) => ({ id, name: id })),
      edges,
      measurements,
      ...extra,
    })
  const binding = (meter) => ({
    source: "meters",
    field: "value",
    deviceId: meter,
    allowFanout: true,
    tags: [
      { name: "meter", value: meter },
      { name: "occurrence", mode: "ANY" },
    ],
  })
  const signal = (id, meter = id) => ({ id, name: "Power " + id, unit: "W", binding: binding(meter) })
  const select = async (graph, params = {}, options = {}) =>
    read(n, "ResolveGraph", {
      selectors: [{ graphId: graph, nodeId: "S", ...options }],
      ...minute,
      ...params,
    })
  const points = async (graph, values, params = {}, options = {}) => {
    const result = await select(graph, { aggregate: "RAW", ...params }, options)
    const template = result.templates.find((t) => t.kind == "SAMPLES")
    const rows = template ? await replay(pg, template) : []
    assert.deepEqual(
      rows.map((r) => [r[1], Number(r[5])]),
      values,
      graph
    )
    if (values.length) {
      const res = await select(graph, params, options)
      const aggregates = await replay(pg, res.templates[1])
      const count = aggregates.reduce((a, r) => a + Number(r[4]), 0)
      const sum = aggregates.reduce((a, r) => a + Number(r[4]) * Number(r[5]), 0)
      assert.equal(count, values.length)
      assert.equal(
        sum,
        values.reduce((v, r) => v + r[1], 0)
      )
      if (sum === 30 && count === 2) assert.equal(sum / count, 15)
    }
    return { result, rows }
  }
  await script(pg, "network")
  const until = { validTo: cutoff },
    after = { validFrom: cutoff }
  const signals = ["A", "B", "C", "D", "M", "X", "Y", "Z"].map((id) => signal(id))
  signals.push(signal("Meter", "old"))
  const plant = await net(
    "plant",
    ["S", "A", "B"],
    [link("S", "A"), link("S", "B"), link("signal:M", "A"), link("S", "signal:M", {}, "MONITORS")],
    [place("A", "M"), place("B", "M")],
    { signals }
  )
  const raw = await pg.query(`SELECT * FROM GRAPH_TABLE (plant MATCH
    (r IS entity)-[e IS connection WHERE e.kind = 'SUPPLIES']->{2,2}(s IS entity)
    WHERE r.id = 'S' AND s.kind = 'SIGNAL'
    COLUMNS(s.signal_id AS sid, count(e.id) AS hops)) AS p`)
  assert.deepEqual(
    raw.rows.map((r) => [r.sid, +r.hops]),
    [
      ["M", 2],
      ["M", 2],
    ]
  )
  const diamond = await points("plant", [
    ["M", 10],
    ["M", 20],
  ])
  assert.deepEqual(ids(diamond.result), ["M"])
  // MONITORS is a direct shortcut. The default creation kind SUPPLIES takes two hops.
  for (const filter of [{}, { edgeKinds: [] }, { edgeKinds: ["SUPPLIES", "MONITORS"] }]) {
    const direct = await select("plant", {}, { maxDepth: 1, ...filter })
    assert.deepEqual(ids(direct), ["M"])
    assert.deepEqual(
      (await replay(pg, direct.templates[0])).map((r) => r[0]),
      ["M"]
    )
    if (!filter.edgeKinds?.length) assert(!direct.templates[0].statement.includes("e.kind IN"))
  }
  const supplies = { edgeKinds: ["SUPPLIES"] }
  assert.equal((await select("plant", {}, supplies)).items[0].paths[0].path.length, 3)
  assert.equal((await select("plant", {}, { maxDepth: 1, ...supplies })).totalCount, 0)
  assert.equal((await select("plant", {}, { maxDepth: 32 })).totalCount, 1)
  const both = await pg.query(`SELECT DISTINCT out_id FROM GRAPH_TABLE(plant MATCH
    (v IS entity)-[l IS connection]-(u IS entity)
    WHERE v.id = 'A' COLUMNS(u.id AS out_id)) AS x ORDER BY out_id`)
  assert.deepEqual(
    both.rows.map((r) => r.out_id),
    ["S", "signal:M"]
  )
  console.log(
    "PASS network direction, diamond, cycle, unrelated edge kind, multiplicity, endpoint inventory and depth"
  )
  await net("switching", ["S"], [], [place("S", "A", until), place("S", "B", after)])
  await points("switching", [
    ["A", 10],
    ["B", 20],
  ])
  const switched = await replay(pg, (await select("switching")).templates[1])
  assert.deepEqual(
    switched.map((r) => [r[1], +r[5]]),
    [
      ["A", 10],
      ["B", 20],
    ]
  )
  await net("gap", ["S", "A"], [link("S", "A", until)], [place("A", "C", after)])
  assert.deepEqual(ids((await points("gap", [])).result), [])
  const empty = structuredClone(diamond.result.templates[1])
  await assert.rejects(replay(pg, empty), /revision changed|resolve.*again/)
  const fresh = (await select("plant", { aggregate: "RAW" })).templates[1]
  fresh.parameters[0].value = "missing"
  assert.deepEqual(await replay(pg, fresh), [])
  const change = await net("binding", ["S"], [], [place("S", "Meter")])
  await apply({
    graphId: "binding",
    expectedRevision: change.revision,
    expectedRegistryRevision: plant.registryRevision,
    effectiveAt: cutoff,
    rebind: [{ signalId: "Meter", binding: binding("new") }],
  })
  const devicePage = await select("binding", { resultKind: "DEVICE" })
  assert.equal(devicePage.signalCount, 1)
  assert.equal(devicePage.deviceCount, 2)
  for (const device of devicePage.items) {
    const matched = device.signals[0]
    assert.equal(matched.id, "Meter")
    assert.equal(matched.bindings.length, 1)
    assert.equal(matched.bindings[0].deviceId, device.id)
    assert.equal(device.id === "old" ? matched.intervals[0].validTo : matched.intervals[0].validFrom, cutoff)
  }
  const edge = await points("binding", [
    ["Meter", 10],
    ["Meter", 20],
  ])
  assert.deepEqual(
    edge.rows.map((r) => r[3]),
    ["old", "new"]
  )
  await points(
    "binding",
    [
      ["Meter", 10],
      ["Meter", 20],
    ],
    { freezeAt: asOf }
  )
  for (const bad of [
    { maxDepth: -1 },
    { maxDepth: 0 },
    { maxDepth: 33 },
    { edgeKinds: Array(17).fill("SUPPLIES") },
  ])
    await assert.rejects(read(n, "Neighborhood", { graphId: "binding", nodeId: "S", ...bad }))
  await net(
    "overlap",
    ["S"],
    [],
    [
      place("S", "D", { validTo: "2026-01-01T12:00:20Z" }),
      place("S", "D", { validFrom: "2026-01-01T12:00:10Z", validTo: cutoff }),
      place("S", "D", { validFrom: "2026-01-01T12:00:40Z" }),
    ]
  )
  const dup = await points("overlap", [
    ["D", 7],
    ["D", 7],
    ["D", 8],
  ])
  assert.notEqual(dup.rows[0][2], dup.rows[1][2])
  assert.equal(dup.result.items[0].intervals.length, 2)
  console.log("PASS switch at :30, disjoint paths, ns rebind, duplicate occurrence and interval gaps")
  await net(
    "gateway",
    ["G1", "G2", "registry"],
    ["X", "Y", "Z"].map((id) => link("signal:" + id, id === "Z" ? "G2" : "G1", {}, "REPORTS_TO")),
    ["X", "Y", "Z"].map((id) => place("registry", id, {}, "REGISTERED"))
  )
  const gw = await points(
    "gateway",
    [["X", 3]],
    {},
    { nodeId: "G1", direction: "IN", edgeKinds: ["REPORTS_TO"] }
  )
  const inventory = ids(gw.result)
  assert.deepEqual(inventory, ["X", "Y"])
  assert.deepEqual(
    inventory.filter((id) => !gw.rows.some((r) => r[1] === id)),
    ["Y"]
  )
  const incoming = await replay(pg, gw.result.templates[0])
  assert.deepEqual(
    incoming.map((r) => r[0]),
    ["X", "Y"]
  )
  await net("before", ["S"], [], [place("S", "M", until)])
  await net("after", ["S"], [], [place("S", "M", after)])
  const selectors = ["before", "after"].map((graphId) => ({ graphId, nodeId: "S" }))
  await points(
    "before",
    [
      ["M", 10],
      ["M", 20],
    ],
    { selectors, combine: "ANY" }
  )
  assert.equal((await select("before", { selectors, combine: "ALL" })).totalCount, 0)
  await net(
    "rerouted",
    ["S", "A", "B"],
    [link("S", "A", until), link("S", "B", after)],
    [place("A", "M"), place("B", "M")]
  )
  const via = await select("rerouted", {
    selectors: [{ graphId: "rerouted", nodeId: "S" }, selectors[1]],
    combine: "ALL",
  })
  assert.equal(via.items[0].paths.length, 2)
  assert.equal(via.items[0].paths[0].path[1], "B")
  assert(via.items[0].paths.every((p) => p.validFrom === cutoff))
  console.log(
    "PASS reverse gateway inventory includes silent channel and cross-graph ANY/ALL intersects dates"
  )
  // A wrapper forces ordinary SQL evaluation of every bounded walk and
  // EXISTS predicate. Its answers must agree with the exact-template
  // interval optimization for both inventory and readings.
  const path = (graphId, options = {}) => ({ graphId, nodeId: "S", maxDepth: 4, ...options })
  // SQL does not guarantee order through a derived table. Compare bags,
  // retaining all occurrences including duplicate rows.
  const bag = async (q) => (await replay(pg, q)).map((row) => JSON.stringify(row)).sort()
  let compared = 0
  for (const [roots, extra] of [
    [[path("plant")], { aggregate: "RAW" }],
    [[path("plant", { direction: "BOTH" })], { aggregate: "SUM" }],
    [
      [path("gateway", { nodeId: "G1", direction: "IN", edgeKinds: ["REPORTS_TO"] })],
      { aggregate: "LATEST" },
    ],
    [[path("overlap")], { aggregate: "COUNT" }],
    [[path("binding")], { aggregate: "RAW", freezeAt: asOf, resultKind: "DEVICE" }],
    [[path("switching")], { aggregate: "AVG", unit: "W", signalIds: ["A"] }],
    [[path("switching", { nodeId: "signal:B" })], { aggregate: "MAX" }],
    [[path("before"), path("after")], { combine: "ANY", aggregate: "RAW" }],
    [[path("rerouted"), path("after")], { combine: "ALL", aggregate: "MIN" }],
    [[path("before"), path("after")], { combine: "ALL" }],
  ]) {
    const resolved = await select(roots[0].graphId, { selectors: roots, ...extra })
    assert(resolved.templates.length)
    for (const t of resolved.templates) {
      const wrapped = { ...t, statement: "SELECT * FROM (" + t.statement + ") AS ordinary" }
      const plan = async (q) =>
        (await replay(pg, { ...q, statement: "EXPLAIN " + q.statement })).find(
          (r) => r[0] === "graph"
        )?.[1] ?? ""
      assert.match(await plan(t), /GraphMembership/)
      assert.doesNotMatch(await plan(wrapped), /GraphMembership/)
      assert.deepEqual(await bag(t), await bag(wrapped), JSON.stringify({ roots, extra, kind: t.kind }))
      compared++
    }
  }
  console.info("PASS", compared, "generated inventory and sample plans matched unoptimized SQL walks")
  await pg.query("DROP PROPERTY GRAPH plant")
  await script(pg, "plant")
  await script(pg, "plant-data")
  const depth = await load("depth.sql")
  const power = await load("power.sql")
  const check = async (session, expected) => {
    const rows = (await session.query(depth)).rows
    assert.deepEqual(
      rows.map((r) => [r.meter_id, +r.depth]),
      expected ? [["M", 2]] : []
    )
    assert.deepEqual(
      (await session.query(power)).rows.map((r) => +r.mean_w),
      expected ? [10] : []
    )
  }
  const pg2 = await n.pg()
  const off = "UPDATE links SET kind = 'STANDBY' WHERE id = 'wire1'"
  await pg.query("BEGIN")
  await pg.query(off)
  await check(pg, false)
  await check(pg2, true)
  await pg.query("ROLLBACK")
  await check(pg, true)
  await pg2.query("BEGIN")
  await check(pg2, true)
  await pg.query(off)
  await check(pg, false)
  await check(pg2, true)
  await pg2.query("ROLLBACK")
  await check(pg2, false)
  await pg.query("UPDATE links SET kind = 'SUPPLIES' WHERE id = 'wire1'")
  await check(pg, true)
  await pg.query(
    "INSERT INTO links(id,src,dst,kind,valid_from) VALUES ('dangling','T1','X','SUPPLIES','2026-01-01T12:00:00Z')"
  )
  await assert.rejects(pg.query(depth), /dangling/)
  await pg.query("DELETE FROM links WHERE id = 'dangling'")
  await check(pg, true)
  await pg.end()
  await pg2.end()
  await n.kill()
  await n.start()
  await lab.ready()
  const again = await n.pg()
  await check(again, true)
  await again.end()
  console.log("PASS SQL transaction visibility, rollback, dangling link repair, WAL replay and PGQ query")
} finally {
  await lab.close()
}
