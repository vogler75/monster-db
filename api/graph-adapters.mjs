import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { Lab } from "./lab.mjs"
import { minute, asOf, cutoff, gql, read, replay, script, ids, load } from "./graph-lab.mjs"

const tag = (name, value) => (value == null ? { name, mode: "ABSENT" } : { name, value })
const bind = (source, field, tags, measurement) => ({
  source,
  field,
  tags,
  ...(measurement ? { sourceKind: "INFLUX_DATABASE", measurement } : {}),
})
const lab = await Lab.create({ size: 1 })
try {
  const n = await lab.start()
  const pg = await n.pg()
  await script(pg, "sources")
  await script(pg, "adapters")
  const definitions = [
    ["room", bind("log_ro", "temperature", [tag("room", "Room.1")])],
    ["alarm", bind("log_ro", "status", [tag("room", "Room.1")])],
    ["joined", bind("lookup", "temperature", [tag("device", "D1"), tag("site", "Workshop")])],
    ["query", bind("combined_ro", "value", [], "Room.1")],
    ["querytext", bind("combined_ro", "value_text", [], "Room.1")],
    ["native", bind("native_ro", "value", [tag("Type", "live")], "Meter_Input.Watt")],
    ["alias", bind("house_events", "value", [tag("Type", "live")], "Bedroom.Temp")],
    ["text", bind("house_events", "value_text", [tag("Type", null)], "Door")],
    ["boolean", bind("events", "value_bool", [tag("measurement", "Valve"), tag("Type", "active")])],
    ["quiet", bind("events", "value_bool", [tag("measurement", "Valve"), tag("Type", "offline")])],
    ["blank", null],
  ]
  const graphId = "graph 1"
  const definition = {
    graph: graphId,
    createIfMissing: true,
    expectedRevision: "ABSENT",
    mode: "TREE",
    root: "A",
    nodes: [{ id: "A", name: "Electrical Hall" }],
    effectiveAt: minute.start,
    measurements: definitions.map(([id, binding]) => ({
      parent: "A",
      id: "l" + id,
      newSignal: { id, name: id, ...(binding ? { binding } : { valueType: "TEXT" }) },
    })),
  }
  const perform = (edit) => read(n, "ApplyGraph", { requestId: randomUUID(), ...edit })
  const created = await perform(definition)
  assert.equal(created.state, "APPLIED", JSON.stringify(created))
  const selectors = [{ graphId, nodeId: "A" }]
  const resolve = (q = {}) => read(n, "ResolveGraph", { selectors, ...minute, aggregate: "RAW", ...q })
  const result = await resolve()
  assert.equal(result.signalCount, definitions.length)
  assert.equal(result.unmappedCount, definitions.length)
  assert.equal(result.deviceCount, 0)
  assert.equal(result.items.find((i) => i.id === "blank").status, "UNBOUND")
  assert.equal(result.items.find((i) => i.id === "quiet").status, "BOUND")
  const values = async (r) => {
    const rows = []
    for (const t of r.templates.filter((t) => t.kind === "SAMPLES")) rows.push(...(await replay(pg, t)))
    return Object.fromEntries(
      [...new Set(rows.map((r) => r[1]))]
        .sort()
        .map((id) => [id, rows.filter((r) => r[1] === id).map((r) => r[5])])
    )
  }
  assert.deepEqual(await values(result), {
    room: [19.5, 21.5],
    alarm: ["ON", "OFF"],
    joined: [20, 22],
    query: [19.5, 21.5],
    querytext: ["ON", "OFF"],
    native: [100, 120],
    alias: [16, 17],
    text: ["open", "closed"],
    boolean: [true],
  })
  const latest = await values(await resolve({ aggregate: "LATEST", signalIds: ["text"] }))
  assert.deepEqual(latest, { text: ["closed"] })
  for (const [id, binding] of definitions) {
    if (!binding) continue
    const test = await read(n, "PreviewBinding", { binding: { ...binding, validFrom: minute.start } })
    assert(test.overlaps.includes(id))
    assert.equal((await replay(pg, test.preview)).length, id === "quiet" ? 0 : id === "boolean" ? 1 : 2)
  }
  const lookup = async () => values(await resolve({ signalIds: ["joined"] }))
  await pg.query("UPDATE machines SET site = 'Remote' WHERE id = 'D1'")
  assert.deepEqual(await lookup(), {})
  await pg.query("UPDATE machines SET site = 'Workshop' WHERE id = 'D1'")
  assert.deepEqual(await lookup(), { joined: [20, 22] })
  console.log(
    "PASS relational alias, current lookup, typed AS SELECT, shared Influx, absent tag, silent and unbound channels"
  )
  for (const [binding, why] of [
    [bind("renamed", "celsius", [tag("label", "Room.1")]), /already bound/],
    [bind("second_events", "value", [tag("Type", "live")], "Bedroom.Temp"), /already bound/],
    [bind("Meter_Input.Watt", "value", [tag("Type", "live")]), /already bound/],
    [bind("events", "value", [tag("measurement", "ignored")]), /every tag/],
    [bind("events", "bogus", []), /bogus/],
    [bind("events", "value", [{ name: "measurement", mode: "ANY" }, tag("Type", "x")]), /allowFanout/],
    [bind("events", "value", [tag("Type", "live"), tag("Type", "live")]), /repeated/],
    [bind("events", "value", [tag("type", "live"), tag("measurement", "X")]), /unknown tag/],
    [bind("unknown", "value", []), /unknown/],
    [{ ...definitions[0][1], sourceId: "stale" }, /changed|conflict|retry/i],
  ]) {
    const r = await perform({
      graphId,
      expectedRevision: created.graph.revision,
      signals: [{ id: "bad", name: "bad", binding }],
    })
    assert.equal(r.state, "REJECTED")
    assert.match(r.issues[0].message, why)
  }
  const invalid = await perform({
    graphId,
    expectedRevision: "1",
    expectedRegistryRevision: created.graph.registryRevision,
    effectiveAt: cutoff,
    rebind: [{ signalId: "room", binding: bind("log_ro", "status", [tag("room", "Room.2")]) }],
  })
  assert.equal(invalid.state, "REJECTED")
  assert.match(invalid.issues[0].message, /type/)
  await assert.rejects(pg.query("DROP MEASUREMENT log_ro"))
  await assert.rejects(pg.query("DROP INFLUX DATABASE combined_ro"))
  await assert.rejects(pg.query("DROP TABLE climate"))
  await pg.query("DROP INFLUX DATABASE house_events")
  assert.deepEqual(await values(await resolve({ signalIds: ["alias"] })), { alias: [16, 17] })
  await pg.query("CREATE INFLUX DATABASE house_events ON DATABASE lab")
  assert.deepEqual(await values(await resolve({ signalIds: ["alias"] })), { alias: [16, 17] })
  await pg.query("ALTER TABLE events ADD TAG COLUMN site")
  const stale = await resolve()
  assert.equal(stale.items.find((s) => s.id === "text").status, "INVALID")
  assert(stale.warnings.length > 0)
  assert.equal(stale.templates.length, 0)
  await assert.rejects(
    replay(
      pg,
      result.templates.find((t) => t.valueType === "BOOLEAN")
    ),
    /stale binding|revision changed/
  )
  const affected = await read(n, "GraphSources", { registered: true, source: "events" })
  assert.deepEqual(ids(affected), ["alias", "boolean", "quiet", "text"])
  const clean = await values(await resolve({ selectors: [{ graphId, nodeId: "signal:native" }] }))
  assert.deepEqual(clean, { native: [100, 120] })
  console.log(
    "PASS canonical aliases, stale source ID, invalid tag, type change, protected dependencies and affected aggregate refusal"
  )
  // A role added to one table can break several independent bindings.
  // Correct each at the cutover. Earlier history is still invalid until
  // explicitly repaired, and later values must be safe to query.
  let report = created.graph
  for (const signalId of ids(affected)) {
    const entry = affected.items.find((s) => s.id === signalId)
    const b = entry.bindings[0]
    const tags = b.tags.map(({ name, value }) => tag(name, value))
    const after = await perform({
      graphId,
      definitionId: report.definitionId,
      expectedRevision: report.revision,
      expectedRegistryRevision: report.registryRevision,
      effectiveAt: cutoff,
      rebind: [{ signalId, bindingId: b.id, binding: bind("events", b.field, [...tags, tag("site", null)]) }],
    })
    assert.equal(after.state, "APPLIED", JSON.stringify(after))
    report = after.graph
  }
  assert.equal((await resolve()).templates.length, 0)
  const corrected = await resolve({ start: cutoff, signalIds: ["text", "alias"] })
  assert.deepEqual(corrected.warnings, [])
  assert.deepEqual(await values(corrected), { text: ["closed"], alias: [17] })
  console.log(
    "PASS independent rebind after tag addition with historical failure isolated to the stale interval"
  )
  // A stored Influx query can follow a view of another view. It must not
  // become a source of the very graph samples it consumes.
  await pg.query(
    "CREATE VIEW channels AS SELECT time, signal_id AS measurement, value FROM monsterdb.signal_samples_f64"
  )
  await pg.query("CREATE VIEW nested_channels AS SELECT * FROM channels")
  await pg.query("CREATE INFLUX DATABASE loop_ro AS SELECT time, measurement, value FROM nested_channels")
  const loop = await perform({
    graphId,
    expectedRevision: report.revision,
    signals: [{ id: "loop", name: "Loop", binding: bind("loop_ro", "value", [], "native") }],
  })
  assert.equal(loop.state, "REJECTED")
  assert.match(loop.issues[0].message, /derived from graph sample relations/)
  assert.equal((await pg.query("SELECT 1")).rowCount, 1)
  console.info("PASS nested graph sample source rejected before recursive planning")

  // Wire values above JavaScript's safe integer range must survive the SQL
  // provider without conversion to floating point, including in an empty scan.
  await pg.query(
    "CREATE TIMESERIES TABLE precise (time TIMESTAMPTZ NOT NULL, machine TEXT NOT NULL, speed REAL, state INT, pulses BIGINT, counter UINT64, price DECIMAL(26,4)) TIME time TAGS(machine)"
  )
  await pg.query(
    "INSERT INTO precise VALUES ('2026-01-01T12:00:29Z','D1',1.25,7,9007199254740993,18446744073709551614,'9007199254740993.1250')"
  )
  const fields = ["speed", "state", "pulses", "counter", "price"]
  const precision = await perform({
    graph: "precision",
    createIfMissing: true,
    expectedRevision: "ABSENT",
    mode: "TREE",
    root: "p",
    effectiveAt: minute.start,
    nodes: [{ id: "p", name: "Control" }],
    measurements: fields.map((field) => ({
      parent: "p",
      id: "a-" + field,
      newSignal: { id: field, name: field, binding: bind("precise", field, [tag("machine", "D1")]) },
    })),
  })
  assert.equal(precision.state, "APPLIED", JSON.stringify(precision.issues))
  const parameters = { selectors: [{ graphId: "precision", nodeId: "p" }], ...minute, aggregate: "RAW" }
  const typed = await read(n, "ResolveGraph", parameters)
  const exact = {}
  for (const t of typed.templates.slice(1)) {
    const { rows } = await pg.query({
      text: t.statement,
      values: t.parameters.map((v) => v.value),
      rowMode: "array",
      types: { getTypeParser: () => (s) => s },
    })
    assert.equal(rows.length, 1)
    exact[rows[0][1]] = rows[0][5]
  }
  assert.deepEqual(exact, {
    speed: "1.25",
    state: "7",
    pulses: "9007199254740993",
    counter: "18446744073709551614",
    price: "9007199254740993.1250",
  })
  assert.deepEqual(
    await values(
      await read(n, "ResolveGraph", { ...parameters, start: minute.end, end: "2026-01-01T12:02:00Z" })
    ),
    {}
  )
  console.info("PASS typed FLOAT32, INT32, INT64, UINT64 and DECIMAL readings with exact wire values")
  await pg.end()
} finally {
  await lab.close()
}
