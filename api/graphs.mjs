// End-to-end test and disposable interactive demonstration.
import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { Lab } from "./lab.mjs"
import pgDriver from "pg"

// Exercise Parse + Describe + Sync without binding or executing the read.
async function describeOnly(client, text) {
  const name = "describe_graph"
  let parameters
  const types = (msg) => {
    parameters = msg.dataTypeIDs
  }
  client.connection.on("parameterDescription", types)
  try {
    const result = await new Promise((ok, fail) => {
      const request = new pgDriver.Query({ name, text }, (error, value) => (error ? fail(error) : ok(value)))
      request.submit = (connection) => {
        connection.parse({ name, text, types: [] })
        connection.describe({ type: "S", name })
        connection.sync()
      }
      client.query(request)
    })
    return { parameters, fields: result.fields.map((f) => f.name) }
  } finally {
    client.connection.removeListener("parameterDescription", types)
  }
}
import {
  call,
  change,
  connect,
  discover,
  grant,
  listener,
  reader,
  secret,
  startChecked,
  writer,
} from "./mcp-client.mjs"
import {
  asInput,
  asOf,
  fixture,
  gql,
  graphChange,
  graphQuery,
  home,
  ids,
  living,
  load,
  minute,
  read,
  resolve,
  script,
  temp,
  verify,
} from "./graph-lab.mjs"

const demo = process.argv.includes("--demo")
const lab = await Lab.create({ size: 1, controls: !demo, settings: { query_log: { entries: 1000 } } })
const [n] = lab.nodes
const db = { database: "lab" }
const owner = secret(),
  viewer = secret(),
  editor = secret(),
  catalog = secret()
const clients = []
const endpoint = await listener(n, [
  grant("builder", owner, writer),
  grant("viewer", viewer),
  grant("editor", editor, [...reader, "data.write"]),
  grant("catalog", catalog, ["catalog.read"]),
])
async function open(key) {
  const c = await connect(endpoint, key)
  clients.push(c)
  return c
}
async function close() {
  for (const client of clients.splice(0)) await client.close()
}
try {
  await startChecked(n)
  let c = await open(owner)
  let pg = await n.pg()
  await script(pg, "sources")
  const a = await home(),
    functions = await fixture("functions"),
    move = await fixture("move")
  const seed = async () => {
    const before = await graphChange(c, a)
    assert.equal(before.state, "APPLIED")
    assert.equal(before.revision, "1")
    assert.equal(before.counts.nodes, 4)
    assert.equal(before.counts.links, 8)
    assert.equal(before.counts.placements, 5)
    assert.equal((await graphChange(c, functions)).state, "APPLIED")
    assert.equal((await graphChange(c, move)).state, "APPLIED")
    return before
  }
  if (demo) {
    await seed()
    // Never print a bearer token. After seeding, expose only read tools on
    // loopback and verify that the durable receipt survives the restart.
    await pg.end()
    await close()
    await lab.stop()
    const readonly = await listener(n, null)
    await startChecked(n, false)
    const client = await connect(readonly)
    try {
      const names = (await client.listTools()).tools.map((t) => t.name)
      assert(names.includes("resolve_graph_measurements") && !names.includes("apply_graph_changes"))
      assert.equal((await resolve(client, { selectors: [living], asOf })).signalCount, 3)
    } finally {
      await client.close()
    }
    const demoLink = (graph, node) =>
      n.admin + "/ui/#graphs?" + new URLSearchParams({ graph, node, asOf, ...minute })
    console.info("Graph demo at", demoLink("home", "living"))
    console.info("Temperature group", demoLink("functions", "temp"))
    console.info("Inventory at", asOf, "· sample range", minute.start, "to", minute.end, "(exclusive)")
    console.info("PostgreSQL", n.config.postgres, "database and user lab")
    console.info("Read-only MCP", readonly, "· Streamable HTTP, loopback only, no token")
    console.info("Try asking in database lab at", asOf)
    console.info("  Give me all the measurements in the living room.")
    console.info("  Give me all temp sensors.")
    console.info("  Average living-room temperatures per minute using the sample range above.")
    console.info("Press Ctrl+C to remove just this demo. Rerun npm --prefix api run demo:graphs to reset.")
    await new Promise((resolve) => {
      process.once("SIGINT", resolve)
      process.once("SIGTERM", resolve)
    })
  } else {
    const r = await open(viewer),
      e = await open(editor),
      only = await open(catalog)
    const tools = async (client) => (await client.listTools()).tools.map((t) => t.name)
    assert((await tools(c)).includes("apply_graph_changes"))
    assert(!(await tools(r)).includes("apply_graph_changes"))
    assert(!(await tools(only)).includes("find_graph_nodes"))
    await assert.rejects(graphChange(r, a))
    await graphChange(e, a, true)
    await call(r, "find_graph_nodes", { database: "private", search: "temp" }, true)
    const help = await call(c, "get_sql_help", { topic: "graphs" })
    assert(help.topics[0].examples.some((t) => t.includes("GRAPH_TABLE")))
    const preview = await graphChange(c, { ...a, dryRun: true })
    assert.equal(preview.state, "PREVIEW")
    assert.match(preview.ddl, /CREATE PROPERTY GRAPH "home"/)
    const invalid = await graphChange(
      c,
      { ...a, measurements: [...a.measurements, { id: "fail", parent: "absent", signalId: "t1" }] },
      true
    )
    assert.match(invalid.issues[0].message, /measurements\[5\]/)
    await assert.rejects(graphChange(c, { ...a, bad: true }))
    await assert.rejects(graphChange(c, { ...a, unlinks: Array(2049).fill("a") }))
    assert.equal((await discover(c, "lab", "GRAPH")).length, 0)
    assert.equal((await pg.query("SELECT * FROM monsterdb.signals")).rows.length, 0)
    const mutations = async () =>
      (await gql(n, "SqlStatements", { first: 500, order: "NEWEST" })).items.filter(
        (row) => row.language === "MCP" && row.application === "apply_graph_changes"
      ).length
    const callsBefore = await mutations()
    const before = await seed()
    assert.equal(
      (await mutations()) - callsBefore,
      3,
      "one MCP mutation each for Home, Functions and the move"
    )
    await n.persist()
    await n.control("scan-start")
    const described = await describeOnly(pg, await load("minute.sql"))
    assert.deepEqual(described.parameters, [25, 25, 1184, 1184])
    assert.deepEqual(described.fields, ["minute", "signal_id", "series_key", "unit", "samples", "mean_c"])
    const describedScan = await n.control("scan-finish")
    assert.equal(describedScan.files, 0, JSON.stringify(describedScan))
    console.info("PASS one tool call per edit, PostgreSQL Describe with no sample reads")
    assert.equal((await graphChange(c, a)).commitIndex, before.commitIndex)
    assert.equal((await graphChange(c, { ...a, description: "changed" }, true)).state, "REJECTED")
    assert.equal((await graphChange(c, { ...move, requestId: randomUUID() }, true)).state, "REJECTED")
    const receipt = await call(c, "get_operation", { ...db, requestId: a.requestId })
    assert.equal(receipt.graph.definitionId, before.definitionId)
    assert.equal((await discover(c, "lab", "GRAPH", 1)).length, 2)
    assert(!(await discover(c, "lab", "RELATIONAL")).some((i) => i.name.startsWith("__mdb_")))
    const def = (await call(only, "describe_object", { ...db, kind: "GRAPH", name: "home" })).items[0]
    assert.equal(def.vertex.key, "id")
    assert(!JSON.stringify(def).includes("Living Room"))
    const room = await call(c, "find_graph_nodes", { ...db, search: "Living Room", asOf })
    assert.equal(room.items[0].nodeId, "living")
    assert.equal(room.ambiguous, false)
    const temperatures = await call(c, "find_graph_nodes", { ...db, search: "temp sensors", asOf })
    assert.equal(temperatures.items[0].nodeId, "temp")
    assert.equal((await read(n, "PreviewBinding", { binding: a.signals[0].binding })).overlaps[0], "t1")
    const current = await read(n, "Neighborhood", { ...living, asOf, maxDepth: 1 })
    assert.equal(current.items.length, 4)
    assert.equal(current.edges.length, 3)
    const first = await resolve(c, { selectors: [temp], pageSize: 1 })
    const second = await resolve(c, { selectors: [temp], pageSize: 1, cursor: first.nextCursor })
    assert.equal(first.observedAt, second.observedAt)
    assert.notEqual(first.items[0].id, second.items[0].id)
    await call(r, "resolve_graph_measurements", { ...db, selectors: [temp], cursor: first.nextCursor }, true)
    const both = await resolve(c, await fixture("resolve"))
    const explain = await graphQuery(c, both.templates[1], "lab", "explain_sql")
    assert(explain.plan.operators.length)
    console.info("PASS managed creation, dry run, atomic rejection, discovery, permissions, cursors, EXPLAIN")
    await verify(n, pg, c)
    const avg = await pg.query({
      name: "graph_average",
      text: await load("minute.sql"),
      values: ["living", "temp", minute.start, minute.end],
    })
    assert.equal(+avg.rows[0].mean_c, 20)
    const log = await gql(n, "SqlStatements", { first: 500, order: "NEWEST" })
    const calls = log.items.filter(
      (row) => row.language === "MCP" && row.application === "apply_graph_changes"
    )
    assert(calls.length >= 6)
    assert(!JSON.stringify(calls).includes("D1 temperature"))
    assert(log.items.some((i) => i.language === "SQL" && i.statement.includes("GRAPH_TABLE")))
    console.info("PASS home and functional inventories, chart oracles, generated SQL and query logs")
    await n.persist()
    await pg.end()
    await close()
    await n.kill()
    await startChecked(n, false)
    pg = await n.pg()
    c = await open(owner)
    await verify(n, pg, c)
    assert.equal((await graphChange(c, a)).definitionId, before.definitionId)
    assert.equal((await pg.query("SELECT * FROM monsterdb.signals")).rows.length, 5)
    const patch = {
      graphId: "functions",
      expectedRevision: "1",
      effectiveAt: "2026-01-01T12:00:15Z",
      unlinks: ["category-t1"],
    }
    const atomic = await graphChange(c, { ...patch, unlinks: ["category-t1", "missing"] }, true)
    assert.match(atomic.issues[0].message, /unlinks\[1\]/)
    assert.equal((await read(n, "Memberships", { signalId: "t1", asOf })).totalCount, 2)
    const normal = await open(editor)
    assert.equal((await graphChange(normal, patch)).state, "APPLIED")
    assert.equal((await read(n, "Memberships", { signalId: "t1", asOf })).totalCount, 1)
    assert.deepEqual(ids(await resolve(c, { selectors: [temp], asOf })), ["t2", "t4"])
    const stale = await call(
      c,
      "run_query",
      { ...db, statement: both.templates[1].statement, parameters: both.templates[1].parameters },
      true
    )
    assert.match(JSON.stringify(stale), /STALE_SELECTION|revision changed/)
    const fresh = await resolve(c, await fixture("resolve"))
    assert.equal(fresh.signalCount, 1)
    assert.equal((await graphQuery(c, fresh.templates[1])).rows.length, 0)
    await change(c, "lab", "DROP PROPERTY GRAPH functions")
    assert.equal((await pg.query("SELECT * FROM climate")).rows.length, 4)
    assert.equal((await pg.query("SELECT * FROM monsterdb.signals")).rows.length, 5)
    console.info(
      "PASS restart, retained operation receipts, atomic moves, independent unlink and fresh replay"
    )
    await script(pg, "plant")
    await script(pg, "plant-data")
    assert.equal(+(await pg.query(await load("power.sql"))).rows[0].mean_w, 10)
    await assert.rejects(pg.query("DROP TABLE links"))
    const ddl = (await load("plant.sql")).split("CREATE PROPERTY GRAPH ")[1].trim()
    const plan = await read(n, "NewMappedGraph", {
      requestId: randomUUID(),
      statement: "CREATE PROPERTY GRAPH " + ddl.replace(/^plant/, '"Sub Station"'),
      expectedRevision: "ABSENT",
      dryRun: true,
    })
    assert.equal(plan.state, "PREVIEW")
    await change(c, "lab", "CREATE PROPERTY GRAPH " + ddl.replace(/^plant/, '"Sub Station"'))
    const mapped = await gql(n, "Graph", { databaseId: "db-lab", graphId: "Sub Station" })
    assert.equal(mapped.managed, false)
    const dropped = await read(n, "DropGraph", {
      requestId: randomUUID(),
      graphId: mapped.graphId,
      definitionId: mapped.id,
      expectedRevision: mapped.revision,
    })
    assert.equal(dropped.state, "APPLIED")
    assert.equal((await pg.query("SELECT * FROM assets")).rows.length, 3)
    console.info("PASS SQL mapped topology, management preview/drop, MCP DDL and temporal connectivity")
    const inline = await graphChange(c, {
      graph: "spares",
      mode: "TREE",
      createIfMissing: true,
      expectedRevision: "ABSENT",
      root: "spares",
      nodes: [{ id: "spares", name: "Unclassified" }],
      effectiveAt: minute.start,
      measurements: [
        {
          parent: "spares",
          id: "reserve",
          newSignal: {
            id: "test-standby",
            name: "Standby watts",
            unit: "W",
            binding: {
              source: "Meter_Input.Watt",
              field: "value",
              tags: [{ name: "Type", value: "standby" }],
            },
          },
        },
      ],
    })
    assert.deepEqual(inline.signalIds, ["test-standby"])
    assert.equal(inline.state, "APPLIED")
    const result = await resolve(c, { selectors: [{ graphId: "spares", nodeId: "spares" }], ...minute })
    assert.equal(result.unmappedCount, 1)
    assert.deepEqual(result.unmappedSignalIds, ["test-standby"])
    assert.equal((await graphQuery(c, result.templates[1])).rows.length, 0)
    console.info(
      "PASS inline binding on an existing measurement, missing device and a bounded silent channel"
    )
  }
} finally {
  await close()
  await lab.close()
}
