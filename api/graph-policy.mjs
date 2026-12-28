// Authorization, transport boundaries, concurrent delivery and query budgets.
import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { print } from "graphql"
import { Lab, until } from "./lab.mjs"
import { call, connect, secret, grant, reader, writer, listener } from "./mcp-client.mjs"
import { operations, gql, read, setup, asOf, minute, living, ids, temp, replay } from "./graph-lab.mjs"

const site = "https://graph-reader.example"
const lab = await Lab.create({ size: 1, settings: { graphql: { allowed_origins: [site] } } })
const [n] = lab.nodes
const db = { database: "lab" }
const user = secret(),
  catalog = secret(),
  limited = secret(),
  observer = secret()
const endpoint = await listener(n, [
  grant("user", user, writer),
  grant("definitions", catalog, ["catalog.read"]),
  grant("limited", limited, reader, ["second"]),
  grant("observer", observer, reader),
])
const clients = []
const open = async (key) => {
  const c = await connect(endpoint, key)
  clients.push(c)
  return c
}
const at = "2026-01-03T00:00:00Z"
const databaseId = "db-lab"
const apply = (changes) => read(n, "ApplyGraph", { requestId: randomUUID(), ...changes })
const details = (graphId = "home") => gql(n, "Graph", { databaseId, graphId })
const select = (overrides = {}) => read(n, "ResolveGraph", { selectors: [living], asOf, ...overrides })
const creation = {
  graph: "office",
  mode: "TREE",
  expectedRevision: "ABSENT",
  createIfMissing: true,
  root: "floor",
  nodes: [
    { id: "floor", name: "Floor" },
    { id: "meeting", name: "Living Room", aliases: ["Conference"] },
  ],
  edges: [{ id: "edge", from: "floor", to: "meeting" }],
  effectiveAt: minute.start,
}
async function cross(operation, body, origin = site) {
  return fetch(n.admin + "/graphql", {
    method: "POST",
    headers: { origin, "content-type": "application/json" },
    body: JSON.stringify({
      query: print(operations[operation]),
      operationName: operation,
      variables: { input: { databaseId, ...body } },
    }),
  })
}
try {
  await lab.start()
  const pg = await setup(n)
  await pg.query("CREATE DATABASE second")
  const [admin, only, outside, view] = await Promise.all([user, catalog, limited, observer].map(open))
  const lookup = (c) => call(c, "describe_object", { ...db, kind: "GRAPH", name: "home" })
  const description = (await lookup(only)).items[0]
  assert(!("registryRevision" in description))
  assert(!JSON.stringify(description).includes("Living Room"))
  const supplied = (await lookup(view)).items[0]
  assert.equal(supplied.revision, "1")
  assert.equal(supplied.id, (await details()).id)
  assert.equal(supplied.registryRevision, (await details()).registryRevision)
  assert.equal((await cross("GraphNodes", { graphId: "home", asOf }, "https://foreign.example")).status, 403)
  const allowed = await (await cross("GraphNodes", { graphId: "home", asOf })).json()
  assert(allowed.data.graphNodes.items.find((m) => m.name === "Living Room"))
  const deviceFilter = { graphId: "home", asOf, deviceId: "D1" }
  const channels = (page) => page.items.map((node) => node.signalId).sort()
  assert.deepEqual(channels(await read(n, "GraphNodes", deviceFilter)), ["h1", "t1"])
  assert.deepEqual(channels(await call(view, "find_graph_nodes", { ...db, ...deviceFilter, search: "D1" })), [
    "h1",
    "t1",
  ])
  assert.deepEqual(
    channels(await read(n, "GraphNodes", { ...deviceFilter, asOf: "2025-01-01T00:00:00Z" })),
    []
  )
  const denied = await cross("ApplyGraph", { ...creation, requestId: randomUUID() })
  assert(denied.status === 403 || (await denied.json()).errors?.length)
  const look = await call(outside, "find_graph_nodes", { database: "second", search: "D1" })
  assert.equal(look.totalCount, 0)
  for (const [name, args] of [
    ["resolve_graph_measurements", { selectors: [living] }],
    ["find_graph_nodes", { search: "D1" }],
    ["describe_object", { kind: "GRAPH", name: "home" }],
  ]) {
    const unknown = await call(outside, name, { ...db, ...args }, true)
    assert(!JSON.stringify(unknown).includes("Living Room"))
  }
  assert.equal((await gql(n, "Graphs", { databaseId })).totalCount, 2)
  const resource = await admin.readResource({ uri: "monsterdb://sql/graphs" })
  assert.match(resource.contents[0].text, /CREATE PROPERTY GRAPH/)
  console.log("PASS graph permissions across MCP scopes, native databases and cross-origin GraphQL")
  const requestId = "office-new"
  const create = { ...creation, requestId }
  const a = await apply(create)
  assert.equal(a.state, "APPLIED", JSON.stringify(a))
  assert.equal(
    (await gql(n, "CheckGraphOperation", { requestId, graphDatabaseId: databaseId })).graph.definitionId,
    a.graph.definitionId
  )
  assert.equal(await gql(n, "CheckGraphOperation", { requestId, graphDatabaseId: "db-second" }), null)
  const b = await apply({ ...create, databaseId: "db-second" })
  assert.equal(b.state, "APPLIED", JSON.stringify(b))
  assert.notEqual(a.graph.definitionId, b.graph.definitionId)
  assert.equal((await apply(create)).commitIndex, a.commitIndex)
  assert.equal((await apply({ ...create, description: "changed" })).state, "REJECTED")
  assert.equal(
    (await call(admin, "find_graph_nodes", { ...db, search: "Living Room", asOf })).ambiguous,
    true
  )
  const alias = await call(admin, "find_graph_nodes", { ...db, search: "conference", asOf })
  assert.equal(alias.items[0].graphId, "office")
  const before = await select({ first: 1 })
  const crossGraph = (await select({ selectors: [living, { graphId: "office", nodeId: "floor" }] }))
    .templates[0]
  const wrapped = { ...crossGraph, statement: "SELECT * FROM (" + crossGraph.statement + ") AS visible" }
  assert.equal((await replay(pg, wrapped)).length, 3)
  assert(before.pageInfo.hasNextPage)
  const rename = (name) =>
    apply({
      graphId: "office",
      definitionId: a.graph.definitionId,
      expectedRevision: a.graph.revision,
      renames: [{ id: "meeting", name }],
    })
  const race = await Promise.all([rename("New A"), rename("New B")])
  assert.deepEqual(race.map((r) => r.state).sort(), ["APPLIED", "REJECTED"])
  await assert.rejects(select({ first: 1, after: before.pageInfo.endCursor }), /cursor/i)
  // Page cursors are local to the observation. Portable generated SQL
  // checks only the selected projections and bindings. Wrapping the SQL
  // disables the selector optimization and must still retain the guard.
  assert.equal((await replay(pg, before.templates[0])).length, 3)
  await assert.rejects(replay(pg, crossGraph), /revision changed/)
  await assert.rejects(replay(pg, wrapped), /revision changed/)
  await pg.query("DROP PROPERTY GRAPH office")
  const replacement = await apply(creation)
  assert.notEqual(replacement.graph.definitionId, a.graph.definitionId)
  assert.equal((await rename("stale")).state, "REJECTED")
  console.log(
    "PASS database-specific receipts, duplicate request IDs, ambiguous alias, edit race, stale cursor and replacement identity"
  )
  // A mapped projection is backed by ordinary SQL rows. Its guard must
  // follow the caller's transaction, including an uncommitted reassignment.
  await pg.query("CREATE TABLE equipment (id TEXT PRIMARY KEY,signal_id TEXT)")
  await pg.query("CREATE TABLE wires (id TEXT PRIMARY KEY,src TEXT,dst TEXT)")
  await pg.query("INSERT INTO equipment VALUES ('a',NULL),('b','t1'),('c','t2')")
  await pg.query("INSERT INTO wires VALUES ('e','a','b')")
  await pg.query(`CREATE PROPERTY GRAPH circuit
    VERTEX TABLES (equipment KEY (id) LABEL machine PROPERTIES (id, signal_id))
    EDGE TABLES (wires KEY (id) SOURCE KEY (src) REFERENCES equipment (id)
      DESTINATION KEY (dst) REFERENCES equipment (id) LABEL feeds PROPERTIES (id))`)
  const circuit = () => select({ selectors: [{ graphId: "circuit", nodeId: "a" }] })
  const inventory = (await circuit()).templates[0]
  assert.equal((await replay(pg, inventory))[0][0], "t1")
  const changeWire = "UPDATE wires SET dst='c' WHERE id='e'"
  await pg.query("BEGIN")
  await pg.query(changeWire)
  assert.deepEqual(ids(await circuit()), ["t1"])
  await assert.rejects(replay(pg, inventory), /revision changed/)
  await pg.query("ROLLBACK")
  assert.equal((await replay(pg, inventory))[0][0], "t1")
  await pg.query(changeWire)
  await assert.rejects(replay(pg, inventory), /revision changed/)
  assert.deepEqual(ids(await circuit()), ["t2"])
  console.log("PASS mapped SQL replay checks transaction-local changes, rollback and committed reassignment")
  for (const bad of [
    { start: minute.start },
    { freezeAt: asOf },
    { selectors: [] },
    { selectors: [{ ...living, maxDepth: 0 }] },
    { selectors: [{ ...living, maxDepth: 33 }] },
    { asOf: "invalid" },
  ])
    await assert.rejects(select(bad))
  for (const option of [
    { edges: [{ from: "floor", to: "floor" }] },
    { nodes: [{ name: "X", id: "x", properties: "42" }] },
    { nodes: [{ name: "invalid", id: "x", validFrom: at, validTo: at }] },
    { edges: [{ from: "floor", to: "meeting", validFrom: at }] },
    { edges: [{ from: "meeting", to: "floor", validFrom: at }] },
    { nodes: [{ name: "too large", id: "x", properties: JSON.stringify({ value: "A".repeat(16500) }) }] },
  ]) {
    const res = await apply({ graphId: "office", expectedRevision: "1", ...option })
    assert.equal(res.state, "REJECTED", JSON.stringify(res))
  }
  const graphId = "loops"
  const cycle = await apply({
    ...creation,
    graph: graphId,
    mode: "NETWORK",
    edges: Array.from({ length: 8 }, (_, i) => ({ id: "l" + i, from: "floor", to: "floor" })),
  })
  assert.equal(cycle.state, "APPLIED", JSON.stringify(cycle))
  const statement =
    "SELECT count(*) FROM GRAPH_TABLE(loops MATCH (a)-[e]->{1,32}(b) COLUMNS (a.id AS root, count(e.id) AS len)) matches"
  const submit = (timeoutMs) =>
    read(n, "Execute", { requestId: randomUUID(), language: "SQL", statement, timeoutMs })
  const poll = (id) =>
    until(
      async () => {
        const r = await gql(n, "Poll", { id })
        return ["QUEUED", "RUNNING"].includes(r.state) ? null : r
      },
      10000,
      "graph job cancellation"
    )
  const timed = await submit(1)
  const failed = await poll(timed.id)
  assert(["FAILED", "CANCELLED", "TIMED_OUT"].includes(failed.state), JSON.stringify(failed))
  assert(!failed.truncated)
  const busy = await submit(10000)
  await gql(n, "Cancel", { id: busy.id })
  assert.equal((await poll(busy.id)).state, "CANCELLED")
  for (let i = 0; i < 5; i++) assert.deepEqual(ids(await select({ selectors: [temp] })), ["t1", "t2", "t4"])
  assert.equal((await pg.query("SELECT 1")).rowCount, 1)
  console.log("PASS validation, scheduled cycles, timeout, cancellation and repeated healthy reads")
} finally {
  await Promise.allSettled(clients.map((c) => c.close()))
  await lab.close()
}
