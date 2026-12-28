// Shared by the browser, protocol, replication and SCADA graph tests.
import assert from "node:assert/strict"
import { readFile } from "node:fs/promises"
import { randomUUID } from "node:crypto"
import { parse, print, separateOperations } from "graphql"
import { root, until } from "./lab.mjs"
import { join } from "node:path"
import { call, query } from "./mcp-client.mjs"

export const load = (name) => readFile(join(root, "tests/graph/fixtures", name), "utf8")
export const fixture = async (name) => JSON.parse(await load(name + ".json"))
export const operations = separateOperations(
  parse(await readFile(join(root, "api/examples/dashboard.graphql"), "utf8"))
)
export async function gql(n, name, variables = {}) {
  const res = await n.data(print(operations[name]), variables, name)
  return Object.values(res)[0]
}
export const labDB = "db-lab"
export const read = (n, name, args = {}) => gql(n, name, { input: { databaseId: labDB, ...args } })
export const asOf = "2026-01-01T12:00:29Z"
export const cutoff = "2026-01-01T12:00:30Z"
export const minute = { start: "2026-01-01T12:00:00Z", end: "2026-01-01T12:01:00Z" }
export const living = { graphId: "home", nodeId: "living" }
export const temp = { graphId: "functions", nodeId: "temp" }
export const kitchen = { graphId: "home", nodeId: "kitchen" }
export function asInput({ database = "lab", ...args }) {
  return { databaseId: "db-" + database, ...args }
}
export const graphChange = (c, a, fail = false) =>
  call(c, "apply_graph_changes", { database: "lab", requestId: randomUUID(), ...a }, fail)
export const resolve = (c, a) => call(c, "resolve_graph_measurements", { database: "lab", ...a })
export const graphQuery = (c, t, db = "lab", tool = "run_query", more = {}) =>
  query(c, { database: db, statement: t.statement, parameters: t.parameters, ...more }, tool)
export const home = async () => ({ ...(await fixture("home")), signals: await fixture("signals") })
export async function script(pg, file) {
  const sql = await load(file + ".sql")
  for (const stmt of sql.trim().split(/;\s*(?=\n|$)/)) if (stmt.trim()) await pg.query(stmt)
}
export async function setup(n) {
  const pg = await n.pg()
  await script(pg, "sources")
  const r = await read(n, "ApplyGraph", asInput(await home()))
  assert.equal(r.state, "APPLIED", JSON.stringify(r))
  assert.equal((await read(n, "ApplyGraph", asInput(await fixture("functions")))).state, "APPLIED")
  return pg
}
export async function job(n, { statement, parameters = [] }, db = labDB) {
  let j = await read(n, "Execute", {
    databaseId: db,
    statement,
    parameters,
    requestId: randomUUID(),
    language: "SQL",
    timeoutMs: 25000,
  })
  const id = j.id
  j = await until(
    async () => {
      j = await gql(n, "Poll", { id })
      return ["QUEUED", "RUNNING"].includes(j.state) ? null : j
    },
    30000,
    "graph SQL job"
  )
  assert.equal(j.state, "SUCCEEDED", JSON.stringify(j.issue))
  assert(!j.truncated)
  const rows = []
  let after
  do {
    const page = await gql(n, "Results", { id, after })
    rows.push(...page.rows)
    after = page.pageInfo.hasNextPage ? page.pageInfo.endCursor : null
  } while (after)
  return rows
}
export const ids = (page) => page.items.map((i) => i.id).sort()
export const averages = (rows) => rows.map((r) => [r[1], Number(r[4]), Number(r[5])]).sort()
export async function replay(pg, t) {
  return (await pg.query({ text: t.statement, values: t.parameters.map((v) => v.value), rowMode: "array" }))
    .rows
}
export async function verify(n, pg, c) {
  const cases = [
    [[living], asOf, "ANY", "SIGNAL", ["h1", "p3", "t1"]],
    [[living], cutoff, "ANY", "SIGNAL", ["p3"]],
    [[temp], cutoff, "ANY", "DEVICE", ["D1", "D2", "D4"]],
    [[temp], asOf, "ANY", "DEVICE", ["D1", "D2", "D4"]],
    [[living, temp], asOf, "ALL", "SIGNAL", ["t1"]],
    [[living, temp], cutoff, "ALL", "SIGNAL", []],
    [[living, temp], asOf, "ANY", "SIGNAL", ["h1", "p3", "t1", "t2", "t4"]],
  ]
  for (const [selectors, at, combine, resultKind, expected] of cases) {
    const args = { selectors, combine, resultKind, asOf: at }
    const result = await read(n, "ResolveGraph", args)
    assert.deepEqual(ids(result), expected)
    if (resultKind === "DEVICE")
      assert.deepEqual(
        result.items.map((d) => d.signals.map((s) => s.id)),
        [["t1"], ["t2"], ["t4"]]
      )
    const sql = await replay(pg, result.templates[0])
    assert.deepEqual(sql.map((r) => r[0]).sort(), expected)
    if (!c) continue
    let cursor
    const gathered = []
    do {
      const p = await resolve(c, { ...args, pageSize: 1, ...(cursor ? { cursor } : {}) })
      assert.equal(p.totalCount, expected.length)
      assert(p.elapsedMs >= 0)
      gathered.push(...ids(p))
      cursor = p.nextCursor
    } while (cursor)
    assert.deepEqual(gathered, expected)
  }
  for (const [selectors, freezeAt, expected] of [
    [[living, temp], null, [["t1", 1, 20]]],
    [[living, temp], asOf, [["t1", 2, 21]]],
    [
      [kitchen, temp],
      null,
      [
        ["t1", 1, 22],
        ["t2", 2, 18.5],
      ],
    ],
    [
      [temp],
      null,
      [
        ["t1", 2, 21],
        ["t2", 2, 18.5],
        ["t4", 2, 16.5],
      ],
    ],
  ]) {
    const args = { selectors, combine: "ALL", ...minute, ...(freezeAt ? { freezeAt } : {}) }
    const result = await read(n, "ResolveGraph", args)
    const t = result.templates.find((t) => t.kind === "SAMPLES")
    assert.equal(t.statement.match(/GRAPH_TABLE/g).length, selectors.length)
    assert.equal(t.parameters.length, selectors.length + 2 + Number(!!freezeAt))
    assert.deepEqual(averages(await replay(pg, t)), expected)
    assert.deepEqual(averages(await job(n, t)), expected)
    if (c) {
      const via = await resolve(c, args)
      assert.equal(via.templates[1].statement, t.statement)
      const sample = await graphQuery(c, via.templates[1])
      assert.deepEqual(averages(sample.rows), expected)
    }
  }
  const m = await read(n, "Memberships", { signalId: "t1", asOf })
  assert.deepEqual(m.items.map((i) => i.path[1]).sort(), ["living", "temp"])
  const changed = await read(n, "Memberships", { signalId: "t1", asOf: cutoff })
  assert.deepEqual(changed.items.map((i) => i.path[1]).sort(), ["kitchen", "temp"])
}
