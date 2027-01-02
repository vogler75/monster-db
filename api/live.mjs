// Run all public operations through HTTP/WebSocket against a real cluster.
import assert from "node:assert/strict"
import { readFile } from "node:fs/promises"
import { randomUUID } from "node:crypto"
import { setTimeout as delay } from "node:timers/promises"
import {
  buildSchema,
  buildClientSchema,
  getIntrospectionQuery,
  parse,
  print,
  separateOperations,
  printSchema,
  lexicographicSortSchema,
} from "graphql"
import { fixture, testLab, until, subscribeOnce } from "./lab.mjs"
import { asInput, fixture as graphFixture, home, load as graphFile, script } from "./graph-lab.mjs"

const load = (path) => readFile(new URL(path, import.meta.url), "utf8")
const operations = separateOperations(parse(await load("examples/dashboard.graphql")))
const variables = JSON.parse(await load("examples/variables.json"))
const used = new Set()
function operation(name) {
  used.add(name)
  return print(operations[name])
}
async function call(n, name, vars = variables[name]) {
  const result = await n.data(operation(name), vars, name)
  if (Object.keys(result).length === 1) return Object.values(result)[0]
  return result
}
function applied(receipt) {
  assert.equal(receipt.state, "APPLIED", JSON.stringify(receipt))
  assert.ok(BigInt(receipt.commitIndex) > 0n)
  return receipt
}
async function execute(owner, reader, statement, options = {}) {
  const input = { requestId: randomUUID(), language: "SQL", databaseId: "db-lab", statement, ...options }
  const job = await call(owner, "Execute", { input })
  const done = await until(
    async () => {
      const result = await call(reader, "Poll", { id: job.id })
      return ["SUCCEEDED", "FAILED", "CANCELLED"].includes(result.state) && result
    },
    20000,
    "query completion"
  )
  return done
}
async function result(a, b, sql, options = {}) {
  const job = await execute(a, b, sql, options)
  assert.equal(job.state, "SUCCEEDED", JSON.stringify(job))
  const page = await call(b, "Results", { id: job.id })
  assert.equal(page.jobId, job.id)
  return page
}
const subscribe = (n, name, variables) => subscribeOnce(n, name, operation(name), variables)
async function contract(n) {
  const contract = buildSchema(await load("schema.graphql"))
  const exported = buildClientSchema(await n.data(getIntrospectionQuery()))
  const api = (s) =>
    printSchema(lexicographicSortSchema(s))
      .replace(/"""[\s\S]*?"""/g, "")
      .replace(/"[^"]*"/g, "")
      .replace(/\s+/g, " ")
      .trim()
  assert.equal(api(exported), api(contract))
}
await testLab(async (lab, leader) => {
  const [a, b] = lab.live().filter((n) => n !== leader)
  await contract(a)
  console.info("GraphQL introspection matches api/schema.graphql")
  const dash = await call(a, "Dashboard")
  assert.equal(dash.activeActive, null)
  await assert.rejects(subscribe(a, "ActiveActiveChanged"), /not in active-active mode/)
  for (const name of [
    "ActiveActiveIncidents",
    "ActiveActiveBatch",
    "SetActiveActivePaused",
    "DeclareWriterLost",
  ]) {
    const rejected = await a.graphql(operation(name), variables[name], name)
    assert.match(rejected.errors[0].message, /not in active-active mode/)
  }
  assert.equal(dash.redundancy, null)
  assert.equal(await call(a, "PairOperation"), null)
  await assert.rejects(subscribe(a, "PairChanged"), /no longer available/)
  for (const name of ["SwitchActive", "PromotePassive", "ConfirmActive", "PairSettings"]) {
    const rejected = await a.graphql(operation(name), variables[name], name)
    assert.match(rejected.errors[0].message, /pair mode required/)
  }
  assert.equal(dash.localNode.id, String(a.id))
  assert.equal(dash.cluster.leaderId, String(leader.id))
  assert.equal(dash.cluster.quorum, "AVAILABLE")
  assert.equal(dash.cluster.requiredDurableCopies, 2)
  assert.equal(dash.cluster.nodes.length, 3)
  assert.ok(
    dash.cluster.nodes.every((n) => n.health === "HEALTHY"),
    JSON.stringify(dash.cluster)
  )
  assert.ok(dash.capabilities.subscriptions)
  assert.equal((await subscribe(b, "WatchCluster")).quorum, "AVAILABLE")
  await until(
    async () => {
      const items = await call(a, "NodeHistory", {
        id: String(b.id),
        from: new Date(Date.now() - 120000).toISOString(),
        to: new Date().toISOString(),
      })
      return items.some((item) => BigInt(item.memoryBytes) > 0n)
    },
    10000,
    "remote process samples"
  )
  const dbList = await call(b, "DatabaseList")
  assert.equal(dbList.items[0].catalogRevision, "1")
  const otherDb = applied(await call(b, "NewDatabase", { input: { requestId: "req-db", name: "native" } }))
  const created = applied(await call(a, "NewTable"))
  assert.deepEqual(await call(leader, "NewTable"), created, "a retry returned a different receipt")
  assert.deepEqual(await call(b, "CheckOperation", { requestId: created.requestId }), created)
  const different = await call(b, "NewTable", { input: { ...variables.NewTable.input, name: "other" } })
  assert.equal(different.state, "REJECTED")
  assert.match(different.issues[0].message, /request ID/)
  const extended = applied(
    await call(b, "ExtendTable", { input: { ...variables.ExtendTable.input, tableId: created.resourceId } })
  )
  const table = await call(a, "InspectTable", { id: created.resourceId })
  const inventory = await call(a, "TableSegments", { id: created.resourceId })
  assert.equal(inventory.totalCount, "0")
  assert.equal(inventory.totalBytes, "0")
  assert.deepEqual(inventory.items, [])
  assert.equal(inventory.totalRows, "0")
  assert.equal(inventory.minTime, null)
  const ids = Object.fromEntries(table.columns.map((c) => [c.name, c.id]))
  assert.deepEqual(table.primaryKey, [ids.device_id, ids.recorded_at])
  assert.equal(table.indexes[0].state, "READY")
  assert.equal(table.revision, extended.revision)
  const view = {
    ...variables.PublishMeasurement.input,
    tableId: created.resourceId,
    expectedTableRevision: table.revision,
    timeColumnId: ids.recorded_at,
    tags: [{ columnId: ids.device_id, alias: "machine" }],
    fields: [
      { columnId: ids.temp_c, alias: "temperature" },
      { columnId: ids.bar, alias: "pressure" },
    ],
  }
  const bad = await call(a, "PublishMeasurement", { input: { ...view, tags: [], requestId: "no-key" } })
  assert.equal(bad.state, "REJECTED")
  assert.deepEqual(bad, await call(b, "CheckOperation", { requestId: "no-key" }))
  const published = applied(await call(a, "PublishMeasurement", { input: view }))
  const catalog = await call(leader, "ExploreDatabase")
  assert.equal(catalog.tables.items.length, 1)
  assert.equal(catalog.measurements.items[0].readOnly, true)
  const pg = await b.pg()
  await pg.query(
    "INSERT INTO sensor_log(device_id, recorded_at, temp_c, bar) VALUES ('M7','2025-01-01T00:00:00Z',20,4.0), ('M7','2025-01-01T00:00:30Z',22,4.1), ('M7','2025-01-01T00:01:00Z',24,4.2), ('M8','2025-01-01T00:00:00Z',30,5.0)"
  )
  const rollup = (await fixture("rollup.influxql")).trim()
  const reading = async () => (await a.influx(rollup)).results[0].series[0].values
  const expected = [
    [1735689600000, 21],
    [1735689660000, 24],
    [1735689720000, null],
  ]
  assert.deepEqual(await reading(), expected)
  const lp = await fetch(a.http + "/write?db=lab&precision=s", {
    method: "POST",
    body: await fixture("readings.lp"),
  })
  assert(!lp.ok, "read-only mapping permitted Line Protocol")
  await pg.query("BEGIN")
  await pg.query("UPDATE sensor_log SET temp_c=$1 WHERE temp_c=20", [30])
  assert.deepEqual(await reading(), expected)
  await pg.query("ROLLBACK")
  assert.deepEqual(await reading(), expected)
  await pg.query("UPDATE sensor_log SET temp_c=30 WHERE temp_c=20")
  assert.equal((await reading())[0][1], 26)
  await pg.query("UPDATE sensor_log SET temp_c=20 WHERE temp_c=30 AND device_id='M7'")
  const typed = await result(a, b, variables.Execute.input.statement, {
    parameters: variables.Execute.input.parameters,
  })
  assert.deepEqual(
    typed.rows.map((r) => r[1]),
    [20, 22, 24]
  )
  const windows = await result(a, b, rollup, { language: "INFLUXQL" })
  assert.deepEqual(
    windows.rows.map(([ts, v]) => [Date.parse(ts), v]),
    expected
  )
  const prom = await result(b, a, 'readings_temperature{machine="M7"}', {
    language: "PROMQL",
    evaluationTime: "2025-01-01T00:01:00Z",
  })
  assert.equal(prom.rows[0][1], 24)
  const mapped = JSON.parse(await load("examples/series.json"))
  mapped.input.databaseId = otherDb.resourceId
  const native = applied(await call(a, "NewTable", mapped)).resourceId
  await leader.lp(await fixture("readings.lp"), "s", "native")
  assert.deepEqual((await b.influx(rollup, "ms", "native")).results[0].series[0].values, expected)
  const counted = [{ period: "2025-01", rowCount: "4" }]
  const months = async () => (await call(a, "RowsOverTime", { id: native, interval: "MONTH" })).buckets
  assert.deepEqual(await months(), counted, "pending writes must be counted")
  await a.persist()
  assert.deepEqual(await months(), counted)
  const day = await call(a, "RowsOverTime", { id: native, interval: null, within: "2025-01" })
  assert.deepEqual([day.interval, day.buckets], ["DAY", [{ period: "2025-01-01", rowCount: "4" }]])
  const relational = await a.graphql(operation("RowsOverTime"), { id: created.resourceId })
  assert.equal(relational.errors[0].extensions.code, "22023")
  const stored = (await call(a, "TableSegments", { id: native })).items[0]
  const found = await call(a, "TableSegments", { id: native, within: "2025-01-01" })
  assert.equal(found.items[0].fileName, stored.fileName)
  assert.equal((await call(a, "TableSegments", { id: native, within: "2024" })).totalCount, "0")
  const periods = await call(a, "SegmentPeriods", { id: native, within: "2025" })
  assert.deepEqual(periods, {
    undatedCount: "0",
    periods: [{ period: "2025-01", fileCount: "1", sizeBytes: stored.sizeBytes, rowCount: "4" }],
  })
  const layout = await call(a, "SegmentLayout", { id: native, file: stored.fileName })
  assert.equal(layout.rowCount, "4")
  assert(layout.columns.some((c) => c.name === "__mdb_key"))
  const raw = await fetch(a.admin + "/tables/" + native + "/files/" + stored.fileName)
  assert.equal(raw.status, 200)
  assert.equal(String((await raw.arrayBuffer()).byteLength), stored.sizeBytes)
  const range = {
    requestId: "export",
    tableId: native,
    from: "2025-01-01T00:00:00Z",
    to: "2025-01-01T00:01:00Z",
  }
  const started = await call(a, "ExportRange", { input: range })
  assert.equal((await call(a, "ExportRange", { input: range })).id, started.id)
  const exported = await until(
    async () => {
      const job = await call(a, "ExportStatus", { id: started.id })
      return job.state !== "RUNNING" && job
    },
    10000,
    "export completion"
  )
  assert.equal(exported.state, "SUCCEEDED", JSON.stringify(exported))
  assert.equal(exported.rowsWritten, "3", "the end of the range must be excluded")
  assert.equal(String((await readFile(exported.path)).length), exported.sizeBytes)
  assert.equal((await call(a, "CancelExport", { id: started.id })).state, "SUCCEEDED")
  assert.deepEqual(await call(b, "ExportStatus", { id: started.id }), exported, "any node finds the export")
  console.info("Row counts, Parquet file details, download and time-range export passed")
  const places = {
    requestId: "req-places",
    databaseId: otherDb.resourceId,
    name: "places",
    kind: "RELATIONAL",
    primaryKey: ["machine"],
    columns: ["machine", "site"].map((name) => ({ name, dataType: "TEXT", nullable: name === "site" })),
  }
  const revision = async () =>
    (await call(a, "DatabaseList")).items.find((d) => d.name === "native").catalogRevision
  const lookup = applied(
    await call(a, "NewTable", { input: { ...places, expectedCatalogRevision: await revision() } })
  )
  const column = async (id, name) =>
    (await call(b, "InspectTable", { id })).columns.find((c) => c.name === name).id
  const machine = await column(native, "machine")
  const temperature = await column(native, "temperature")
  const joined = {
    requestId: "req-joined",
    tableId: native,
    expectedTableRevision: (await call(a, "InspectTable", { id: native })).revision,
    measurement: "plant",
    timeColumnId: await column(native, "time"),
    fields: [{ columnId: temperature, alias: "temperature" }],
  }
  const alone = await call(a, "PublishMeasurement", { input: { ...joined, requestId: "req-alone" } })
  assert.equal(alone.state, "REJECTED", "a time series needs a lookup table")
  joined.lookup = {
    tableId: lookup.resourceId,
    expectedTableRevision: lookup.revision,
    keys: [{ columnId: machine, lookupColumnId: await column(lookup.resourceId, "machine") }],
    tags: [{ columnId: await column(lookup.resourceId, "site"), alias: "site" }],
  }
  applied(await call(b, "PublishMeasurement", { input: joined }))
  const listed = await call(b, "ExploreDatabase", { db: otherDb.resourceId })
  const plant = listed.measurements.items.find((m) => m.measurement === "plant")
  assert.deepEqual(plant.tags, [{ columnId: machine, alias: "machine" }])
  const { expectedTableRevision, ...definition } = joined.lookup
  assert.deepEqual(plant.lookup, { ...definition, keepUnmatched: true })
  assert.equal(listed.measurements.items.find((m) => m.measurement === "readings").lookup, null)
  const site = await b.pg("native")
  await site.query("INSERT INTO places VALUES('M7','Hall 1')")
  const placed = await a.influx("SELECT count(temperature) FROM plant GROUP BY site", "ms", "native")
  assert.deepEqual(
    placed.results[0].series.map((s) => [s.tags?.site, s.values[0][1]]),
    [
      [undefined, 1],
      ["Hall 1", 3],
    ]
  )
  console.info("Mapped and native series agree across SQL, Grafana queries, PromQL and GraphQL")
  const telemetry = JSON.parse(await load("examples/telemetry.json"))
  telemetry.input.expectedCatalogRevision = (await call(a, "DatabaseList")).items.find(
    (d) => d.name === "lab"
  ).catalogRevision
  const createdDoc = applied(await call(a, "NewTable", telemetry))
  const columns = (await call(b, "InspectTable", { id: createdDoc.resourceId })).columns
  assert.equal(columns[3].generatedJson.sourceColumnId, columns[2].id)
  const rows = Array.from(
    { length: 73 },
    (_, i) =>
      "('M7','" +
      new Date(1735689600000 + i).toISOString() +
      '\',\'{"data":{"temperature":' +
      i +
      '},"n":9007199254740993}\')'
  )
  await pg.query("INSERT INTO telemetry(machine,recorded_at,payload) VALUES " + rows.join(","))
  const sql =
    "SELECT payload, temp_c, payload -> 'missing' AS absent, 'null'::jsonb AS literal FROM telemetry ORDER BY recorded_at"
  const job = await execute(a, b, sql)
  assert.equal(job.state, "SUCCEEDED", JSON.stringify(job))
  assert.equal((await subscribe(b, "WatchQuery", { id: job.id })).state, "SUCCEEDED")
  const first = await call(b, "Results", { id: job.id })
  assert.equal(first.rows.length, 50)
  assert.equal(first.rows[0][2], null)
  assert.equal(first.rows[0][3], "null")
  assert.match(first.rows[0][0], /9007199254740993/)
  assert.equal(first.columns[0].dataType, "JSONB")
  const after = first.pageInfo.endCursor
  await pg.query("DELETE FROM telemetry WHERE temp_c>=50")
  await a.control("compact")
  const second = await call(leader, "Results", { id: job.id, after })
  assert.equal(second.pageInfo.hasNextPage, false)
  assert.deepEqual(
    [...first.rows, ...second.rows].map((r) => r[1]),
    Array.from({ length: 73 }, (_, i) => i)
  )
  const small = await execute(a, b, sql, { maxRows: 3 })
  assert.equal(small.truncated, true)
  assert.equal(small.rowsProduced, "3")
  const wrong = await b.graphql(operation("Results"), { id: small.id, after })
  assert.equal(wrong.errors[0].extensions.code, "STALE_CURSOR")
  const bound = await result(a, b, "SELECT $1::jsonb AS v, $2::json AS raw, $3::bigint AS n", {
    parameters: [
      { name: "1", dataType: "JSONB", value: '{"n":9007199254740993}' },
      { name: "2", dataType: "JSON", value: '  { "n":2, "n":3 } ' },
      { name: "3", dataType: "INT64", value: "9007199254740993" },
    ],
  })
  assert.deepEqual(bound.rows[0], ['{"n":9007199254740993}', '  { "n":2, "n":3 } ', "9007199254740993"])
  for (const statement of [
    "DELETE FROM telemetry",
    "SELECT 1; SELECT 2",
    "SELECT * FROM read_parquet('x')",
  ]) {
    const denied = await execute(a, b, statement)
    assert.equal(denied.state, "FAILED", JSON.stringify(denied))
  }
  const statement = (requestId, sql, parameters = []) =>
    call(a, "RunStatement", { input: { requestId, databaseId: "db-lab", statement: sql, parameters } })
  assert.equal(
    (await statement("w-1", "CREATE TABLE notes (id INT PRIMARY KEY, body TEXT)")).state,
    "APPLIED"
  )
  const values = [
    { name: "1", dataType: "INT32", value: 1 },
    { name: "2", dataType: "TEXT", value: "first" },
  ]
  const insert = "INSERT INTO notes VALUES ($1, $2)"
  const written = await statement("w-2", insert, values)
  assert.equal(written.commandTag, "INSERT 0 1", JSON.stringify(written))
  const retry = await statement("w-2", insert, values)
  assert.deepEqual([retry.state, retry.commitIndex], ["APPLIED", written.commitIndex])
  assert.equal((await statement("w-2", "DELETE FROM notes")).issues[0].code, "23505")
  assert.equal((await statement("w-3", insert, values)).state, "REJECTED")
  assert.equal((await call(b, "CheckOperation", { requestId: "w-2" })).state, "APPLIED")
  for (const sql of [
    "SELECT 1",
    "BEGIN",
    "DELETE FROM notes; DELETE FROM notes",
    "DELETE FROM notes RETURNING id",
  ])
    await assert.rejects(statement("w-4", sql), sql)
  assert.deepEqual((await result(a, b, "SELECT id, body FROM notes")).rows, [[1, "first"]])
  assert.equal((await statement("w-5", "DROP TABLE notes")).commandTag, "DROP TABLE")
  const busy = await call(a, "Execute", {
    input: {
      requestId: "req-busy",
      databaseId: "db-lab",
      language: "SQL",
      statement: "SELECT sum(value) FROM generate_series(1, 2000000000) AS x(value)",
    },
  })
  const active = await call(b, "RunningQueries")
  assert(
    active.items.some((j) => j.id === busy.id),
    JSON.stringify(active)
  )
  assert.equal((await call(b, "Cancel", { id: busy.id })).state, "CANCELLED")
  assert.equal((await call(a, "Poll", { id: busy.id })).state, "CANCELLED")
  await a.control("expire-jobs")
  assert.equal((await call(b, "Poll", { id: job.id })).state, "EXPIRED")
  console.info("Lossless JSON, snapshot pagination, cancellation, expiration and plan validation passed")
  const nodeScope = { scope: "NODE", nodeId: String(b.id) }
  const initial = await call(a, "Configuration", { target: nodeScope })
  const draft = {
    target: nodeScope,
    expectedRevision: initial.revision,
    changes: [{ key: "FLUSH_BATCH_BYTES", value: "1048576" }],
  }
  const preview = await call(leader, "PreviewConfiguration", { draft })
  assert.equal(preview.valid, true)
  assert.equal(
    (
      await call(b, "PreviewConfiguration", {
        draft: { ...draft, changes: [{ key: "FLUSH_BATCH_BYTES", value: "1" }] },
      })
    ).valid,
    false
  )
  const settings = applied(await call(a, "SaveConfiguration", { input: { requestId: "valid", draft } }))
  assert.equal(settings.revision, "2")
  const stale = await call(b, "SaveConfiguration", { input: { requestId: "stale", draft } })
  assert.equal(stale.issues[0].code, "REVISION_CONFLICT", JSON.stringify(stale))
  const prop = async (nodeId) =>
    (await call(leader, "Configuration", { target: { scope: "NODE", nodeId: String(nodeId) } })).entries.find(
      (e) => e.key === "FLUSH_BATCH_BYTES"
    ).effectiveValue
  assert.equal(await prop(b.id), "1048576")
  assert.notEqual(await prop(a.id), "1048576")
  const deps = await call(b, "RemoveTable", {
    input: { ...variables.RemoveTable.input, id: created.resourceId, requestId: "dependent" },
  })
  assert.equal(deps.state, "REJECTED")
  assert.equal(deps.issues[0].code, "2BP01")
  applied(
    await call(b, "RemoveMeasurement", {
      input: { ...variables.RemoveMeasurement.input, id: published.resourceId },
    })
  )
  assert.equal((await pg.query("SELECT COUNT(*) AS n FROM sensor_log")).rows[0].n, "4")
  applied(await call(b, "RemoveTable", { input: { ...variables.RemoveTable.input, id: created.resourceId } }))
  const spare = (await call(b, "DatabaseList")).items.find((d) => d.name === "native")
  // Two files of a past day become one. Any node finds the job.
  for (const second of [0, 1]) {
    await a.lp("readings,machine=M9 temperature=1 " + (1735776000 + second), "s", "native")
    await a.persist()
  }
  const past = { id: native, mode: "MERGE_CHECKPOINTS", within: "2025-01-02" }
  const plan = await call(a, "CompactionPreview", past)
  assert.deepEqual([plan.filesBefore, plan.filesAfter], ["2", "1"])
  const merging = await call(a, "StartCompaction", { planId: plan.id, requestId: "compact" })
  const merged = await until(
    async () => {
      const job = await call(b, "CompactionStatus", { id: merging.id })
      return job.state !== "RUNNING" && job
    },
    10000,
    "compaction"
  )
  assert.deepEqual([merged.state, merged.filesBefore, merged.filesAfter], ["SUCCEEDED", "2", "1"])
  assert.equal((await call(b, "CompactionJobs", { id: native }))[0].id, merging.id)
  assert.equal((await call(b, "CancelCompaction", { id: merging.id })).state, "SUCCEEDED")
  applied(
    await call(b, "RemoveDatabase", {
      input: {
        requestId: "req-drop-database",
        id: spare.id,
        expectedRevision: spare.catalogRevision,
        confirmName: "native",
      },
    })
  )
  // Each node keeps its own query log. Read it through another node.
  await result(a, b, "SELECT 1 AS query_log_probe")
  assert.equal((await execute(a, b, "SELECT * FROM query_log_probe_missing")).state, "FAILED")
  const logged = (node, filter = {}) =>
    call(b, "SqlStatements", {
      node: String(node.id),
      order: "NEWEST",
      search: "QUERY_LOG_PROBE",
      first: 10,
      ...filter,
    })
  const log = await logged(a)
  assert.equal(log.nodeId, String(a.id))
  assert.equal(log.matchCount, 2)
  assert.deepEqual(
    log.items.map((s) => [s.statement, s.state, s.language, s.source, s.database]),
    [
      ["SELECT * FROM query_log_probe_missing", "FAILED", "SQL", "API", "lab"],
      ["SELECT 1 AS query_log_probe", "SUCCEEDED", "SQL", "API", "lab"],
    ]
  )
  assert.ok(log.items[0].errorCode && log.items[0].errorMessage)
  assert.equal(log.items[1].rowCount, "1")
  const page = await logged(a, { first: 1 })
  assert.deepEqual([page.items.length, page.matchCount], [1, 2])
  assert.equal((await logged(a, { state: "FAILED" })).matchCount, 1)
  assert.equal((await logged(a, { language: "PROMQL" })).matchCount, 0)
  assert.equal((await logged(b)).matchCount, 0, "the other node did not run them")
  const owned = await execute(a, b, "SELECT 1 AS one")
  await a.kill()
  const lost = await b.graphql(operation("Results"), { id: owned.id })
  assert.equal(lost.errors[0].extensions.code, "UNAVAILABLE")
  const degraded = await call(b, "Dashboard")
  assert.equal(degraded.cluster.nodes.find((n) => n.id === String(a.id)).health, "UNREACHABLE")
  assert.equal(degraded.cluster.quorum, "AVAILABLE")
  await a.start()
  await lab.ready()
  await b.control("isolate")
  try {
    const isolated = await call(b, "Dashboard")
    assert.equal(isolated.cluster.leaderId, null)
    assert.equal(isolated.cluster.quorum, "UNAVAILABLE")
    assert.equal(isolated.localNode.id, String(b.id))
    const blocked = await b.graphql(operation("NewDatabase"), {
      input: { requestId: "no-quorum", name: "bad" },
    })
    assert(blocked.errors, "catalog writes must fail without quorum")
  } finally {
    await b.control("connect")
  }
  await lab.ready()
  assert.deepEqual(await call(a, "CheckOperation", { requestId: "valid" }), settings)
  const from = await lab.ready()
  const to = lab.live().find((n) => n !== from)
  // Exercise the same dashboard documents against the elected writer and
  // a different reader, including catalog-only and managed graph changes.
  const source = await from.pg()
  await script(source, "sources")
  for (const ddl of (await graphFile("plant.sql")).split("CREATE PROPERTY GRAPH")[0].split(";"))
    if (ddl.trim()) await source.query(ddl)
  const projected = applied(await call(from, "NewMappedGraph"))
  applied(
    await call(from, "DropGraph", {
      input: { ...variables.DropGraph.input, definitionId: projected.graph.definitionId, dryRun: false },
    })
  )
  const input = asInput(await home())
  assert.equal((await call(from, "PreviewGraph", { input })).state, "PREVIEW")
  const built = applied(await call(from, "ApplyGraph", { input }))
  applied(await call(from, "ApplyGraph", { input: asInput(await graphFixture("functions")) }))
  await lab.ready()
  const checked = await call(to, "CheckGraphOperation", {
    requestId: built.requestId,
    graphDatabaseId: input.databaseId,
  })
  assert.equal(checked.graph.definitionId, built.graph.definitionId)
  assert.equal((await call(to, "Graph")).id, built.graph.definitionId)
  assert.equal((await call(to, "Graphs")).totalCount, 2)
  assert.equal((await call(to, "GraphNodes")).items[0].nodeId, "living")
  assert.equal((await call(to, "Neighborhood")).edges.length, 3)
  const links = await call(to, "GraphLinks")
  assert.equal(links.totalCount, 3)
  assert(links.pageInfo.hasNextPage && links.items.every((l) => l.active && l.neighborName))
  assert.equal((await call(to, "Memberships")).totalCount, 2)
  assert((await call(to, "GraphSources")).items.some((s) => s.name === "climate"))
  assert((await call(to, "PreviewBinding")).overlaps.includes("t1"))
  assert.equal((await call(to, "ResolveGraph")).items[0].signalId, "t1")
  const moved = await call(to, "TransferLeadership", {
    input: {
      clusterId: from.config.cluster_id,
      expectedLeaderId: String(from.id),
      targetNodeId: String(to.id),
    },
  })
  assert.equal(moved.leaderId, String(to.id))
  assert.deepEqual([...used].sort(), Object.keys(operations).sort())
  console.info("PASS all", used.size, "operations, owner failure, isolation and replicated receipts")
})
