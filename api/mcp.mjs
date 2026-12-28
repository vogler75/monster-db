// Real protocol client and independent SQL/HTTP oracles.
import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { readFile } from "node:fs/promises"
import { join } from "node:path"
import { request } from "node:http"
import { Lab, fixture } from "./lab.mjs"
import {
  call,
  change,
  connect,
  discover,
  execution,
  full,
  grant,
  listener,
  query,
  reader,
  secret,
  startChecked,
  timed,
  writer,
} from "./mcp-client.mjs"

const db = { database: "lab" }
// Exercise the audit path even on a developer machine configured for warnings only.
process.env.RUST_LOG = "monsterdb=info,openraft=warn,rmcp=trace"
const read = (statement, extra = {}) => ({ ...db, statement, ...extra })
const write = (statement, extra = {}) => read(statement, { requestId: randomUUID(), ...extra })
const bind = (...pairs) => pairs.map(([dataType, value], i) => ({ name: "$" + (1 + i), dataType, value }))
const names = async (c) => (await c.listTools()).tools.map((t) => t.name)
function rawGet(url, headers) {
  return new Promise((ok, fail) => {
    request(url, { headers }, (res) => {
      res.resume()
      ok(res.statusCode)
    })
      .on("error", fail)
      .end()
  })
}
async function discovery(endpoint) {
  const version = "2026-07-28"
  const headers = {
    "Content-Type": "application/json",
    Accept: "application/json, text/event-stream",
    "Mcp-Protocol-Version": version,
  }
  const _meta = {
    "io.modelcontextprotocol/protocolVersion": version,
    "io.modelcontextprotocol/clientInfo": { name: "monsterdb-discovery", version: "1.0" },
    "io.modelcontextprotocol/clientCapabilities": {},
  }
  const invoke = async (method, params = {}) => {
    const r = await fetch(endpoint, {
      method: "POST",
      headers: { ...headers, "Mcp-Method": method, ...(params.name ? { "Mcp-Name": params.name } : {}) },
      body: JSON.stringify({ jsonrpc: "2.0", id: 2, method, params: { ...params, _meta } }),
    })
    const body = await r.text()
    assert.equal(r.status, 200, body.slice(0, 400))
    const { result, error } = JSON.parse(body)
    assert.ok(!error, JSON.stringify(error))
    return result
  }
  const found = await invoke("server/discover")
  assert.ok(found.supportedVersions.includes(version))
  assert.match(found.instructions, /get_sql_help/)
  assert.equal(
    (await invoke("tools/call", { name: "get_status", arguments: {} })).structuredContent.ready,
    true
  )
}
async function local(lab, n) {
  await startChecked(n)
  assert.equal((await fetch(n.admin + "/mcp")).status, 404)
  await n.kill()
  const endpoint = await listener(n)
  await startChecked(n, false)
  for (const headers of [
    { Origin: "null" },
    { Origin: "https://site.invalid" },
    { Forwarded: "for=example" },
    { "X-Forwarded-Host": "localhost" },
    { Host: "127.0.0.1:42" },
    { Host: "wrong.invalid:" + new URL(endpoint).port },
  ]) {
    assert.equal(await rawGet(endpoint, headers), 403, JSON.stringify(headers))
  }
  await discovery(endpoint)
  const c = await connect(endpoint)
  try {
    assert.ok(!(await names(c)).includes("prepare_change"))
    assert.deepEqual((await query(c, read("SELECT 1 AS one"))).rows, [["1"]])
    assert.equal((await call(c, "get_status")).mode, "STANDALONE")
    await call(c, "run_query", read("CREATE TABLE surprise (id TEXT PRIMARY KEY)"), true)
    await call(c, "run_query", read("SELECT 1; SELECT 2"), true)
  } finally {
    await c.close()
    await n.kill()
  }

  n.config.mcp.auth.scopes = writer
  await listener(n, undefined, { auto_approve: true, auth: n.config.mcp.auth })
  await startChecked(n, false)
  const localWriter = await connect("http://" + n.config.mcp.listen + "/mcp")
  try {
    const p = await call(localWriter, "prepare_change", write("CREATE TABLE disposable (id INT PRIMARY KEY)"))
    assert.ok(!("approvalRequired" in p))
    assert.equal((await call(localWriter, "execute_change", execution(p))).state, "APPLIED")
    await change(localWriter, "lab", "DROP TABLE disposable")
  } finally {
    await localWriter.close()
    await n.kill()
  }
  console.log("MCP default off, local mode, both protocol generations and host/origin checks passed")
}
async function test() {
  const lab = await Lab.create({ size: 1, controls: false })
  const [n] = lab.nodes
  const key = secret(),
    student = secret(),
    watch = secret(),
    second = secret(),
    limited = secret()
  const clients = []
  const client = async (token) => {
    const c = await connect(endpoint, token)
    clients.push(c)
    return c
  }
  let endpoint
  try {
    await local(lab, n)
    endpoint = await listener(n, [
      grant("builder", key, full, ["lab"], {
        database_targets: ["plant"],
      }),
      grant("analyst", student),
      grant("monitor", watch, ["monitor"], []),
      grant("other", second, writer),
      grant("limited", limited, [...reader, "data.write"]),
    ])

    n.config.query_log = { entries: 1000 }
    await startChecked(n, false)
    for (const bad of [undefined, secret()])
      assert.equal(
        (await fetch(endpoint, { headers: bad ? { Authorization: "Bearer " + bad } : {} })).status,
        401
      )
    const c = await client(key),
      r = await client(student),
      monitor = await client(watch),
      other = await client(second),
      dataWriter = await client(limited)
    assert.match(c.getInstructions(), /get_sql_help/)
    assert.ok((await call(c, "get_status")).ready)
    const tools = (await c.listTools()).tools
    assert.equal(tools.length, 18)
    for (const t of tools) {
      assert.ok(t.description && t.inputSchema.type === "object" && t.outputSchema.type === "object")
      assert.equal(
        t.annotations.readOnlyHint,
        !["cancel_query", "execute_change", "apply_graph_changes"].includes(t.name)
      )
    }
    assert.deepEqual((await names(monitor)).sort(), ["get_replication", "get_sql_help", "get_status"])
    assert.ok(!(await names(r)).includes("execute_change"))
    assert.equal((await call(monitor, "get_replication")).mode, "STANDALONE")
    await assert.rejects(call(monitor, "list_objects", db))
    await assert.rejects(call(r, "prepare_change", write("DELETE FROM machines")))
    assert.deepEqual(
      (await call(c, "list_databases")).items.map((d) => d.name),
      ["lab"]
    )
    await call(c, "run_query", read("SELECT 1", { database: "plant" }), true)
    await call(c, "prepare_change", write("CREATE DATABASE private_data"), true)
    await call(dataWriter, "prepare_change", write("CREATE TABLE abc(id TEXT PRIMARY KEY)"), true)
    const help = await call(c, "get_sql_help")
    const resources = (await r.listResources()).resources
    assert.equal(resources.length, help.topics.length + 1)
    assert.equal(help.version, c.getServerVersion().version)
    for (const { topic, uri } of help.topics) {
      const [{ examples, description }] = (await call(r, "get_sql_help", { topic })).topics
      const content = (await r.readResource({ uri })).contents[0].text
      assert.ok(content.includes(description) && examples.every((s) => content.includes(s)), topic)
    }
    assert.equal(
      (await call(c, "get_sql_help", { search: "create influx database" })).topics.some(
        (t) => t.topic === "influx"
      ),
      true
    )
    console.log("MCP grants, client discovery, typed schemas and shared SQL reference passed")

    const apply = (sql, params) => change(c, "lab", sql, params)
    const prepare = (sql, extra) => call(c, "prepare_change", write(sql, extra))
    const select = (sql, extra) => query(r, read(sql, extra))
    const verify = (requestId) => call(c, "get_operation", { ...db, requestId })
    const pg = await n.pg()
    const create = write("CREATE TABLE machines (id TEXT PRIMARY KEY,properties JSONB)")
    const plan = await call(c, "prepare_change", create)
    assert.equal(plan.target, "machines")
    const run = execution(plan)
    await assert.rejects(call(c, "execute_change", { ...run, confirmed: true }))
    await assert.rejects(call(c, "execute_change", { ...run, statement: "DROP TABLE machines" }))
    await call(other, "execute_change", run, true)
    assert.equal((await verify(plan.requestId)).state, "UNKNOWN")
    assert.equal((await call(c, "list_objects", db)).items.length, 0)
    assert.deepEqual(plan.requiredScopes, ["catalog.read", "data.read", "catalog.write"])
    assert.equal((await fetch(n.admin + "/mcp/approvals/" + plan.planId)).status, 404)
    const concurrent = await Promise.all([call(c, "execute_change", run), call(c, "execute_change", run)])
    assert.equal(concurrent.filter((x) => x.replayed).length, 1)
    const receipt = await verify(plan.requestId)
    assert.equal(receipt.state, "APPLIED")
    timed(receipt)
    assert.equal((await call(c, "execute_change", run)).executionMs, receipt.executionMs)
    assert.equal((await call(other, "get_operation", { ...db, requestId: plan.requestId })).state, "UNKNOWN")
    await call(c, "prepare_change", { ...create, statement: "DROP TABLE machines" }, true)
    const drop = await prepare("DROP TABLE machines")
    const text = "CREATE TABLE wide_preview (id TEXT PRIMARY KEY) /*" + "测".repeat(87320) + "*/"
    const wide = await prepare(text)
    assert.ok(wide.previewPages > 1 && wide.statement === null)
    const fragments = []
    for (let i = 1; i <= wide.previewPages; i++) {
      const request = { ...execution(wide), previewPage: i }
      const page = await call(c, "get_operation", request)
      assert.equal(page.state, "PREVIEW")
      assert.equal(page.digest, wide.digest)
      fragments.push(page.data)
      await call(other, "get_operation", request, true)
    }
    assert.equal(JSON.parse(Buffer.from(fragments.join(""), "base64")).statement, text)
    assert.equal(drop.requiredScope, "catalog.drop")
    for (const statement of [
      "BEGIN",
      "SET TIME ZONE 'UTC'",
      "DELETE FROM machines; SELECT 1",
      "DELETE FROM machines RETURNING *",
      "SELECT 1",
    ]) {
      await call(c, "prepare_change", write(statement), true)
    }
    const keyValue = "mcp-sensitive-" + randomUUID()
    const params = bind(["TEXT", keyValue], ["JSONB", '{"model":"t1"}'])
    const input = write("INSERT INTO machines (id, properties) VALUES ($1, $2)", { parameters: params })
    const insert = await call(c, "prepare_change", input)
    assert.equal((await pg.query("SELECT * FROM machines")).rows.length, 0)
    await call(
      c,
      "prepare_change",
      { ...input, parameters: bind(["TEXT", "different"], ["JSONB", "{}"]) },
      true
    )
    assert.equal((await call(c, "execute_change", execution(insert))).affectedRows, "1")
    assert.equal((await call(c, "prepare_change", input)).replayed, true)
    const typedQuery = "SELECT id, properties->>'model' AS model FROM machines WHERE id=$1"
    assert.deepEqual((await select(typedQuery, { parameters: params.slice(0, 1) })).rows, [[keyValue, "t1"]])
    const update = await prepare("UPDATE machines SET properties=$1 WHERE id=$2", {
      parameters: bind(["JSONB", '{"model":"t2"}'], ["TEXT", keyValue]),
    })
    assert.equal((await call(c, "execute_change", execution(update))).affectedRows, "1")
    assert.deepEqual((await pg.query("SELECT properties->>'model' AS model FROM machines")).rows, [
      { model: "t2" },
    ])
    const stale = await prepare("DELETE FROM machines")
    assert.ok(stale.warnings.some((w) => w.includes("WHERE")))
    await apply("CREATE TABLE copy (id TEXT PRIMARY KEY,properties JSONB)")
    await call(c, "execute_change", execution(stale), true)
    assert.equal((await apply("INSERT INTO copy SELECT * FROM machines")).affectedRows, "1")
    assert.equal((await apply("DELETE FROM copy WHERE id=$1", params.slice(0, 1))).affectedRows, "1")
    await apply("DROP TABLE copy")
    const native = await apply("CREATE DATABASE plant")
    assert.equal(native.state, "APPLIED")
    assert.equal((await call(c, "list_databases")).items.length, 1)
    await call(c, "run_query", read("SELECT 1", { database: "plant" }), true)
    await call(c, "prepare_change", write("CREATE INFLUX DATABASE outside ON DATABASE plant"), true)
    await call(
      c,
      "prepare_change",
      write("CREATE VIEW outside AS SELECT id FROM plant.public.machines"),
      true
    )
    await call(
      c,
      "run_query",
      read("SHOW MEASUREMENTS", { language: "INFLUXQL", influxDatabase: "plant" }),
      true
    )
    const obsolete = await prepare("DROP DATABASE plant")
    await pg.query("DROP DATABASE plant")
    await pg.query("CREATE DATABASE plant")
    // Both empty databases have catalog revision 1. The previous plan
    // must not allow the recreated database to be destroyed.
    const wrongPlant = await call(c, "execute_change", execution(obsolete), true)
    assert.equal(wrongPlant.error.code, "STALE_PLAN")
    await apply("DROP DATABASE plant")
    console.log(
      "MCP immutable plans, receipts, typed DML, JSONB, stale schema rejection and native DDL passed"
    )

    const seriesSql =
      'CREATE TIMESERIES TABLE "Input.Watt" (time TIMESTAMPTZ NOT NULL,"Type" TEXT NOT NULL,"value" DOUBLE PRECISION,quality BIGINT) TIME time TAGS ("Type")'
    await apply(seriesSql)
    const page = await call(r, "list_objects", { ...db, pageSize: 1 })
    assert.ok(page.pageInfo.hasNextPage)
    await apply('ALTER TABLE "Input.Watt" ADD TAG COLUMN site')
    await call(r, "list_objects", { ...db, cursor: page.pageInfo.endCursor }, true)
    const tables = await discover(c, "lab", "TIME_SERIES")
    assert.equal(tables.length, 1)
    assert.equal(tables[0].name, "Input.Watt")
    assert.deepEqual(
      tables[0].signature.map((c) => c[2]),
      ["TIME", "TAG", "FIELD", "FIELD", "TAG"]
    )
    const obj = (await call(c, "describe_object", { ...db, ids: [tables[0].id] })).items[0]
    assert.equal(obj.quotedName, '"Input.Watt"')
    assert.ok(obj.indexes.length)
    const point = 'INSERT INTO "Input.Watt" (time,"Type","value",quality) VALUES ($1,$2,$3,$4)'
    const ts = "2025-01-01T00:00:00.123456789Z"
    const values = bind(
      ["TIMESTAMP_NS", ts],
      ["TEXT", "meter"],
      ["FLOAT64", 1.75],
      ["INT64", "9223372036854775807"]
    )
    const first = await prepare(point, { parameters: values })
    assert.ok(first.warnings.some((w) => w.includes("overwrite")))
    await call(c, "execute_change", execution(first))
    await apply('INSERT INTO "Input.Watt" (time,"Type","value") VALUES ($1,$2,2.25)', values.slice(0, 2))
    assert.deepEqual((await select('SELECT time,"Type","value",quality,site FROM "Input.Watt"')).rows, [
      [ts, "meter", 2.25, "9223372036854775807", null],
    ])
    const json = await select(
      "SELECT CAST('null' AS JSONB),CAST(NULL AS JSON),CAST('12345678901234567.890' AS DECIMAL(20,3))"
    )
    assert.deepEqual(json.rows, [["null", null, "12345678901234567.890"]])
    const combined = await select(
      'SELECT m.properties->>\'model\',v."value" FROM machines m JOIN "Input.Watt" v ON m.id=$1 AND v."Type"=\'meter\'',
      { parameters: params.slice(0, 1) }
    )
    assert.deepEqual(combined.rows, [["t2", 2.25]])
    const before = await select('SELECT "value" FROM "Input.Watt"')
    await apply('INSERT INTO "Input.Watt" (time,"Type","value") VALUES ($1,$2,3.75)', values.slice(0, 2))
    const after = await call(r, "get_query_page", { ...db, handle: before.handle })
    assert.deepEqual(after.rows, before.rows)
    await call(c, "get_query_page", { ...db, handle: before.handle }, true)
    await call(c, "cancel_query", { ...db, handle: before.handle }, true)
    await call(r, "get_query_page", { ...db, handle: before.handle, cursor: "invalid" }, true)
    const limitedQuery = await select("SELECT * FROM generate_series(1,21)", { maxRows: 20, pageSize: 7 })
    assert.equal(limitedQuery.pages, 3)
    assert.equal(limitedQuery.rows.length, 20)
    assert.ok(limitedQuery.truncated)
    const bigRow = await call(r, "run_query", read("SELECT repeat('x',270000)"), true)
    assert.match(bigRow.error.message, /one row|smaller/)
    timed(bigRow)
    const failedPage = await call(r, "get_query_page", { ...db, handle: bigRow.handle }, true)
    assert.equal(failedPage.executionMs, bigRow.executionMs)
    const adaptive = await select("SELECT repeat('x',90000) FROM generate_series(1,5)")
    assert.ok(adaptive.pages >= 3)
    const basic = read("SELECT * FROM machines WHERE id=$1", { parameters: params.slice(0, 1) })
    const logical = await query(r, basic, "explain_sql")
    const actual = await query(r, { ...basic, analyze: true }, "explain_sql")
    assert.equal(logical.plan.analyze, false)
    assert.ok(logical.plan.operators.length)
    assert.ok(actual.plan.analyze && actual.plan.operators.length)
    assert.ok(actual.plan.operators.some((x) => x.workerTime != null))
    // The dynamic cast fails only if the physical read executes.
    const badCast = read("SELECT CAST(id AS INT) FROM machines")
    assert.equal((await query(r, badCast, "explain_sql")).plan.analyze, false)
    timed(await call(r, "explain_sql", { ...badCast, analyze: true }, true))
    await call(r, "explain_sql", read("DELETE FROM machines"), true)
    const failed = await call(r, "run_query", read("SELECT * FROM missing_source"), true)
    timed(failed)
    assert.ok(failed.error.help)
    const slow = "SELECT sum(value) FROM generate_series(1,2000000000) AS x(value)"
    const stopped = await call(r, "run_query", read(slow, { timeoutMs: 5 }), true)
    timed(stopped)
    const running = await call(r, "run_query", read(slow))
    assert.equal(running.state, "RUNNING")
    assert.ok(running.elapsedMs > 0)
    const cancelled = await call(r, "cancel_query", { ...db, handle: running.handle })
    assert.equal(cancelled.state, "CANCELLED")
    timed(cancelled)
    assert.equal(
      (await call(r, "get_query_page", { ...db, handle: running.handle })).executionMs,
      cancelled.executionMs
    )
    console.log(
      "MCP nanosecond point identity, plan metrics, typed cells, pagination, cancellation and ownership passed"
    )

    await n.lp(await fixture("readings.lp"))
    const range = await fixture("rollup.influxql")
    const infl = await select(range, { language: "INFLUXQL" })
    const direct = (await n.influx(range)).results[0].series[0].values
    assert.deepEqual(
      infl.rows.map(([ts, v]) => [Date.parse(ts), v]),
      direct
    )
    const prom = 'readings_temperature{machine="M7"}'
    const instant = await select(prom, { language: "PROMQL", evaluationTime: "2025-01-01T00:01:00Z" })
    const oracle = await (
      await fetch(n.http + "/api/v1/query?" + new URLSearchParams({ query: prom, time: "1735689660" }))
    ).json()
    assert.equal(instant.rows[0][1], Number(oracle.data.result[0].value[1]))
    assert.equal(instant.rows[0][1], 24)
    const tags = await query(
      r,
      { ...db, measurement: "readings", tag: "machine", prefix: "M7" },
      "get_tag_values"
    )
    assert.deepEqual(tags.rows, [["machine", "M7"]])
    const histogram = await call(c, "get_storage_summary", {
      ...db,
      table: "readings",
      histogram: true,
      within: "2025-01",
    })
    assert.equal(histogram.logical.histogram.totalRows, "4")
    await call(c, "run_query", read("SHOW DATABASES;SHOW MEASUREMENTS", { language: "INFLUXQL" }), true)
    await apply("CREATE TABLE sites (id TEXT PRIMARY KEY,site TEXT NOT NULL)")
    await apply("INSERT INTO sites VALUES ('M7','plant')")
    await apply(
      "CREATE MEASUREMENT station ON readings LEFT JOIN sites ON sites.id=readings.machine TAGS (sites.site) FIELDS (temperature, pressure)"
    )
    const station = (await call(c, "describe_object", { ...db, kind: "MEASUREMENT", name: "station" }))
      .items[0]
    assert.equal(station.sourceTable, "readings")
    assert.equal(station.lookup.sourceTable, "sites")
    assert.ok(station.tags.length && station.fields.length)
    await apply("DROP MEASUREMENT station")
    const alias = "CREATE INFLUX DATABASE plant_alias ON DATABASE lab"
    await apply(alias)
    const shared = await prepare("CREATE INFLUX DATABASE plant_events ON TABLE events TAGS (site)")
    assert.ok(shared.warnings.some((w) => w.includes("creates")))
    await call(c, "execute_change", execution(shared))
    await n.lp("pump,site=plant value=11.0 1735689600", "s", "plant_events")
    await apply("CREATE INFLUX DATABASE plant_ro AS SELECT time, measurement, site, value FROM events")
    const mappings = await discover(c, "lab", "INFLUX_DATABASE")
    assert.equal(mappings.length, 3)
    const named = await select('SELECT "value" FROM "pump"', {
      language: "INFLUXQL",
      influxDatabase: "plant_ro",
    })
    assert.equal(named.rows[0].at(-1), 11)
    assert.deepEqual(
      (await select(range, { language: "INFLUXQL", influxDatabase: "plant_alias" })).rows,
      infl.rows
    )
    await apply("DROP INFLUX DATABASE plant_ro")
    await apply("DROP INFLUX DATABASE plant_events")
    await apply("DROP INFLUX DATABASE plant_alias")
    assert.equal((await select("SELECT value FROM events")).rows[0][0], 11)
    const redirect = await prepare("CREATE INFLUX DATABASE lab ON TABLE events")
    assert.ok(redirect.warnings.some((w) => w.includes("Redirects")))
    const newView = await prepare("CREATE VIEW machine_names AS SELECT id FROM machines")
    await call(c, "execute_change", execution(newView))
    const repl = await prepare("CREATE OR REPLACE VIEW machine_names AS SELECT id,properties FROM machines")
    await call(c, "execute_change", execution(repl))
    assert.ok((await discover(c, "lab", "SQL_VIEW")).some((v) => v.name === "machine_names"))
    assert.equal((await select("SELECT * FROM machine_names")).rows[0][0], keyValue)
    const blocked = await call(c, "prepare_change", write("DROP TABLE machines"), true)
    assert.equal(blocked.error.sqlState, "2BP01")
    const adminLog = (
      await pg.query(
        "SELECT user_name,sql,state,language,parameter_count,row_count,error_message,application_name FROM monsterdb.query_log WHERE source = 'mcp'"
      )
    ).rows
    assert.ok(adminLog.length > 0)
    assert.ok(adminLog.every((x) => x.user_name.startsWith("__mdb_mcp_")))
    assert.ok(!JSON.stringify(adminLog).includes(keyValue))
    assert.equal(adminLog.filter((x) => x.sql === create.statement).length, 1)
    assert.ok(
      adminLog.some(
        (x) => x.sql === input.statement && Number(x.parameter_count) === 2 && Number(x.row_count) === 1
      )
    )
    assert.ok(adminLog.some((x) => x.sql === typedQuery && x.state === "succeeded"))
    assert.ok(adminLog.some((x) => x.state === "failed" && x.error_message === "MCP statement failed"))
    assert.deepEqual(new Set(adminLog.map((x) => x.language)), new Set(["sql", "influxql", "promql", "mcp"]))
    const calls = adminLog.filter((x) => x.language === "mcp")
    assert.ok(
      calls.some(
        (x) => x.application_name === "list_objects" && JSON.parse(x.sql).arguments.database === "lab"
      )
    )
    assert.ok(calls.some((x) => x.application_name === "get_status" && x.state === "succeeded"))
    assert.ok(calls.some((x) => x.application_name === "prepare_change" && x.state === "failed"))
    assert.ok(
      calls.some(
        (x) => x.application_name === "execute_change" && JSON.parse(x.sql).arguments?.planId === plan.planId
      )
    )
    const loggedQuery = calls.find(
      (x) =>
        x.application_name === "run_query" && x.sql.includes("properties->>") && x.sql.includes("WHERE id=$1")
    )
    assert.equal(JSON.parse(loggedQuery.sql).arguments.parameters[0].value, "[redacted]")
    assert.equal(loggedQuery.row_count, null)
    const filtered = await n.data(
      '{sqlStatements(language:MCP,search:"wide_preview"){items{application language source truncated statement}}}'
    )
    assert.ok(
      filtered.sqlStatements.items.some(
        (x) => x.language === "MCP" && x.source === "MCP" && x.application === "prepare_change" && x.truncated
      )
    )
    const invalidJob = await n.graphql(
      'mutation {startQuery(input:{databaseId:"db-lab", requestId:"mcp-log-only",language:MCP,statement:"SELECT 1"}){id}}'
    )
    assert.ok(invalidJob.errors?.length)
    const own = (await select("SELECT sql FROM monsterdb.query_log")).rows.flat()
    assert.ok(own.includes(typedQuery) && !own.includes(create.statement))
    const { sqlStatements } = await n.data(
      '{ sqlStatements(search:"machine_names"){items { source statement } } }'
    )
    assert.ok(
      sqlStatements.items.some(
        (x) => x.source === "MCP" && x.statement.startsWith("CREATE VIEW machine_names")
      )
    )
    console.log(
      "MCP direct InfluxQL/PromQL parity, tag discovery, lookup measurements, mappings and views passed"
    )
    await pg.end()
    await n.kill()
    n.config.mcp.auth.tokens = n.config.mcp.auth.tokens.filter((t) => t.id !== "analyst")
    const rotated = secret()
    n.config.mcp.auth.tokens.push(grant("rotated", rotated))
    await startChecked(n, false)
    assert.equal((await fetch(endpoint, { headers: { Authorization: "Bearer " + student } })).status, 401)
    const fresh = await client(rotated)
    assert.equal((await query(fresh, read("SELECT * FROM machine_names"))).rows[0][0], keyValue)
    const durable = await verify(insert.requestId)
    assert.equal(durable.state, "APPLIED")
    assert.equal(durable.executionMs, null)
    assert.equal(durable.timingAvailable, false)
    await call(c, "get_query_page", { ...db, handle: before.handle }, true)
    const log = await readFile(join(n.dir, "server.log"), "utf8")
    assert.ok(!log.includes("MCP request"))
    for (const sensitive of [
      key,
      keyValue,
      ts,
      "SELECT id, properties",
      "CREATE TABLE machines",
      "INSERT INTO machines",
    ])
      assert.ok(!log.includes(sensitive), "sensitive values in logs")
    console.log(
      "MCP revocation after restart, durable receipts, volatile handle invalidation and redaction passed"
    )
  } finally {
    await Promise.allSettled(clients.map((c) => c.close()))
    await lab.close()
  }
}
await test()
