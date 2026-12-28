// An agent can compose the example with published tools, ordinary SQL and no prior table list.
import assert from "node:assert/strict"
import { Lab } from "./lab.mjs"
import {
  call,
  change,
  connect,
  discover,
  full,
  grant,
  listener,
  query,
  secret,
  startChecked,
} from "./mcp-client.mjs"
import { combine, union } from "./mcp-compose.mjs"
import { asOf, fixture as graphFixture, graphChange, home, load, minute, script } from "./graph-lab.mjs"

const database = "lab"
const quote = (s) => '"' + s.replaceAll('"', '""') + '"'
const lab = await Lab.create({ size: 1, controls: false })
const [node] = lab.nodes
const builder = secret()
const endpoint = await listener(node, [
  grant("builder", builder, full, [database, "plant", "graph_examples"], { database_targets: ["plant"] }),
])

let c
const run = (statement, extra = {}) => query(c, { database, statement, timeoutMs: 30000, ...extra })
const apply = (sql, parameters, where = database) => change(c, where, sql, parameters)
try {
  await startChecked(node)
  c = await connect(endpoint, builder)
  const pg = await node.pg()
  const day = Date.UTC(2025, 0, 1) / 1000
  const fixture = Array.from({ length: 243 }, (_, i) => ({
    name: i === 7 ? "p.\"Room's meter" : "p." + String(i).padStart(3, "0"),
    value: i < 223 ? i + 0.125 : "state-" + i,
  }))
  for (let i = 0; i < 6; i++) await pg.query("CREATE TABLE equipment_" + i + " (id BIGINT PRIMARY KEY)")
  for (const { name, value } of fixture) {
    const type = typeof value === "string" ? "TEXT" : "DOUBLE PRECISION"
    await pg.query(
      "CREATE TIMESERIES TABLE " +
        quote(name) +
        ' (time TIMESTAMPTZ NOT NULL,"Type" TEXT NOT NULL,"value" ' +
        type +
        ') TIME time TAGS ("Type")'
    )
    await pg.query(
      "INSERT INTO " +
        quote(name) +
        " VALUES (TIMESTAMPTZ '2025-01-01 00:00:00+00','M1'," +
        (typeof value === "string" ? "'" + value + "'" : value) +
        ")"
    )
  }
  assert.equal((await discover(c, database, "RELATIONAL", 2)).length, 6)
  const env = [c, database, "all_readings"]
  const initial = await combine(...env)
  assert.equal(initial.tables.length, 243)
  const at = " WHERE time=TIMESTAMPTZ '2025-01-01 00:00:00+00'"
  const sql = 'SELECT measurement, "Type", "value", value_text FROM all_readings' + at
  const result = await run(sql, { pageSize: 31 })
  const sort = (rows) => rows.toSorted((a, b) => a[0].localeCompare(b[0]))
  assert.deepEqual(
    sort(result.rows),
    sort(
      fixture.map(({ name, value }) => [
        name,
        "M1",
        typeof value === "string" ? null : value,
        typeof value === "string" ? value : null,
      ])
    )
  )
  assert.equal(result.pages, 8)
  const [index] = (await call(c, "describe_object", { database, name: "all_readings", kind: "SQL_VIEW" }))
    .items
  assert.ok(index.readOnly)
  console.log("MCP composition with quoted labels, 243 independent series and mixed typed nulls passed")
  await node.lp("new_series,Type=M1 value=42.0 " + day)
  assert.equal((await run(sql)).rows.length, 243)
  const replacement = await combine(...env, true)
  assert.equal(replacement.tables.length, 244)
  assert.equal((await run(sql)).rows.length, 244)
  await node.lp("extra,site=A value=6.0 " + day)
  const all = await discover(c, database, "TIME_SERIES")
  const mixed = all.filter((t) => ["extra", "new_series"].includes(t.name))
  const extra = await run(union(mixed))
  assert.ok(extra.columns.some((x) => x.name === "Type") && extra.columns.some((x) => x.name === "site"))
  assert.equal(extra.rows.length, 2)
  await node.lp("incompatible,site=A watts=3.0,quality=2i " + day)
  const incompatible = await discover(c, database, "TIME_SERIES")
  assert.throws(() => union(incompatible), /incompatible/)
  await apply("DROP VIEW all_readings")
  console.log("MCP explicit regeneration, differing tag sets and ambiguity handling passed")
  const lines = []
  for (let i = 0; i < 1440; i++) {
    lines.push("new_series,Type=M1 value=" + i + ".0 " + (day + i * 60 + 1))
    if (i % 2 === 0) lines.push("new_series,Type=M2 value=3.5 " + (day + i * 60 + 3))
  }
  await node.lp(lines.join("\n"))
  const buckets = await run(
    "SELECT time_bucket('1 minute',time), \"Type\", avg(\"value\") FROM new_series WHERE time>=TIMESTAMPTZ '2025-01-01 00:00:00+00' AND time<TIMESTAMPTZ '2025-01-02 00:00:00+00' GROUP BY 1,2 ORDER BY 1,2",
    { maxRows: 3000, pageSize: 91 }
  )
  assert.equal(buckets.rows.length, 2160)
  assert.equal(buckets.truncated, false)
  for (const [stamp, tag, value] of buckets.rows) {
    const minute = (Date.parse(stamp) / 1000 - day) / 60
    assert.ok(minute >= 0 && minute < 1440 && Number.isInteger(minute))
    if (tag === "M1") assert.equal(value, minute === 0 ? 21 : minute)
    else {
      assert.equal(tag, "M2")
      assert.equal(minute % 2, 0)
      assert.equal(value, 3.5)
    }
  }
  assert.equal(buckets.rows.filter((r) => r[1] === "M1").length, 1440)
  assert.equal(
    (await run("SELECT * FROM new_series WHERE time>=CURRENT_TIMESTAMP-INTERVAL '1 day'")).rows.length,
    0
  )
  console.log("MCP 1,440 aligned buckets, 720 independent buckets and an empty recent window passed")

  // Execute the actual strings published by this binary. Dependencies are fixtures.
  await node.lp("Meter_Input.Watt,Type=M1 value=1.5 " + day + '\nExample.State,Type=M1 value="ready" ' + day)
  await pg.query(
    "CREATE TABLE sensor_log (recorded_at TIMESTAMPTZ NOT NULL,sensor TEXT NOT NULL,reading DOUBLE PRECISION,PRIMARY KEY(recorded_at,sensor))"
  )
  const parameter = (value) => ({ dataType: "TEXT", name: "$1", value })
  const properties = { name: "$2", dataType: "JSONB", value: '{"model":"v1"}' }
  const key = parameter("test")
  const examples = {}
  for (const { topic } of (await call(c, "get_sql_help")).topics) {
    examples[topic] = (await call(c, "get_sql_help", { topic })).topics[0].examples
  }
  let checked = 0
  for (const topic of ["changes", "query", "time", "views", "influx", "explain"]) {
    for (const stmt of examples[topic]) {
      const params = stmt.startsWith("INSERT")
        ? [key, properties]
        : stmt.startsWith("UPDATE")
          ? [
              { ...properties, name: "$1" },
              { ...key, name: "$2" },
            ]
          : stmt.includes("$1")
            ? [key]
            : []
      if (/^(SELECT|EXPLAIN|WITH)/.test(stmt)) await run(stmt, { parameters: params })
      else await apply(stmt, params, topic === "influx" ? "plant" : database)
      checked++
    }
  }
  // Bind the published graph examples to their documented fixture. Use a
  // separate database so the graph inputs can never mask an earlier example.
  const scope = "graph_examples"
  await pg.query("CREATE DATABASE graph_examples")
  const graphPg = await node.pg(scope)
  await script(graphPg, "sources")
  for (const edit of [await home(), await graphFixture("functions"), await graphFixture("move")])
    assert.equal((await graphChange(c, { ...edit, database: scope })).state, "APPLIED")
  for (const ddl of (await load("plant.sql")).split("CREATE PROPERTY GRAPH")[0].split(";"))
    if (ddl.trim()) await graphPg.query(ddl)
  await script(graphPg, "plant-data")
  const timestamp = (i, value) => ({ dataType: "TIMESTAMP_NS", name: "$" + i, value })
  const cases = [
    [
      [],
      (rows) =>
        assert.deepEqual(
          rows.map(([id, n]) => [id, Number(n)]),
          [["M", 2]]
        ),
    ],
    [
      [],
      (rows) =>
        assert.deepEqual(
          rows.map((r) => [Number(r[3]), Number(r[4])]),
          [[1, 10]]
        ),
    ],
    [
      [parameter("living"), timestamp(2, asOf)],
      (rows) =>
        assert.deepEqual(
          rows.map((r) => r[0]),
          ["h1", "p3", "t1"]
        ),
    ],
    [
      [parameter("temp"), timestamp(2, asOf)],
      (rows) =>
        assert.deepEqual(
          rows.map((r) => r[0]),
          ["D1", "D2", "D4"]
        ),
    ],
    [
      [
        parameter("living"),
        { ...parameter("temp"), name: "$2" },
        timestamp(3, minute.start),
        timestamp(4, minute.end),
      ],
      (rows) =>
        assert.deepEqual(
          rows.map((r) => [r[1], Number(r[4]), Number(r[5])]),
          [["t1", 1, 20]]
        ),
    ],
  ]
  for (const statement of examples.graphs) {
    if (/^(SELECT|WITH)/.test(statement)) {
      const [parameters, check] = cases.shift()
      check((await run(statement, { database: scope, parameters })).rows)
    } else await apply(statement, [], scope)
    checked++
  }
  assert.equal(cases.length, 0)
  assert.equal(checked, Object.values(examples).flat().length)
  console.log("MCP executed all", checked, "published help examples")
} finally {
  await c?.close()
  await lab.close()
}
