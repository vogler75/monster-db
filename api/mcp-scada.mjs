// Opt-in only. Supply a freshly restored disposable standalone directory AND its new cluster ID.
// The process listens only on loopback. It never uses credentials or addresses of a running node.
import assert from "node:assert/strict"
import { execFileSync } from "node:child_process"
import { randomUUID } from "node:crypto"
import { copyFile, lstat, readFile, realpath } from "node:fs/promises"
import { join, resolve } from "node:path"
import { Lab, until, binary } from "./lab.mjs"
import { parseNode } from "./node-config.mjs"
import {
  call,
  change,
  connect,
  discover,
  grant,
  listener,
  query,
  secret,
  startChecked,
  writer,
} from "./mcp-client.mjs"
import { combine } from "./mcp-compose.mjs"

const [flag, dir, clusterId] = process.argv.slice(2)
assert.ok(
  flag === "--disposable-restore" && dir && clusterId,
  "Usage: node api/mcp-scada.mjs --disposable-restore PATH NEW_CLUSTER_ID"
)
const path = await realpath(dir)
assert.match(clusterId, /^local-[a-f0-9-]{36}$/)
const config = parseNode(await readFile(join(path, "node.yaml"), "utf8"))
assert.equal(config.cluster_id, clusterId)
assert.equal(config.profile, "standalone")
assert.equal(config.database, "scada")
assert.equal(config.node_id, 1)
assert.ok(
  !config.mcp &&
    !config.accounts &&
    !config.password_access &&
    !config.anonymous_read_access &&
    !config.anonymous_write_access
)
assert.equal(config.data_dir, "data")
const dataPath = resolve(path, "data")
assert.equal(await realpath(dataPath), dataPath)
assert.ok(!(await lstat(dataPath)).isSymbolicLink())
assert.ok((await readFile(join(dataPath, "storage.identity"))).includes(clusterId))
for (const key of ["http", "admin", "raft", "postgres"]) assert.match(config[key], /^127\.0\.0\.1:\d+$/)
// Write logs and the temporary credential hashes only in our own test harness directory.
const lab = await Lab.create({ size: 1, controls: false })
const [node] = lab.nodes
const executable = join(lab.dir, process.platform === "win32" ? "scada-mcp.exe" : "scada-mcp")
await copyFile(binary, executable)
node.config.database = config.database
node.config.cluster_id = clusterId
node.config.data_dir = dataPath
node.config.checkpoint_seconds = 600
const database = config.database,
  d = { database }
const key = secret(),
  reviewer = secret(),
  operator = node.admin + "/mcp"
const endpoint = await listener(node, [grant("scada_test", key, writer, [database])], reviewer)
const suffix = randomUUID().replaceAll("-", "").slice(0, 12)
const view = "mcp_test_all_" + suffix
const machine = "mcp_test_assets_" + suffix
const alias = "mcp_test_meter_" + suffix
const lookup = "mcp_test_labels_" + suffix
const cleanup = new Set()
const meter = "Meter_Input.Watt"
const agg =
  'SELECT time_bucket(\'1 minute\', "time") AS minute_utc,\n       "Type", avg("value") AS mean_watts, count("value") AS samples\nFROM "Meter_Input.Watt"\nWHERE "time" >= TIMESTAMPTZ \'2026-12-24 00:00:00+00\'\n  AND "time" <  TIMESTAMPTZ \'2026-12-25 00:00:00+00\'\nGROUP BY 1, 2\nORDER BY 1, 2'
const now = agg
  .replace(/TIMESTAMPTZ '[^']+'/, "CURRENT_TIMESTAMP - INTERVAL '1 day'")
  .replace(/TIMESTAMPTZ '[^']+'/, "CURRENT_TIMESTAMP")
let c, pg
const benchmark = []
function memory() {
  if (process.platform === "win32")
    return Number(
      execFileSync(
        "powershell.exe",
        [
          "-NoProfile",
          "-NonInteractive",
          "-Command",
          "(Get-Process -Id " + node.child.pid + ").PeakWorkingSet64",
        ],
        { encoding: "utf8", windowsHide: true }
      ).trim()
    )
  if (process.platform === "linux")
    return (
      Number(
        execFileSync("awk", ["/VmHWM/{print $2}", "/proc/" + node.child.pid + "/status"], {
          encoding: "utf8",
        })
      ) * 1024
    )
  return null
}
const apply = async (sql, params) => {
  const receipt = await change(c, operator, reviewer, database, sql, params)
  // Only clean up objects created by this invocation, in reverse dependency order.
  const own = sql.match(/^CREATE (TABLE|MEASUREMENT) (\w+) /)
  if (own && [machine, alias, lookup].includes(own[2])) cleanup.add("DROP " + own[1] + " " + own[2])
  cleanup.delete(sql)
  return receipt
}
const run = (statement, extra = {}) => query(c, { database, statement, timeoutMs: 30000, ...extra })
const normalize = (rows) =>
  rows.map((row) =>
    row.map((v) =>
      v instanceof Date
        ? v.getTime()
        : typeof v === "string" && /^\d{4}-\d\d-\d\dT\d\d:/.test(v)
          ? Date.parse(v)
          : v
    )
  )
async function compare(label, args, actual, plan = false) {
  const before = performance.now()
  const direct = await pg.query({ text: (plan ? "EXPLAIN " : "") + args.statement, rowMode: "array" })
  const pgWallMs = performance.now() - before
  if (!plan) assert.deepEqual(normalize(actual.rows), normalize(direct.rows))
  else
    assert.deepEqual(
      actual.rows.map((r) => r[0]),
      direct.rows.map((r) => r[0])
    )
  benchmark.push({
    label,
    rows: actual.rows.length,
    executionMs: actual.executionMs,
    pgWallMs,
    bytes: actual.bytes,
    pages: actual.pages,
  })
}
async function begin() {
  await startChecked(node, false, { executable })
  c = await connect(endpoint, key)
  pg = await node.pg(database)
}
async function stop() {
  await c?.close()
  await lab.stop()
}
try {
  await begin()
  assert.equal((await call(c, "get_status")).mode, "STANDALONE")
  const series = await discover(c, database, "TIME_SERIES", 37)
  const ordinary = await discover(c, database, "RELATIONAL", 3)
  const counts = [
    series.length,
    series.filter((t) => t.signature.some(([n, t]) => n === "value" && t === "FLOAT64")).length,
    series.filter((t) => t.signature.some(([n, t]) => n === "value" && t === "TEXT")).length,
    ordinary.length,
  ]
  assert.deepEqual(counts, [243, 223, 20, 6])
  console.log(
    "Restored SCADA catalog [series, numeric, text, relational]",
    counts,
    "estimated rows",
    series.reduce((a, t) => a + Number(t.estimatedRows), 0)
  )
  const [detail] = (await call(c, "describe_object", { ...d, name: meter, kind: "TIME_SERIES" })).items
  assert.equal(detail.quotedName, '"Meter_Input.Watt"')
  assert.ok(detail.columns.some((col) => col.name === "Type" && col.role === "TAG"))
  assert.ok(detail.columns.some((col) => col.name === "value" && col.dataType === "FLOAT64"))
  const summary = await call(c, "get_storage_summary", { ...d, table: meter })
  assert.ok(Number(summary.physical.compressedBytes) > 0 && Number(summary.physical.segments) > 0)
  const latest = 'SELECT "time","Type","value" FROM "Meter_Input.Watt" ORDER BY "time" DESC LIMIT 10'
  let aligned
  for (const temp of ["first", "warm"]) {
    const newest = await run(latest)
    assert.equal(newest.rows.length, 10)
    await compare("latest_" + temp, { statement: latest }, newest)
    if (temp === "first") {
      // Tag directories are derived node-local indexes. Restores rebuild them.
      const start = performance.now()
      let mark = -1
      await until(
        async () => {
          const index = (await call(c, "get_storage_summary", { ...d, table: meter })).tagIndex
          if (index === "READY" || index === "NOT_APPLICABLE") return true
          const {
            localNode: { tagIndexes: s },
          } = await node.data("{localNode{tagIndexes{totalTables readyTables skippedTables}}}")
          if (Math.floor(s.readyTables / 50) !== mark) {
            mark = Math.floor(s.readyTables / 50)
            console.log("Restored tag indexes ready", s.readyTables, "of", s.totalTables)
          }
          return s.readyTables + s.skippedTables === s.totalTables
        },
        3600000,
        "restored meter tag index",
        1500
      )
      console.log("Time waiting for tag indexes (ms)", Math.round(performance.now() - start))
    }
    const tags = await query(c, { ...d, measurement: meter, tag: "Type" }, "get_tag_values")
    const start = performance.now()
    const direct = (
      await node.influx('SHOW TAG VALUES FROM "Meter_Input.Watt" WITH KEY = "Type"', "ms", database)
    ).results[0].series
    const httpWallMs = performance.now() - start
    assert.deepEqual(
      tags.rows.map((r) => r.at(-1)).sort(),
      direct.flatMap((s) => s.values.map((r) => r.at(-1))).sort()
    )
    benchmark.push({
      label: "tags_" + temp,
      rows: tags.rows.length,
      executionMs: tags.executionMs,
      httpWallMs,
      bytes: tags.bytes,
    })
    aligned = await run(agg, { maxRows: 2000, pageSize: 113 })
    assert.equal(aligned.rows.length, 1440)
    assert.ok(!aligned.truncated && aligned.pages === 13)
    await compare("minute_" + temp, { statement: agg }, aligned)
  }
  const guide = await readFile(new URL("../docs/mcp.md", import.meta.url), "utf8")
  const example = JSON.parse(guide.match(/^\x60{3}json\r?\n([\s\S]*?)^\x60{3}/m)[1])
  const bound = await query(c, example)
  assert.deepEqual(bound.rows, aligned.rows)
  assert.equal(bound.executionMs >= 0, true)
  const recent = await run(now, { maxRows: 2000 })
  assert.equal(recent.rows.length, 0, "frozen fixture should be outside the rolling window")
  const rollup =
    "SELECT mean(\"value\") FROM \"Meter_Input.Watt\" WHERE time >= '2026-12-24T00:00:00Z' AND time < '2026-12-25T00:00:00Z' GROUP BY time(1m) fill(none)"
  const influx = await run(rollup, { language: "INFLUXQL", maxRows: 2000 })
  const directInflux = (await node.influx(rollup, "ms", database)).results[0].series[0].values
  assert.equal(influx.rows.length, 1440)
  assert.deepEqual(normalize(influx.rows), directInflux)
  // Prometheus identifiers exclude dots. Map the real series via a lookup without copying historical rows.
  await apply("CREATE TABLE " + lookup + " (id TEXT PRIMARY KEY, unit TEXT NOT NULL)")
  try {
    await apply(
      "INSERT INTO " +
        lookup +
        ' SELECT DISTINCT "Type", \'W\' FROM "Meter_Input.Watt" WHERE time >= TIMESTAMPTZ \'2026-12-24 23:59:00+00\' AND "Type" IS NOT NULL'
    )
    await apply(
      "CREATE MEASUREMENT " +
        alias +
        ' ON "Meter_Input.Watt" LEFT JOIN ' +
        lookup +
        " ON " +
        lookup +
        '.id="Meter_Input.Watt"."Type" TAGS ("Type",' +
        lookup +
        '.unit) FIELDS ("value" AS watts)'
    )
    try {
      const instant = "2026-12-24T23:59:59Z",
        prom = alias + "_watts"
      const result = await run(prom, { language: "PROMQL", evaluationTime: instant })
      const http = await fetch(
        node.http +
          "/api/v1/query?" +
          new URLSearchParams({ query: prom, time: String(Date.parse(instant) / 1000) })
      )
      const oracle = await http.json()
      assert.ok(result.rows.length)
      const tag = result.columns.findIndex((x) => x.name === "Type")
      assert.deepEqual(
        result.rows.map((row) => [row[tag], row[1]]).sort(),
        oracle.data.result.map((r) => [r.metric.Type, Number(r.value[1])]).sort()
      )
      console.log("SCADA InfluxQL rollup and PromQL instant query matched direct HTTP results")
    } finally {
      await apply("DROP MEASUREMENT " + alias)
    }
  } finally {
    await apply("DROP TABLE " + lookup)
  }
  const analyzed = await query(c, { ...d, statement: agg, analyze: true, timeoutMs: 30000 }, "explain_sql")
  assert.ok(analyzed.plan.analyze && analyzed.plan.operators.length)
  const histogram = await call(c, "get_storage_summary", {
    ...d,
    table: meter,
    histogram: true,
    within: "2026-12-24",
  })
  assert.equal(
    Number(histogram.logical.histogram.totalRows),
    aligned.rows.reduce((a, r) => a + Number(r[3]), 0)
  )
  console.log(
    "SCADA aligned day verified against PostgreSQL and histogram. Empty rolling window preserved. Peak working set so far",
    memory()
  )
  const summaryView = await combine(c, operator, reviewer, database, view, false, async (args, explain) => {
    await compare("union_plan_first", args, explain, true)
    await compare("union_plan_warm", args, await query(c, args, "explain_sql"), true)
  })
  cleanup.add("DROP VIEW " + view)
  console.log(
    "Created and described view",
    summaryView.tables.length,
    "branches, planning ms",
    summaryView.applied.planningMs
  )
  const checkView = async () => {
    const lower = "TIMESTAMPTZ '2026-12-24 23:59:00+00'",
      upper = "TIMESTAMPTZ '2026-12-25 00:00:00+00'"
    const window = ' WHERE "time" >= ' + lower + ' AND "time" < ' + upper
    const order = ' ORDER BY "time", "Type"'
    const sql =
      'SELECT "time","Type","value",value_text FROM ' +
      view +
      window +
      " AND measurement='Meter_Input.Watt'" +
      order
    const result = await run(sql)
    assert.ok(result.rows.length)
    const source = await run('SELECT "time","Type","value" FROM "Meter_Input.Watt"' + window + order)
    assert.deepEqual(
      result.rows,
      source.rows.map((row) => [...row, null])
    )
    // Pick a real text source from discovery without embedding its name or
    // exporting values. Verify that the numeric column stays SQL NULL.
    const textTable = series.find(
      (t) =>
        Number(t.estimatedRows) > 0 &&
        t.signature.some(([name, type, role]) => name === "value" && type === "TEXT" && role === "FIELD")
    )
    assert.ok(textTable)
    const latestText = await run(
      'SELECT "time","value" FROM ' + textTable.quotedName + ' ORDER BY "time" DESC LIMIT 10'
    )
    const textSample = latestText.rows.find((r) => typeof r[1] === "string")
    assert.ok(textSample)
    const fromView = await run(
      'SELECT "value", value_text FROM ' + view + ' WHERE "time" = $1 AND measurement = $2',
      {
        parameters: [
          { name: "$1", dataType: "TIMESTAMP_NS", value: textSample[0] },
          { name: "$2", dataType: "TEXT", value: textTable.name },
        ],
      }
    )
    assert.ok(fromView.rows.some(([number, text]) => number === null && text === textSample[1]))
    console.log("Verified numeric and text readings in the 243-source view")
  }
  await checkView()
  await apply("CREATE TABLE " + machine + " (id TEXT PRIMARY KEY,properties JSONB)")
  const args = [
    { name: "$1", dataType: "TEXT", value: meter },
    { name: "$2", dataType: "JSONB", value: '{"unit":"W"}' },
  ]
  await apply("INSERT INTO " + machine + " VALUES ($1,$2)", args)
  const checkSql =
    "SELECT m.properties->>'unit' AS unit,r.\"value\" FROM " +
    machine +
    ' m JOIN "Meter_Input.Watt" r ON m.id=\'Meter_Input.Watt\' WHERE r."time" >= TIMESTAMPTZ \'2026-12-24 23:59:00+00\' ORDER BY r."time" DESC LIMIT 1'
  assert.equal((await run(checkSql)).rows[0][0], "W")
  const peakBytes = memory()
  await stop()
  await begin()
  await checkView()
  assert.equal((await run(checkSql)).rows[0][0], "W")
  await apply("DROP VIEW " + view)
  await apply("DROP TABLE " + machine)
  assert.deepEqual(
    (await discover(c, database, "TIME_SERIES", 37)).map((t) => t.id),
    series.map((t) => t.id)
  )
  assert.deepEqual(
    (await discover(c, database, "RELATIONAL", 3)).map((t) => t.id),
    ordinary.map((t) => t.id)
  )
  console.log(
    JSON.stringify(
      {
        benchmark,
        peakBytes,
        viewPlanningMs: summaryView.applied.planningMs,
        viewExecutionMs: summaryView.applied.executionMs,
      },
      null,
      2
    )
  )
  console.log("SCADA copy passed reads, composition, approvals, DML, restart and cleanup")
} finally {
  for (const drop of [...cleanup].reverse()) {
    try {
      await apply(drop)
    } catch {
      console.warn("Could not remove scratch object from the disposable restore", drop)
    }
  }
  await c?.close()
  await lab.close()
}
