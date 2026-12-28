// Client-side example only. The server sees ordinary catalog calls, SELECT and DDL.
import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { call, discover, execution, query, review, timed } from "./mcp-client.mjs"

const quoted = (name) => '"' + name.replaceAll('"', '""') + '"'
const label = (s) => "'" + s.replaceAll("'", "''") + "'"
export function union(items) {
  // This client knows two exact value types. Surface any other layout to the operator.
  if (!items.length) throw Error("no time series")
  const tags = new Set()
  const sources = items.map(({ name, kind, signature }) => {
    const time = signature.filter((x) => x[2] === "TIME"),
      fields = signature.filter((x) => x[2] === "FIELD")
    const keys = signature.filter((x) => x[2] === "TAG")
    if (
      kind !== "TIME_SERIES" ||
      time.length !== 1 ||
      time[0][1] !== "TIMESTAMP_NS" ||
      fields.length !== 1 ||
      fields[0][0] !== "value" ||
      !["FLOAT64", "TEXT"].includes(fields[0][1]) ||
      keys.length + 2 !== signature.length ||
      keys.some(([k, t]) => t !== "TEXT" || ["time", "measurement", "value", "value_text"].includes(k))
    ) {
      throw Error("ambiguous or incompatible fields in " + quoted(name))
    }
    const local = keys.map((x) => x[0])
    for (const k of local) tags.add(k)
    return { name, time: time[0][0], local, numeric: fields[0][1] === "FLOAT64" }
  })
  return sources
    .map(({ name, time, local, numeric }) => {
      const cols = [
        quoted(time) + ' AS "time"',
        label(name) + " AS measurement",
        ...[...tags].map((t) => (local.includes(t) ? quoted(t) : "CAST(NULL AS TEXT) AS " + quoted(t))),
        (numeric ? '"value"' : "CAST(NULL AS DOUBLE PRECISION)") + ' AS "value"',
        (numeric ? "CAST(NULL AS TEXT)" : '"value"') + " AS value_text",
      ]
      return "SELECT " + cols.join(", ") + " FROM " + quoted(name)
    })
    .join(" UNION ALL ")
}
export async function combine(c, operator, reviewer, database, name, replace = false, compare) {
  const help = await call(c, "get_sql_help", { topic: "views" })
  assert.match(help.topics[0].description, /UNION ALL/)
  const tables = await discover(c, database, "TIME_SERIES", 37)
  const statement = union(tables)
  const create = (replace ? "CREATE OR REPLACE" : "CREATE") + " VIEW " + quoted(name) + " AS " + statement
  const { limits } = await call(c, "get_status")
  assert.ok(Buffer.byteLength(create) <= limits.maxStatementBytes)
  const args = { database, statement, timeoutMs: limits.timeoutMs }
  const explain = await query(c, args, "explain_sql")
  assert.ok(explain.rows.length && !explain.plan.analyze)
  if (compare) await compare(args, explain)
  const prepared = await call(c, "prepare_change", {
    database,
    statement: create,
    requestId: randomUUID(),
    timeoutMs: limits.changeTimeoutMs,
  })
  assert.equal(prepared.target, name)
  if (replace) assert.equal(prepared.approvalRequired, true)
  const sources = tables.map((t) => t.name).sort()
  assert.deepEqual(prepared.effects[0].dependencies.toSorted(), sources)
  if (prepared.approvalRequired) await review(operator, reviewer, prepared)
  const applied = await call(c, "execute_change", execution(prepared))
  timed(applied)
  assert.equal(applied.state, "APPLIED")
  const [view] = (await call(c, "describe_object", { database, name, kind: "SQL_VIEW" })).items
  assert.deepEqual(view.dependencies.map((t) => t.name).sort(), sources)
  assert.equal(view.definition.split("UNION ALL").length, sources.length)
  return { tables, view, applied, explain }
}
