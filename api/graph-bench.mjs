// Graph queries and independent source predicates. Print counts, not samples.
import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { execFileSync } from "node:child_process"
import { readFileSync } from "node:fs"
import { gql, read, ids, replay, graphQuery } from "./graph-lab.mjs"
import { call } from "./mcp-client.mjs"

export function peakMiB(n) {
  const pid = n.child.pid
  assert(Number.isInteger(pid) && pid > 0)
  if (process.platform === "win32")
    return n2(
      Number(
        execFileSync(
          "powershell.exe",
          ["-NoProfile", "-NonInteractive", "-Command", "(Get-Process -Id " + pid + ").PeakWorkingSet64"],
          { encoding: "utf8", windowsHide: true }
        ).trim()
      ) / 1048576
    )
  if (process.platform === "linux")
    return n2(Number(readFileSync("/proc/" + pid + "/status", "utf8").match(/VmHWM:\s+(\d+)/)[1]) / 1024)
  return null
}
const quoted = (s) => '"' + s.replaceAll('"', '""') + '"'
const literal = (s) => "'" + s.replaceAll("'", "''") + "'"
const timestamp = (s) => "TIMESTAMPTZ " + literal(s)
const day = "2026-12-24T00:00:00Z",
  dayEnd = "2026-12-25T00:00:00Z"
const hour = "2026-12-24T12:00:00Z",
  hourEnd = "2026-12-24T13:00:00Z"
const cut = "2026-12-24T12:30:00Z"
const meter = "Meter_Input.Watt"
const names = [meter, "Output.Watt", "Fan 1.Watt", "Lift.Watt"]
const between = (lo, hi) => "time >= " + timestamp(lo) + " AND time < " + timestamp(hi)
const n2 = (n) => Math.round(n * 100) / 100
const percentile = (v, p) => [...v].sort((a, b) => a - b)[Math.ceil(p * v.length) - 1]
export async function synthetic(pg, layout) {
  if (layout === "readings")
    await pg.query(
      'CREATE TIMESERIES TABLE readings (time TIMESTAMPTZ NOT NULL,tag TEXT NOT NULL,"type" TEXT NOT NULL,occurrence TEXT NOT NULL,value DOUBLE PRECISION) TIME time TAGS (tag,"type",occurrence)'
    )
  for (const [i, name] of names.entries()) {
    if (layout === "tables")
      await pg.query(
        "CREATE TIMESERIES TABLE " +
          quoted(name) +
          ' (time TIMESTAMPTZ NOT NULL,"Type" TEXT NOT NULL, value DOUBLE PRECISION) TIME time TAGS ("Type")'
      )
    const rows = []
    for (const delta of [-2, -1, 0, 1, 2]) {
      for (let j = 0; j < 96; j++) {
        const tm = new Date(Date.parse(day) + delta * 86400000 + j * 900000).toISOString()
        const point = (type, occ) =>
          "(" +
          literal(tm) +
          "," +
          (layout === "readings" ? literal(name) + "," + literal(type) + "," + literal(occ) : literal(type)) +
          "," +
          (i * 10 + (j % 17)) +
          ")"
        rows.push(point("live", "1"), point("stale", "1"))
        if (layout === "readings" && j === 50) rows.push(point("live", "2|β"))
      }
    }
    await pg.query(
      "INSERT INTO " + (layout === "tables" ? quoted(name) : "readings") + " VALUES " + rows.join(",")
    )
  }
}
async function channels(pg, layout, real) {
  const column = layout === "events" ? "measurement" : "tag"
  const type = layout === "readings" ? "type" : "Type"
  const candidates = !real
    ? names
    : layout === "tables"
      ? real.series
          .filter(
            (t) =>
              t.signature.some(([n, k]) => n === "value" && k === "FLOAT64") &&
              t.signature.some(([n]) => n === type)
          )
          .map((t) => t.name)
      : (
          await pg.query(
            "SELECT DISTINCT " + quoted(column) + " AS name FROM " + quoted(layout) + " ORDER BY 1 LIMIT 1000"
          )
        ).rows.map((r) => r.name)
  const rank = (s) => (s === meter ? 0 : /watt/i.test(s) ? 1 : /power|meter/i.test(s) ? 2 : 3)
  const result = []
  for (const name of candidates.filter(Boolean).sort((a, b) => rank(a) - rank(b) || a.localeCompare(b))) {
    const source = layout === "tables" ? name : layout
    const base = layout === "tables" ? [] : [{ name: column, value: name }]
    const terms = base.map((t) => quoted(t.name) + " = " + literal(t.value))
    const row = (
      await pg.query(
        "SELECT " +
          quoted(type) +
          " AS category FROM " +
          quoted(source) +
          " WHERE " +
          [...terms, between(hour, hourEnd), "value IS NOT NULL", quoted(type) + " IS NOT NULL"].join(
            " AND "
          ) +
          " ORDER BY category LIMIT 1"
      )
    ).rows[0]
    if (!row?.category) continue
    const tags = [...base, { name: type, value: row.category }]
    if (layout === "readings") tags.push({ name: "occurrence", mode: "ANY" })
    result.push({ source, field: "value", tags, allowFanout: layout === "readings" })
    if (result.length === 4) break
  }
  assert.equal(result.length, 4, "need four numeric streams during the frozen hour")
  assert.equal(layout === "tables" ? result[0].source : result[0].tags[0].value, meter)
  return result
}
function direct(bindings, selected, signalIds, lo, hi, raw) {
  // Build independent, ordinary per-table SQL. No graph tables, resolver
  // output, or graph-derived identity filters participate in the oracle.
  const statements = selected.flatMap(([i, from, to]) => {
    const b = bindings[i]
    const start = from && from > lo ? from : lo,
      end = to && to < hi ? to : hi
    if (start >= end) return []
    const filters = [
      between(start, end),
      "value IS NOT NULL",
      ...b.tags.filter((t) => t.value).map((t) => quoted(t.name) + " = " + literal(t.value)),
    ]
    const occurrence = b.tags.some((t) => t.name === "occurrence")
    const key = occurrence ? "occurrence" : "CAST('' AS TEXT)"
    const suffix = occurrence ? ", occurrence" : ""
    const group = "time_bucket('1 minute',time)"
    const metric = raw ? "1 AS samples,value" : "count(value) AS samples, avg(value) AS value"
    return [
      "SELECT " +
        (raw ? "time" : group) +
        " AS ts," +
        literal(signalIds[i]) +
        " AS signal_id," +
        key +
        " AS occurrence," +
        metric +
        " FROM " +
        quoted(b.source) +
        " WHERE " +
        filters.join(" AND ") +
        (raw ? "" : " GROUP BY " + group + suffix),
    ]
  })
  return {
    statement: statements.length
      ? statements.join(" UNION ALL ") + " ORDER BY 1,2,3"
      : "SELECT 0 WHERE false",
    parameters: [],
  }
}
// The first coordinate of the readings fixture is occurrence. Decode its
// byte length so embedded separators do not change the point identity.
function firstCoordinate(key) {
  const part = key.slice(key.indexOf("|") + 1)
  if (part.startsWith("-")) return null
  const prefix = /^(\d+):/.exec(part)
  assert(prefix, "malformed graph series key")
  return Buffer.from(part.slice(prefix[0].length)).subarray(0, Number(prefix[1])).toString()
}
function normalize(rows, graph, bindings, signalIds, raw = false) {
  return rows
    .map((r) => {
      const t = r[0] instanceof Date ? r[0].getTime() : r[0]
      const i = signalIds.indexOf(r[1])
      assert(i >= 0)
      const many = bindings[i].tags.some((t) => t.name === "occurrence")
      const occurrence = graph ? (many ? firstCoordinate(r[2]) : "") : r[2]
      return [t, i, occurrence, raw ? 1 : +r[graph ? 4 : 3], +r[graph ? 5 : 4]]
    })
    .sort(
      (a, b) =>
        String(a[0]).localeCompare(String(b[0])) ||
        a[1] - b[1] ||
        String(a[2]).localeCompare(String(b[2])) ||
        a[4] - b[4]
    )
}
function identical(a, b, raw = false) {
  assert.equal(a.length, b.length, "different result sizes")
  for (let i = 0; i < a.length; i++) {
    const [ts, meterId, occ, count, v] = a[i]
    const [t2, m2, o2, c2, w] = b[i]
    assert(ts === t2 && meterId === m2 && occ === o2 && count === c2, "point membership differs at row " + i)
    assert(
      Object.is(v, w) || (!raw && Math.abs(v - w) <= 1e-10 * Math.max(1, Math.abs(v), Math.abs(w))),
      "value differs at row " + i
    )
  }
}
async function timed(n, pg, plan) {
  await n.control("scan-samples")
  const t = performance.now()
  const rows = await replay(pg, plan)
  const ms = n2(performance.now() - t)
  const { files, groups, rowsDecoded, parquetBytesRead, columns } = await n.control("scan-finish")
  return {
    rows,
    ms,
    scan: { files, groups, rowsDecoded, bytes: parquetBytesRead, hasValue: columns.includes("value") },
  }
}
export async function benchmark(n, pg, db, layout, real, repeats, cold) {
  assert(Number.isInteger(repeats) && repeats > 0 && repeats <= 100)
  const bindings = await channels(pg, layout, real)
  const key = "fixture_" + layout
  const databaseId = "db-" + db
  const graph = key + "_locations",
    kind = key + "_groups"
  const signalIds = bindings.map((_, i) => key + "_s" + i)
  const location = { graphId: graph, nodeId: "room" },
    all = { graphId: graph, nodeId: "site" },
    subset = { graphId: kind, nodeId: "motors" }
  const edit = async (input) => {
    const payload = { requestId: randomUUID(), ...input }
    const result = real
      ? await call(real.c, "apply_graph_changes", { database: db, ...payload })
      : await read(n, "ApplyGraph", { databaseId, ...payload })
    assert.equal(result.state, "APPLIED", JSON.stringify(result.issues))
    return result.graph ?? result
  }
  const both = {
    createIfMissing: true,
    expectedRevision: "ABSENT",
    mode: "TREE",
    effectiveAt: "2000-01-01T00:00:00Z",
  }
  const nodes = (keys) => keys.map((id) => ({ id, name: "Synthetic " + id }))
  const existing = real ? (await gql(n, "Graphs", { databaseId })).items : []
  const l =
    existing.find((g) => g.name === graph) ??
    (await edit({
      ...both,
      graph,
      root: "site",
      nodes: nodes(["site", "room", "annex", "empty"]),
      edges: ["room", "annex", "empty"].map((to) => ({ from: "site", to })),
      measurements: bindings.map((binding, i) => ({
        id: "l" + i,
        parent: i < 2 ? "room" : "annex",
        newSignal: {
          id: signalIds[i],
          name: "Channel " + i,
          unit: "test",
          binding: { ...binding, deviceId: key + "_" + i },
        },
      })),
    }))
  if (!existing.some((g) => g.name === kind))
    await edit({
      ...both,
      graph: kind,
      edgeKind: "GROUPS",
      root: "plant",
      nodes: nodes(["plant", "motors", "other"]),
      edges: ["motors", "other"].map((to) => ({ from: "plant", to })),
      measurements: signalIds.map((signalId, i) => ({
        signalId,
        id: "g" + i,
        parent: i % 2 ? "other" : "motors",
      })),
    })
  if (l.linkCount !== 9)
    await edit({
      graphId: graph,
      expectedRevision: l.revision,
      effectiveAt: cut,
      moves: [
        { linkId: "l0", newParent: "annex" },
        { linkId: "l2", newParent: "room" },
      ],
    })
  const selection = async (selectors, other) =>
    read(n, "ResolveGraph", { databaseId, selectors, combine: "ALL", ...other })
  const expect = async (selectors, at, which) => {
    const exp = which.map((i) => signalIds[i])
    assert.deepEqual(ids(await selection(selectors, { asOf: at })), exp)
    if (real)
      assert.deepEqual(
        ids(
          await call(real.c, "resolve_graph_measurements", {
            database: db,
            selectors,
            combine: "ALL",
            asOf: at,
          })
        ),
        exp
      )
  }
  await expect([location], hour, [0, 1])
  await expect([location], cut, [1, 2])
  await expect([subset], cut, [0, 2])
  await expect([location, subset], hour, [0])
  await expect([location, subset], cut, [2])
  const rev = await read(n, "Memberships", { databaseId, signalId: signalIds[0], asOf: cut })
  assert.deepEqual(rev.items.map((i) => i.path[1]).sort(), ["annex", "motors"])
  console.log("PASS", layout, "two independent inventories, intersection and reverse lookup")
  const cases = [
    ["empty", [{ ...all, nodeId: "empty" }], []],
    ["one", [{ ...all, nodeId: "signal:" + signalIds[0] }], [[0]]],
    ["subset", [subset], [[0], [2]]],
    ["all", [all], [[0], [1], [2], [3]]],
    [
      "switch",
      [location, subset],
      [
        [0, null, cut],
        [2, cut],
      ],
    ],
  ]
  const output = []
  const before = peakMiB(n)
  for (const [lo, hi, span] of [
    [hour, hourEnd, "hour"],
    [day, dayEnd, "day"],
  ]) {
    for (const [name, selectors, expected] of cases) {
      const params = { start: lo, end: hi, aggregate: "AVG", bucket: "1 minute" }
      const data = await selection(selectors, params)
      const sql = direct(bindings, expected, signalIds, lo, hi, false)
      let template = data.templates[1]
      if (name === "empty") {
        assert.equal(data.totalCount, 0)
        template = (await selection([all], params)).templates[1]
        template.parameters[0].value = "empty"
      }
      assert(template)
      const explain = await replay(pg, { ...template, statement: "EXPLAIN " + template.statement })
      const details = explain.find((r) => r[0] === "graph")?.[1] ?? ""
      assert(
        details.includes("selected_signals=" + expected.length) &&
          details.includes("scan_skipped=" + !expected.length),
        details
      )
      const indexes = [...details.matchAll(/index_us=(\d+)/g)].reduce((acc, m) => acc + Number(m[1]), 0)
      const verify = (g, d) => {
        identical(normalize(g.rows, true, bindings, signalIds), normalize(d.rows, false, bindings, signalIds))
        if (!expected.length)
          assert(
            !g.scan.hasValue &&
              g.scan.files === 0 &&
              g.scan.groups === 0 &&
              g.scan.bytes === 0 &&
              g.scan.rowsDecoded === 0,
            "empty graph selection touched samples"
          )
        else {
          assert(g.rows.length > 0, "unexpected empty benchmark window")
          for (const { scan } of [g, d])
            assert(
              scan.files > 0 && scan.groups > 0 && scan.rowsDecoded > 0 && scan.bytes > 0 && scan.hasValue,
              "non-empty query has no sample scan evidence"
            )
          assert(g.scan.files <= d.scan.files + 2, "graph query scanned unrelated files")
          assert(g.scan.groups <= d.scan.groups + 2, "graph query scanned unrelated row groups")
          assert(g.scan.bytes <= d.scan.bytes * 1.25 + 65536, "graph query read too many sample bytes")
          if (real && span === "hour" && name === "one") {
            const total = Number(real.series.find((t) => t.name === bindings[0].source)?.estimatedRows)
            if (total > 1_000_000) {
              assert(
                g.scan.rowsDecoded < total / 4 && d.scan.rowsDecoded < total / 4,
                "one-hour scan failed to prune history"
              )
            }
          }
        }
      }
      if (process.env.GRAPH_COLD === "1")
        cold.push({
          layout,
          span,
          name,
          graph: (client) => timed(n, client, template),
          direct: (client) => timed(n, client, sql),
          verify: (g, d) =>
            verify({ rows: g.rows, scan: g.stats.scan }, { rows: d.rows, scan: d.stats.scan }),
        })
      const runs = { direct: [], graph: [] }
      let scans,
        rows = 0
      for (let k = 0; k <= repeats; k++) {
        const a = await timed(n, pg, k % 2 ? sql : template)
        const b = await timed(n, pg, k % 2 ? template : sql)
        const g = k % 2 ? b : a,
          d = k % 2 ? a : b
        verify(g, d)
        runs.graph.push(g.ms)
        runs.direct.push(d.ms)
        rows = g.rows.length
        if (k === 0) scans = { graph: g.scan, direct: d.scan }
      }
      const timing = (v) => ({
        first: v[0],
        p50: percentile(v.slice(1), 0.5),
        p95: percentile(v.slice(1), 0.95),
      })
      const result = {
        layout,
        span,
        name,
        rows,
        graphMs: timing(runs.graph),
        directMs: timing(runs.direct),
        indexUs: indexes,
        scans,
      }
      console.log("Graph benchmark", JSON.stringify(result))
      assert(
        result.graphMs.p95 < 5000 + 2 * result.directMs.p95,
        "graph plan exceeds latency budget relative to direct SQL"
      )
      output.push(result)
    }
  }
  // An exact raw-point comparison around the topology boundary, in small
  // windows. Preserve server timestamp precision instead of going through Date.
  for (const [name, selectors, expected] of cases.slice(1)) {
    const start = "2026-12-24T12:29:00Z",
      end = "2026-12-24T12:31:00Z"
    const r = await selection(selectors, { start, end, aggregate: "RAW" })
    const sql = direct(bindings, expected, signalIds, start, end, true)
    const precise = async ({ statement, parameters }) =>
      (
        await pg.query({
          text: statement,
          values: parameters.map((p) => p.value),
          rowMode: "array",
          types: { getTypeParser: () => (s) => s },
        })
      ).rows
    const a = normalize(await precise(r.templates[1]), true, bindings, signalIds, true)
    const b = normalize(await precise(sql), false, bindings, signalIds, true)
    identical(a, b, true)
    if (name === "switch") assert(a.length > 0)
  }
  const { rssBytes } = await n.control("usage")
  const peak = peakMiB(n)
  console.log(
    "PASS",
    layout,
    "point identity, aggregate equality and pruning",
    JSON.stringify({ repeats, rssMiB: n2(rssBytes / 1048576), peakMiB: peak, peakBeforeMiB: before })
  )
  if (peak)
    assert(peak - before < 512, "four-channel graph queries added more than 512 MiB to peak resident memory")
  if (real || process.env.GRAPH_BENCH_UI === "1") {
    const [, selectors, selected] = cases.find(([name]) => name === "switch")
    const oracle = normalize(
      await replay(pg, direct(bindings, selected, signalIds, hour, hourEnd, false)),
      false,
      bindings,
      signalIds
    )
    const verify = (rows) => {
      // Only minute bucket starts are converted to epoch milliseconds.
      // Raw timestamps above keep the server's full nanosecond text.
      const copy = rows.map(([t, ...rest]) => [Date.parse(t), ...rest])
      identical(normalize(copy, true, bindings, signalIds), oracle)
    }
    if (real) {
      const via = await call(real.c, "resolve_graph_measurements", {
        database: db,
        selectors,
        combine: "ALL",
        start: hour,
        end: hourEnd,
        bucket: "1 minute",
        aggregate: "AVG",
        pageSize: 1,
      })
      assert(via.nextCursor)
      const sample = await graphQuery(real.c, via.templates[1], db, "run_query", { pageSize: 7 })
      verify(sample.rows)
      console.info(
        "PASS",
        layout,
        "MCP paged switch chart",
        JSON.stringify({ rows: sample.rows.length, pages: sample.pages, executionMs: sample.executionMs })
      )
    }
    if (real?.ui || process.env.GRAPH_BENCH_UI === "1") {
      const { renderSwitch } = await import("./graph-browser.mjs")
      const displayed = await renderSwitch(n, graph, kind, hour, hourEnd)
      verify(displayed)
      console.info("PASS", layout, "dashboard chart, table and Open SQL", displayed.length, "buckets")
    }
  }
  return output
}
