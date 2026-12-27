// Compare the executable with upstream products, exercising real HTTP and PGWire.
import { randomUUID } from "node:crypto"
import { readFile, writeFile } from "node:fs/promises"
import assert from "node:assert/strict"
import { join } from "node:path"
import { setTimeout as delay } from "node:timers/promises"
import pg from "pg"
import { root, fixture, testLab, until } from "./lab.mjs"
import { temporary, stableReadEndpoint } from "./reference-lab.mjs"
import { chromium } from "playwright-core"

const versions = {
  postgres: "postgres:17-alpine",
  influx: "influxdb:1.8.10",
  prometheus: "prom/prometheus:v3.5.0",
  grafana: "grafana/grafana:12.4.0",
}
const from = 1735689600
const lp = await fixture("readings.lp")
const rollup = (await fixture("rollup.influxql")).trim()
const selected = process.argv.slice(2)
const run = (name) => !selected.length || selected.includes(name)
async function request(url, options = {}) {
  const r = await fetch(url, { signal: AbortSignal.timeout(20000), ...options })
  const text = await r.text()
  assert(r.ok, r.status + " " + url + " " + text.slice(0, 600))
  return text ? JSON.parse(text) : null
}
const post = (body, headers = {}) => ({ method: "POST", headers, body })
async function postgres(node) {
  const password = randomUUID()
  const ref = await temporary(versions.postgres, 5432, [
    "-e",
    "POSTGRES_USER=lab",
    "-e",
    "POSTGRES_PASSWORD=" + password,
  ])
  const m = await node.pg()
  let p
  try {
    p = await until(
      async () => {
        const c = new pg.Client({
          host: "127.0.0.1",
          port: ref.port,
          user: "lab",
          password,
          database: "lab",
          connectionTimeoutMillis: 1500,
        })
        c.on("error", () => {})
        try {
          await c.connect()
          return c
        } catch (e) {
          await c.end()
          throw e
        }
      },
      35000,
      "PostgreSQL 17",
      350
    )
    console.log("Comparing against", (await p.query("SELECT version()")).rows[0].version.split(" (")[0])
    async function compare(text, values = []) {
      let expected, actual
      try {
        const opts = { text, values, rowMode: "array" }
        expected = await p.query(opts)
        actual = await m.query(opts)
        assert.deepEqual(actual.rows, expected.rows)
        assert.deepEqual(
          actual.fields.map((f) => f.dataTypeID),
          expected.fields.map((f) => f.dataTypeID)
        )
      } catch (e) {
        console.error("Query failed", text.slice(0, 400), e.message)
        throw e
      }
      return actual.rows
    }
    const doc = await readFile(join(root, "docs/json-sql.md"), "utf8")
    const blocks = [...doc.matchAll(/\x60{3}sql\r?\n([\s\S]*?)\x60{3}/g)].map((m) => m[1].trim())
    assert.equal(blocks.length, 6)
    for (const stmt of blocks[0].split(";").filter((t) => t.trim())) await compare(stmt)
    for (const i of [1, 2, 3, 4]) await compare(blocks[i], i === 3 ? ["M7", '{"state":"run"}'] : [])
    await compare("BEGIN")
    assert.deepEqual(await compare(blocks[5]), [[26]])
    await compare("ROLLBACK")
    await compare(blocks[2])
    for (const v of [null, "{}", '{"v":null}', '{"v":"null"}', '{"v":0}', '{"v":9007199254740993}']) {
      await compare(
        "SELECT $1::jsonb ? 'v' AS has_value, ($1::jsonb->'v') IS NULL AS missing, jsonb_typeof($1::jsonb->'v') AS kind, $1::jsonb->>'v' AS txt",
        [v]
      )
    }
    const raw = ' { "x" : 11, "x" : 9007199254740993, "a.b" : [1,0] } '
    await compare(
      "SELECT $1::text::json::text AS original, $1::text::jsonb->>'x' AS last_value, $1::text::jsonb->'a.b'->>-1 AS tail",
      [raw]
    )
    await compare(
      "SELECT payload->'data' AS doc, payload->>'state' AS mode FROM telemetry ORDER BY machine, recorded_at"
    )
    for (const v of ["{}", '{"t": "n/a"}', '{"t": "22.3"}', '{"t":false}', '{"t":null}']) {
      await compare(
        "SELECT JSON_VALUE($1::jsonb, '$.t' RETURNING DOUBLE PRECISION NULL ON EMPTY NULL ON ERROR) AS x",
        [v]
      )
    }
    await node.persist(true)
    for (const i of [1, 2, 4, 5]) await compare(blocks[i])
    console.info(
      "PASS PostgreSQL 17 reference, all SQL guide examples, result OIDs, JSON and JSONB, NULLs, rollback and Parquet reads"
    )
  } finally {
    await p?.end()
    await ref.stop()
  }
}

async function prometheus(node) {
  const points = [
    "# TYPE readings_temperature gauge",
    'readings_temperature{machine="M7"} 20 1735689600',
    'readings_temperature{machine="M7"} 22 1735689630',
    'readings_temperature{machine="M7"} 24 1735689660',
    'readings_temperature{machine="M8"} 30 1735689600',
    "# EOF",
    "",
  ].join("\n")
  const setup =
    "printf '%s' '" +
    points +
    "' > /tmp/seed.prom && /bin/promtool tsdb create-blocks-from openmetrics /tmp/seed.prom /prometheus && exec /bin/prometheus --config.file=/etc/prometheus/prometheus.yml --storage.tsdb.path=/prometheus --storage.tsdb.retention.time=2000d"
  const ref = await temporary(versions.prometheus, 9090, ["--entrypoint", "/bin/sh"], ["-c", setup])
  try {
    await ref.check("/-/ready")
    const filter = 'readings_temperature{machine="M7"}',
      q = (await fixture("window.promql")).trim()
    const table = [
      ["query", { query: filter, time: from + 60 }],
      ["query_range", { query: q, start: from, end: from + 60, step: 30 }],
      ["query", { query: "avg by (machine) (readings_temperature)", time: from + 60 }],
      ["query", { query: 'readings_temperature{machine=~"M[78]"}', time: from + 30 }],
      ["query", { query: filter, time: from + 360 }],
      ["query", { query: filter, time: from - 5 }],
      ["query", { query: "sum(readings_temperature)", time: from + 60 }],
      ["series", { "match[]": "readings_temperature", start: from, end: from + 60 }],
      ["label/machine/values", { "match[]": "readings_temperature", start: from, end: from + 60 }],
      ["labels", { "match[]": "readings_temperature", start: from, end: from + 60 }],
    ]
    for (const [method, args] of table) {
      const url = "/api/v1/" + method + "?" + new URLSearchParams(args)
      const [expected, actual] = await Promise.all([request(ref.url + url), request(node.http + url)])
      assert.equal(actual.status, "success")
      if (args.query === q)
        assert.deepEqual(
          expected.data.result[0].values.map((v) => v[1]),
          ["20", "21", "23"]
        )
      try {
        assert.deepEqual(actual.data, expected.data)
      } catch (e) {
        console.error("Mismatch", url)
        throw e
      }
    }
    console.info(
      "PASS Prometheus 3.5 reference, selectors, aggregation, range boundaries, staleness and metadata"
    )
  } finally {
    await ref.stop()
  }
}

async function influx(url, q, method = "GET", epoch = "ms") {
  const params = new URLSearchParams({ db: "lab", q })
  if (epoch) params.set("epoch", epoch)
  const data = await (method === "GET"
    ? request(url + "/query?" + params)
    : request(url + "/query", post(params)))
  assert(!data.error && !data.results?.some((r) => r.error), q + " " + JSON.stringify(data).slice(0, 320))
  return data.results.flatMap((r) => r.series || [])
}
function normalize(series) {
  // Compare whole series. InfluxDB has no specified order for independent tags.
  return series
    .map((s) => ({
      ...s,
      values: s.values.map((r) =>
        r.map((v) => (typeof v === "string" ? v.replace(/\.000000000Z$/, "Z") : v))
      ),
    }))
    .sort((a, b) => JSON.stringify(a.tags || {}).localeCompare(JSON.stringify(b.tags || {})))
}
async function checkInflux(ref, leader) {
  await request(ref.url + "/query", post(new URLSearchParams({ q: "CREATE DATABASE lab" })))
  await request(ref.url + "/write?db=lab&precision=s", post(lp))
  await request(ref.url + "/write?db=lab&precision=s", post(lp))
  await leader.lp(lp)
  for (const ep of [ref.url, leader.http]) {
    const r = await fetch(ep + "/ping")
    assert.equal(r.status, 204)
    console.log("Influx API", r.headers.get("x-influxdb-version"))
  }
  const both =
    'SELECT mean("temperature") AS "avg_c" FROM "autogen"."readings" WHERE ("machine" =~ /^M[78]$/) AND time >= 1735689600000ms AND time <= 1735689779999ms GROUP BY time(1m), "machine" fill(null)'
  const queries = [
    "SHOW MEASUREMENTS",
    'SHOW FIELD KEYS FROM "readings"',
    'SHOW TAG KEYS FROM "readings"',
    'SHOW TAG VALUES FROM "readings" WITH KEY = "machine"',
    'SHOW TAG VALUES FROM "readings" WITH KEY = "machine" WHERE "machine" =~ /M7/',
    rollup,
    both,
    'SELECT "temperature","pressure" FROM "lab"."autogen"."readings" GROUP BY "machine" ORDER BY time DESC LIMIT 3',
    'SELECT last("temperature") FROM "readings" WHERE time >= 1735689600s GROUP BY "machine"',
    rollup.replace("fill(null)", "fill(previous)"),
    rollup.replace("fill(null)", "fill(none)"),
    rollup.replace("fill(null)", "fill(0)"),
    'SELECT count("temperature") FROM "readings" GROUP BY "machine"',
    // Math in the SELECT list, including names, fill order and selector times.
    'SELECT "temperature"  *-1 FROM "readings" GROUP BY "machine"',
    'SELECT ("temperature" - 32) / 1.8 AS "c", -"pressure", "temperature" + "pressure" FROM "readings" GROUP BY "machine"',
    'SELECT "temperature" / 0, "temperature" % 7 FROM "readings" GROUP BY "machine"',
    'SELECT last("temperature") * -1 FROM "readings" GROUP BY "machine"',
    'SELECT max("temperature") - min("temperature"), sum("temperature") / count("temperature"), count("temperature") / 2, count("temperature") % 2 FROM "readings" GROUP BY "machine"',
    ...["null", "none", "previous", "0", "5"].map((fill) =>
      rollup
        .replace('mean("temperature")', 'mean("temperature") * 2 + 1')
        .replace("fill(null)", `fill(${fill})`)
    ),
  ]
  const mismatches = []
  for (const q of queries)
    for (const method of ["GET", "POST"]) {
      try {
        const expected = normalize(await influx(ref.url, q, method))
        const result = normalize(await influx(leader.http, q, method))
        assert.deepEqual(result, expected)
      } catch (e) {
        if (method === "GET") console.error(q, e.message.slice(0, 350))
        mismatches.push(method + " " + q)
      }
    }
  for (const precision of ["ns", "u", "s", null]) {
    const q = 'SELECT "temperature" FROM "readings" WHERE "machine" = \'M7\''
    assert.deepEqual(
      normalize(await influx(leader.http, q, "POST", precision)),
      normalize(await influx(ref.url, q, "POST", precision))
    )
  }
  for (const ep of [ref.url, leader.http]) {
    const [policy] = await influx(ep, 'SHOW RETENTION POLICIES ON "lab"')
    const row = policy.values.find((r) => r[policy.columns.indexOf("name")] === "autogen")
    assert.equal(row[policy.columns.indexOf("default")], true)
    const error = await fetch(
      ep + "/query?" + new URLSearchParams({ db: "lab", q: "SELECT mean( FROM readings" })
    )
    const body = await error.json()
    assert(!error.ok || body.error || body.results?.[0]?.error)
  }
  if (mismatches.length === 0)
    console.info(
      "PASS InfluxDB 1.8 reference, GET and POST, tags, fields, variables, epochs, retention, duplicates, intervals, fill modes and errors"
    )
  return mismatches
}
const ds = (uid) => ({ type: "influxdb", uid })
function frameValues(data) {
  const result = data.results?.A
  assert(
    result && !result.error && result.frames?.length,
    "Grafana result " + JSON.stringify(data).slice(0, 500)
  )
  // Retain every UTC time, value and null while ignoring the installation UID.
  return result.frames
    .flatMap((frame) => {
      const [times, ...fields] = frame.data.values
      return fields.map((values) => [times, values])
    })
    .sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b)))
}
async function dashboards(graf, ref, lab, leader, credentials) {
  const proxy = await stableReadEndpoint([leader, ...lab.nodes.filter((n) => n !== leader)])
  let browser
  const headers = {
    Authorization: "Basic " + Buffer.from(credentials).toString("base64"),
    "Content-Type": "application/json",
  }
  const g = (url, body) =>
    request(graf.url + "/api/" + url, { headers, ...(body ? post(JSON.stringify(body), headers) : {}) })
  try {
    const dashboard = JSON.parse(await readFile(join(root, "tests/grafana/machines.json"), "utf8"))
    const endpoints = [
      ["monsterdb", proxy.port, "POST"],
      ["monsterdb-get", proxy.port, "GET"],
      ["influx18", ref.port, "POST"],
    ]
    for (const [uid, port, httpMode] of endpoints) {
      await g("datasources", {
        ...ds(uid),
        name: uid,
        access: "proxy",
        url: "http://host.docker.internal:" + port,
        database: "lab",
        jsonData: { dbName: "lab", version: "InfluxQL", httpMode, timeInterval: "1s" },
      })
      const health = await g("datasources/uid/" + uid + "/health")
      assert.equal(health.status, "OK", JSON.stringify(health))
      const q = dashboard.templating.list[0].query
      const tags = await g("datasources/proxy/uid/" + uid + "/query?" + new URLSearchParams({ db: "lab", q }))
      assert.deepEqual(tags.results[0].series[0].values, [
        ["machine", "M7"],
        ["machine", "M8"],
      ])
    }
    const saved = await g("dashboards/db", { dashboard, overwrite: true })
    const loaded = (await g("dashboards/uid/" + saved.uid)).dashboard
    assert.deepEqual(
      loaded.panels.map((p) => p.targets[0].query),
      dashboard.panels.map((p) => p.targets[0].query)
    )
    async function panel(p, uid) {
      const target = p.targets[0]
      const query = target.query.replace("$machine", "M7")
      const body = {
        queries: [{ ...target, datasource: ds(uid), query, maxDataPoints: 900, intervalMs: 60000 }],
        from: String(Date.parse(loaded.time.from)),
        to: String(Date.parse(loaded.time.to)),
      }
      return frameValues(await g("ds/query", body))
    }
    const reference = await Promise.all(loaded.panels.map((p) => panel(p, "influx18")))
    const times = [from * 1000, (from + 60) * 1000, (from + 120) * 1000]
    assert.deepEqual(reference, [
      [[times, [21, 24, null]]],
      [
        [times, [21, 24, null]],
        [times, [30, null, null]],
      ],
    ])
    async function verify() {
      for (const uid of ["monsterdb", "monsterdb-get"]) {
        const result = await Promise.all(loaded.panels.map((p) => panel(p, uid)))
        assert.deepEqual(result, reference)
      }
    }
    await verify()
    const math = {
      targets: [
        {
          ...loaded.panels[0].targets[0],
          query: 'SELECT "temperature"  *-1 FROM "readings" WHERE "machine" = \'M7\' AND $timeFilter',
        },
      ],
    }
    const negated = [
      [
        [times[0], times[0] + 30000, times[1]],
        [-20, -22, -24],
      ],
    ]
    for (const uid of ["influx18", "monsterdb", "monsterdb-get"])
      assert.deepEqual(await panel(math, uid), negated)
    const pgc = await leader.pg()
    const sql = await pgc.query(
      "SELECT machine, date_bin(INTERVAL '1 minute',time,TIMESTAMPTZ '1970-01-01 00:00:00+00') as bucket,avg(temperature) AS avg_c FROM readings GROUP BY 1,2 ORDER BY 1,2"
    )
    assert.deepEqual(
      sql.rows.map((x) => [x.machine, x.bucket.getTime(), x.avg_c]),
      [
        ["M7", times[0], 21],
        ["M7", times[1], 24],
        ["M8", times[0], 30],
      ]
    )
    browser = await chromium.launch({
      executablePath:
        process.env.MDB_CHROME ||
        (process.platform === "win32"
          ? "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe"
          : process.platform === "darwin"
            ? "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
            : "/usr/bin/chromium"),
      headless: true,
    })
    const page = await browser.newPage({ viewport: { width: 1440, height: 910 }, locale: "en-US" })
    const login = await page.request.post(graf.url + "/login", {
      data: { user: "admin", password: credentials.slice(6) },
    })
    assert(login.ok(), "Grafana browser login failed")
    const observed = []
    page.on("response", async (r) => {
      if (!r.url().includes("/api/ds/query")) return
      try {
        const d = await r.json()
        if (d.results?.A?.frames?.length) observed.push(frameValues(d))
      } catch {}
    })
    async function visit() {
      observed.length = 0
      await page.goto(graf.url + saved.url + "?orgId=1&var-machine=M7", { waitUntil: "domcontentloaded" })
      await until(
        () =>
          reference.every((item) =>
            observed.some((actual) => JSON.stringify(actual) === JSON.stringify(item))
          ),
        25000,
        "both rendered Grafana panel data responses",
        200
      )
      for (const p of loaded.panels)
        await page.getByText(p.title, { exact: true }).first().waitFor({ timeout: 15000 })
      await delay(700)
    }
    await visit()
    await page.screenshot({ path: join(root, ".local", "grafana.png") })
    const term = (await leader.status()).term
    const before = performance.now()
    await leader.kill()
    const elected = await lab.ready(lab.live(), term + 1)
    await verify()
    const recovery = performance.now() - before
    await visit()
    await leader.start()
    await lab.ready()
    await verify()
    assert(proxy.requests.some((r) => r.status === 0 && r.node === leader.id))
    for (const method of ["GET", "POST"])
      assert(proxy.requests.some((r) => r.method === method && r.status === 200 && /SELECT/i.test(r.query)))
    console.log(
      "PASS Grafana 12.4 with independent InfluxDB 1.8 panels, variables, data frames, GET/POST and failover to node",
      elected.id,
      "in",
      Math.round(recovery),
      "ms including queries"
    )
  } finally {
    await browser?.close()
    await writeFile(join(root, ".local", "grafana-requests.json"), JSON.stringify(proxy.requests, null, 2))
    await proxy.stop()
  }
}
async function grafana(lab, leader) {
  const ref = await temporary(versions.influx, 8086, ["-e", "INFLUXDB_REPORTING_DISABLED=true"])
  let graf
  try {
    await ref.check("/ping")
    const mismatches = await checkInflux(ref, leader)
    const password = randomUUID()
    graf = await temporary(versions.grafana, 3000, [
      "-e",
      "GF_SECURITY_ADMIN_PASSWORD=" + password,
      "-e",
      "GF_ANALYTICS_REPORTING_ENABLED=false",
      "-e",
      "GF_ANALYTICS_CHECK_FOR_UPDATES=false",
      "-e",
      "GF_ANALYTICS_CHECK_FOR_PLUGIN_UPDATES=false",
      "-e",
      "GF_PLUGINS_PREINSTALL_DISABLED=true",
    ])
    await graf.check("/api/health")
    await dashboards(graf, ref, lab, leader, "admin:" + password)
    assert.deepEqual(mismatches, [])
  } finally {
    await graf?.stop()
    await ref.stop()
  }
}
await testLab(async (lab, leader) => {
  await leader.lp(lp)
  if (run("postgres")) await postgres(leader)
  if (run("prometheus")) await prometheus(leader)
  if (run("grafana")) await grafana(lab, leader)
})
