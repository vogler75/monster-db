// Real files and loopback nodes. Only the test harness provisions source files.
import assert from "node:assert/strict"
import { execFile } from "node:child_process"
import { randomUUID } from "node:crypto"
import { mkdir, readFile, rename, symlink, writeFile } from "node:fs/promises"
import { dirname, join, resolve } from "node:path"
import { promisify } from "node:util"
import { binary, Lab, ports, testLab, until } from "./lab.mjs"
import { nodeYaml } from "./node-config.mjs"
import { restart } from "./bench-lab.mjs"
import { call, connect, query } from "./mcp-client.mjs"

const cli = (...args) => promisify(execFile)(binary, args, { windowsHide: true, timeout: 60000 })
const settings = { external_dir: "incoming" }
const location = "reports/weather.parquet"
const create = (name = "weather", path = location) =>
  `CREATE EXTERNAL TABLE ${name} STORED AS PARQUET LOCATION '${path}'`
const pathOf = (n) => resolve(n.dir, n.config.external_dir, location)
const select = "SELECT station, avg(temperature) AS mean FROM weather GROUP BY station ORDER BY station"
const expected = [
  { station: "east", mean: 22 },
  { station: "west", mean: 12 },
]
async function rows(n, sql) {
  const c = await n.pg()
  try {
    return (await c.query(sql)).rows
  } finally {
    await c.end()
  }
}
async function status(n, id) {
  const { externalFile } = await n.data(
    "query($id:ID!){ externalFile(tableId:$id){ nodeId location state } }",
    { id }
  )
  assert.equal(externalFile.nodeId, String(n.id))
  assert.equal(externalFile.location, location)
  return externalFile.state
}
async function install(n, content) {
  const path = pathOf(n)
  await mkdir(dirname(path), { recursive: true })
  await writeFile(path + ".tmp", content)
  await rename(path + ".tmp", path)
}
async function exported(n, name) {
  const response = await fetch(n.admin + "/tables/export?db=lab&table=" + name)
  assert.equal(response.status, 200)
  const data = Buffer.from(await response.arrayBuffer())
  assert.equal(data.subarray(-4).toString(), "PAR1")
  return data
}
async function restore(n, bytes, id) {
  const result = await fetch(n.admin + "/cluster/backup", { method: "POST" })
  assert.equal(result.status, 200)
  const file = join(n.dir, "weather.mdbpack")
  const pack = Buffer.from(await result.arrayBuffer())
  assert(!pack.includes(bytes))
  await writeFile(file, pack)
  const report = JSON.parse((await cli("verify", "--backup", file)).stdout)
  assert.deepEqual(
    report.externalFiles.map((t) => t.location),
    [location]
  )
  const lab = await Lab.create({ size: 3, settings })
  try {
    const first = lab.nodes[0]
    await mkdir(first.dir, { recursive: true })
    const config = join(first.dir, "node.yaml")
    await writeFile(config, nodeYaml(first.config))
    await cli("restore", "--backup", file, "--config", config)
    await Promise.all(lab.nodes.map((n) => n.start()))
    await lab.ready()
    for (const node of lab.nodes) {
      assert.equal(await status(node, id), "MISSING")
      await assert.rejects(rows(node, "SELECT count(*) FROM weather"), /missing or inaccessible/)
      await install(node, bytes)
      assert.deepEqual(await rows(node, select), expected)
      assert.deepEqual(await rows(node, "SELECT * FROM averages ORDER BY station"), expected)
    }
  } finally {
    await lab.close()
  }
}
let bytes
const [port] = await ports(1)
const mcp = { enabled: true, listen: "127.0.0.1:" + port, auth: { mode: "none", databases: ["lab"] } }
await testLab(
  async (lab, n) => {
    const pg = await n.pg()
    await pg.query(
      "CREATE TABLE source (id INTEGER PRIMARY KEY, station TEXT, ts TIMESTAMPTZ, temperature DOUBLE PRECISION, note JSON, doc JSONB)"
    )
    await pg.query(`INSERT INTO source VALUES (1,'east','2025-01-01',21,'{"n":1}','{"k":"east"}'),
    (2,'east','2025-01-02',23,null,null),(3,'west','2025-01-03',12,null,null)`)
    bytes = await exported(n, "source")
    await install(n, bytes)
    await pg.query("DROP TABLE source")
    const { databases } = await n.data("{databases{items{id catalogRevision}}}")
    const { createTable } = await n.data(
      "mutation($input:CreateTable!){createTable(input:$input){state issues{message}}}",
      {
        input: {
          requestId: randomUUID(),
          databaseId: "db-lab",
          expectedCatalogRevision: databases.items.find((d) => d.id === "db-lab").catalogRevision,
          name: "weather",
          kind: "EXTERNAL",
          columns: [{ name: "id", dataType: "INT32", nullable: false }],
          primaryKey: ["id"],
        },
      }
    )
    assert.equal(createTable.state, "REJECTED")
    assert.match(createTable.issues[0].message, /CREATE EXTERNAL TABLE/)
    for (const path of [
      "",
      "../reports/weather.parquet",
      "reports/../weather.parquet",
      "/tmp/x.parquet",
      "C:/secret",
      "file:///tmp/x",
      "https://example.invalid/x",
      "a\\b",
      "//share/data",
    ]) {
      await assert.rejects(pg.query(create("bad", path)), /relative file path/)
    }
    await assert.rejects(pg.query(create("missing", "gone.parquet")), /missing or inaccessible/)
    await assert.rejects(
      pg.query("CREATE EXTERNAL TABLE bad (a INT) STORED AS PARQUET LOCATION 'foo'"),
      /columns come from/
    )
    await pg.query(create())
    assert.deepEqual((await pg.query(select)).rows, expected)
    const row = await pg.query("SELECT doc, note, station FROM weather WHERE id=$1", [1])
    assert.deepEqual(
      row.fields.map((f) => f.dataTypeID),
      [3802, 114, 25]
    )
    assert.deepEqual(row.rows, [{ doc: { k: "east" }, note: { n: 1 }, station: "east" }])
    await pg.query(create('public."Other"'))
    assert.deepEqual(
      (await pg.query('SELECT w.id FROM weather w JOIN "Other" o ON o.id=w.id WHERE o.id=2')).rows,
      [{ id: 2 }]
    )
    await pg.query('DROP TABLE "Other"')
    await pg.query("CREATE DATABASE other")
    const other = await n.pg("other")
    try {
      await other.query(create())
      await other.query("CREATE TABLE names (station TEXT PRIMARY KEY)")
      await other.query("INSERT INTO names VALUES ('west')")
      assert.deepEqual(
        (await other.query("SELECT temperature FROM weather JOIN names USING (station)")).rows,
        [{ temperature: 12 }]
      )
      await other.query("DROP TABLE weather")
    } finally {
      await other.end()
    }
    await pg.query("DROP DATABASE other")
    assert.deepEqual((await pg.query(select)).rows, expected)
    for (const sql of [
      create(),
      "CREATE TABLE weather (id INT PRIMARY KEY)",
      "CREATE VIEW weather AS SELECT id FROM weather",
    ]) {
      await assert.rejects(pg.query(sql), { code: "42P07" })
    }
    for (const sql of [
      "INSERT INTO weather(id) VALUES (9)",
      "UPDATE weather SET station='north'",
      "DELETE FROM weather",
      "ALTER TABLE weather ADD COLUMN x INT",
      "CREATE INDEX forbidden ON weather(id)",
    ]) {
      await assert.rejects(pg.query(sql), /external table weather is read-only/)
    }
    await assert.rejects(n.lp("weather temperature=12.0 1"), /read-only/)
    const uploaded = await fetch(n.admin + "/tables/import?db=lab&table=weather", {
      method: "POST",
      body: bytes,
    })
    assert(!uploaded.ok)
    assert.match(await uploaded.text(), /read-only/)
    assert.deepEqual(
      (await pg.query("SELECT is_insertable_into FROM information_schema.tables WHERE table_name='weather'"))
        .rows,
      [{ is_insertable_into: "NO" }]
    )
    assert.equal(
      (
        await pg.query(
          "SELECT attname FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid=a.attrelid WHERE relname='weather' AND attnum>0"
        )
      ).rows.length,
      6
    )
    await pg.query("CREATE VIEW averages AS " + select.replace(" ORDER BY station", ""))
    await assert.rejects(pg.query("DROP TABLE weather"), { code: "2BP01" })
    await pg.query(
      "CREATE INFLUX DATABASE climate AS SELECT ts AS time, station AS measurement, temperature FROM weather"
    )
    const data = await n.influx("SELECT temperature FROM east ORDER BY time ASC", "ms", "climate")
    assert.deepEqual(data.results[0].series[0].values, [
      [1735689600000, 21],
      [1735776000000, 23],
    ])
    const { tables } = await n.data(
      '{tables(databaseId:"db-lab"){items{id kind name externalLocation estimatedRows primaryKey indexes{name} columns{id name}}}}'
    )
    const [table] = tables.items
    assert.equal(table.name, "weather")
    assert.equal(table.kind, "EXTERNAL")
    assert.equal(table.externalLocation, location)
    assert.equal(table.estimatedRows, "3")
    assert.deepEqual(table.primaryKey, [])
    assert.deepEqual(table.indexes, [])
    const id = table.id
    assert.equal(await status(n, id), "AVAILABLE")
    const client = await connect("http://" + mcp.listen + "/mcp")
    try {
      const args = { database: "lab", kind: "EXTERNAL" }
      const list = await call(client, "list_objects", args)
      assert.equal(list.items[0].name, "weather")
      const details = await call(client, "describe_object", { ...args, name: "weather" })
      assert.equal(details.items[0].readOnly, true)
      const storage = await call(client, "get_storage_summary", { database: "lab", table: "weather" })
      assert.equal(storage.physical.compressedBytes, String(bytes.length))
      assert.equal(storage.logical.estimatedTableRows, "3")
      assert.deepEqual((await query(client, { database: "lab", statement: select })).rows, [
        ["east", 22],
        ["west", 12],
      ])
    } finally {
      await client.close()
    }
    const input = {
      requestId: randomUUID(),
      tableId: id,
      timeColumnId: table.columns.find((c) => c.name === "ts").id,
      from: "2025-01-01T00:00:00Z",
      to: "2025-01-03T00:00:00Z",
    }
    const { startExport } = await n.data("mutation($input:StartExport!){startExport(input:$input){id}}", {
      input,
    })
    const job = await until(async () => {
      const { exportJob: j } = await n.data(
        "query($id:ID!){exportJob(id:$id){state rowsWritten issue{message}}}",
        { id: startExport.id }
      )
      return j.state !== "RUNNING" && j
    })
    assert.equal(job.state, "SUCCEEDED", JSON.stringify(job))
    assert.equal(job.rowsWritten, "2")
    const copy = await exported(n, "weather")
    await writeFile(join(dirname(pathOf(n)), "again.parquet"), copy)
    await pg.query(create("again", "reports/again.parquet"))
    assert.deepEqual((await pg.query(select.replace("weather", "again"))).rows, expected)
    await pg.query("DROP TABLE again")
    const out = join(lab.dir, "out")
    const run = (...args) => cli(...args, "--server", n.admin, "--database", "lab")
    await run("export", "--all", "--out", out)
    const file = join(out, "weather.parquet")
    await assert.rejects(run("import", file, "--table", "native"), /no primary key/)
    await pg.query(
      "CREATE TABLE native (id INTEGER PRIMARY KEY, station TEXT, ts TIMESTAMPTZ, temperature DOUBLE PRECISION, note JSON, doc JSONB)"
    )
    await run("import", file, "--table", "native")
    assert.deepEqual((await pg.query(select.replace("weather", "native"))).rows, expected)
    await pg.query("DROP TABLE native")
    await restore(n, bytes, id)
    await pg.query("DROP VIEW averages")
    await assert.rejects(pg.query("DROP TABLE weather"), { code: "2BP01" })
    await pg.query("DROP INFLUX DATABASE climate")
    // Swap a directory for a link to the same bytes outside the configured root.
    const real = join(lab.dir, "outside")
    await rename(dirname(pathOf(n)), real)
    await symlink(real, dirname(pathOf(n)), process.platform === "win32" ? "junction" : "dir")
    await assert.rejects(pg.query(select), { code: "58P01", message: /missing or inaccessible/ })
    await assert.rejects(pg.query(create("escape")), /missing or inaccessible/)
    await pg.query("DROP TABLE IF EXISTS weather")
    assert.deepEqual(await readFile(join(real, "weather.parquet")), bytes)
    console.info(
      "PASS external tables, paths, read-only checks, views, Influx, MCP, GraphQL, export, backup and snapshot restore"
    )
  },
  { size: 1, settings: { ...settings, mcp } }
)

await testLab(
  async (lab, leader) => {
    const [a, b] = lab.nodes.filter((n) => n !== leader)
    await install(leader, bytes)
    await install(b, Buffer.alloc(bytes.length))
    const pg = await a.pg()
    const notices = []
    pg.on("notice", (msg) => notices.push(msg.message))
    await pg.query(create())
    assert(notices.some((s) => s.includes("every peer")))
    const { tables } = await leader.data('{tables(databaseId:"db-lab"){items{id}}}')
    const id = tables.items[0].id
    assert.equal(await status(leader, id), "AVAILABLE")
    assert.equal(await status(a, id), "MISSING")
    assert.equal(await status(b, id), "MISMATCH")
    for (const peer of [a, b]) {
      await assert.rejects(rows(peer, "SELECT count(*) FROM weather"), {
        code: peer === a ? "58P01" : "55000",
        message: new RegExp("node " + peer.id + ".*reports/weather.parquet"),
      })
      await install(peer, bytes)
      assert.deepEqual(await rows(peer, select), expected)
      await peer.persist()
    }
    await a.kill()
    delete a.config.external_dir
    await a.start()
    await lab.ready()
    assert.equal(await status(a, id), "NOT_CONFIGURED")
    await assert.rejects(rows(a, select), /external_dir is not configured/)
    await leader.lp("native value=42i 1")
    assert.deepEqual(await rows(a, "SELECT value FROM native"), [{ value: "42" }])
    await rows(a, "DROP TABLE weather")
    assert.deepEqual(await readFile(pathOf(leader)), bytes)
    console.info("PASS follower submission, missing, different and unconfigured replicas, repair and drop")
  },
  { settings }
)

await testLab(
  async (lab, leader) => {
    await install(leader, bytes)
    await rows(leader, create())
    for (const n of lab.nodes) {
      assert.deepEqual(await rows(n, select), expected)
      await n.persist()
    }
    await leader.kill()
    const next = await lab.ready()
    assert.notEqual(next.id, leader.id)
    assert.deepEqual(await rows(next, select), expected)
    await restart(lab)
    for (const n of lab.nodes) assert.deepEqual(await rows(n, select), expected)
    console.info("PASS shared directory through leader change and restart")
  },
  { settings: { external_dir: "../shared" } }
)

for (const active of [false, true]) {
  const profile = active
    ? { profile: "local-active-active", active_active: { catalog_owner: 1, ack_timeout_ms: 2000 } }
    : { profile: "local-pair", pair: { ack_timeout_ms: 2000 } }
  const lab = await Lab.create({ size: 2, settings: { ...settings, ...profile } })
  try {
    const [a, b] = lab.nodes
    const sync = () =>
      until(
        async () => {
          const states = await Promise.all(
            lab.nodes.map(async (n) =>
              active ? (await n.status()).activeActive : (await n.data("{redundancy{state}}")).redundancy
            )
          )
          return active
            ? states.every(
                (s) => s.state === "VERIFIED" && s.connected && s.queuedBytes === "0" && s.verifiedDigest
              ) && states[0].verifiedDigest === states[1].verifiedDigest
            : states.every((s) => s.state === "IN_SYNC")
        },
        60000,
        "verified peers",
        200
      )
    await a.start(true)
    if (!active) await until(async () => (await a.data("{redundancy{writable}}")).redundancy.writable)
    await b.start(active)
    await sync()
    await install(a, bytes)
    await assert.rejects(rows(b, create()), /owner|passive|writer|read.only/i)
    await rows(a, create())
    await sync()
    const { tables } = await a.data('{tables(databaseId:"db-lab"){items{id}}}')
    const id = tables.items[0].id
    assert.equal(await status(b, id), "MISSING")
    await assert.rejects(rows(b, select), { code: "58P01" })
    await install(b, bytes)
    assert.equal(await status(b, id), "AVAILABLE")
    assert.deepEqual(await rows(b, select), expected)
    await assert.rejects(rows(b, "DROP TABLE weather"), /owner|passive|writer|read.only/i)
    await rows(a, "DROP TABLE weather")
    await sync()
    await assert.rejects(rows(b, select), { code: "42P01" })
    assert.deepEqual(await readFile(pathOf(b)), bytes)
    console.info("PASS replicated external definition and drop", profile.profile)
  } finally {
    await lab.close()
  }
}

if (process.env.MDB_PACKAGE_TEST !== "1")
  await testLab(
    async (lab, leader) => {
      const slow = lab.nodes.find((n) => n !== leader)
      for (const n of lab.nodes) await install(n, bytes)
      await rows(leader, create())
      await slow.persist()
      await slow.kill()
      process.env.MDB_EXTERNAL_DELAY_MS = "30000"
      try {
        await slow.start()
      } finally {
        delete process.env.MDB_EXTERNAL_DELAY_MS
      }
      await lab.ready()
      const started = Date.now()
      // Eight OS calls can hang. A ninth must fail promptly without
      // consuming another thread, even after the eight callers time out.
      const scans = Array.from({ length: 9 }, () => rows(slow, select).catch((err) => err))
      const first = await Promise.race(scans)
      assert.equal(first.code, "53300", String(first))
      assert.match(first.message, /workers busy/)
      await leader.lp("ordinary value=8i 1")
      assert.deepEqual(await rows(slow, "SELECT value FROM ordinary"), [{ value: "8" }])
      assert.deepEqual(await rows(leader, select), expected)
      assert(Date.now() - started < 8000)
      const failed = await Promise.all(scans)
      assert.equal(
        failed.filter((err) => err.code === "57014" && /timed out after 10 seconds/.test(err.message)).length,
        8
      )
      await assert.rejects(rows(slow, select), { code: "53300" })
      assert(Date.now() - started < 18000)
      assert((await slow.status()).ready)
      console.info(
        "PASS bounded workers and unresponsive mount timeout with startup, replication and unrelated queries available"
      )
    },
    { settings }
  )
