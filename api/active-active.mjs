// Independent WALs, real PostgreSQL, Line Protocol, InfluxQL and PromQL.
// The large fixture uses only the explicitly provisioned D: lab.
import assert from "node:assert/strict"
import { execFile } from "node:child_process"
import { randomUUID } from "node:crypto"
import { createServer } from "node:net"
import { mkdir, readFile, realpath, stat, statfs, writeFile } from "node:fs/promises"
import { join } from "node:path"
import { promisify } from "node:util"
import pg from "pg"
import { binary, Lab, Server, subscribeOnce, until } from "./lab.mjs"
import { nodeYaml, parseNode } from "./node-config.mjs"
import { inventory } from "./pair-inventory.mjs"
import { activeLoad, offline, verifyReplays, streamingLoad } from "./active-load.mjs"

const mode = process.argv[2] ?? "--small"
assert(["--small", "--restore", "--scada", "--recheck", "--workload", "--stream"].includes(mode))
const large = mode !== "--small"
const db = large ? "scada" : "lab"
const ttl = large ? 900000 : 60000
const archiveDir = "D:\\MonsterDB\\active-active"
const trial = process.argv[3] === "--trial"
assert(!trial || large)
const root = trial ? join(archiveDir, "trial") : archiveDir
const portBase = trial ? 24670 : 24470
const policy = { catalog_owner: 1, ack_timeout_ms: 2000 }
const ready = async (n) =>
  until(async () => (await n.status()).ready, ttl, "writer " + n.id, large ? 500 : 80)
const status = async (n) => (await n.status()).activeActive
async function connected(a, b) {
  let last
  try {
    await until(
      async () => {
        last = await Promise.all([status(a), status(b)])
        return (
          last.every((x) => x.state === "VERIFIED" && x.enrolled && x.connected && x.queuedBytes === "0") &&
          last[0].verifiedDigest === last[1].verifiedDigest
        )
      },
      ttl,
      "same logical digest and both delivery queues drained",
      200
    )
  } catch (e) {
    console.error("last positions", last)
    throw e
  }
  assert.deepEqual(last[0].positions, last[1].positions)
  return last[0]
}
async function connect(n, database = db) {
  const c = new pg.Client({
    host: "127.0.0.1",
    port: Number(n.config.postgres.split(":").at(-1)),
    user: db,
    database,
    ssl: false,
    query_timeout: 60000,
  })
  c.on("error", (err) => {
    c.lastError = err
  })
  await c.connect()
  n.lab.clients.add(c)
  c.once("end", () => n.lab.clients.delete(c))
  return c
}

async function setup() {
  if (!large)
    return Lab.create({
      size: 2,
      controls: true,
      settings: {
        profile: "local-active-active",
        active_active: policy,
        checkpoint_interval: 32,
        retained_logs: 1,
      },
    })
  assert.equal(process.platform, "win32")
  assert.equal(await realpath(archiveDir), archiveDir)
  const lab = new Lab()
  lab.dir = root
  const manifest = JSON.parse(await readFile(join(archiveDir, "seed.json"), "utf8"))
  assert(manifest.backup.verified && manifest.inventory.length > 0)
  lab.inventory = manifest.inventory
  const archive = join(archiveDir, "scada.mdbpack")
  if (mode === "--restore") {
    assert.equal((await stat(archive)).size, manifest.bytes)
    const { bavail, bsize } = await statfs(archiveDir)
    assert(
      bavail * bsize > manifest.bytes * 2 + 10 * 1024 ** 3,
      "insufficient free disk space for two copies"
    )
    if (trial) {
      await mkdir(root)
      for (const id of [1, 2]) await mkdir(join(root, "node" + id))
    }
  }
  assert.equal(await realpath(root), root)
  const cluster_id = "scada-active-" + randomUUID()
  const voters = [12, 22].map((p) => "127.0.0.1:" + (portBase + p))
  for (const id of [1, 2]) {
    const dir = join(root, "node" + id)
    assert.equal(await realpath(dir), dir)
    const yaml = join(dir, "node.yaml")
    const port = (k) => "127.0.0.1:" + (portBase + 10 * id + k)
    const cfg = {
      cluster_id,
      profile: "local-active-active",
      node_id: id,
      active_active: policy,
      voters,
      database: db,
      data_dir: "data",
      http: port(0),
      postgres: port(1),
      raft: port(2),
      admin: port(3),
      checkpoint_seconds: 10,
    }
    if (mode === "--restore") {
      await assert.rejects(stat(join(dir, "data")), { code: "ENOENT" })
      await writeFile(yaml, nodeYaml(cfg), { flag: "wx" })
    }
    const config = parseNode(await readFile(yaml, "utf8"))
    assert(
      config.profile === cfg.profile &&
        config.node_id === id &&
        config.data_dir === "data" &&
        config.database === db
    )
    assert(config.cluster_id.startsWith("scada-active-"))
    assert.deepEqual(config.voters, voters)
    if (mode !== "--restore") assert.equal(await realpath(join(dir, "data")), join(dir, "data"))
    for (const k of ["http", "admin", "postgres", "raft"]) assert.equal(config[k], cfg[k])
    // A lab that someone has already started must never receive test writes.
    for (const k of ["http", "admin", "postgres", "raft"]) {
      const socket = createServer()
      await new Promise((ok, fail) =>
        socket
          .once("error", fail)
          .listen({ host: "127.0.0.1", port: Number(cfg[k].split(":")[1]), exclusive: true }, ok)
      )
      await new Promise((ok) => socket.close(ok))
    }
    lab.nodes.push(new Server(dir, config, lab))
  }
  lab.initial = lab.nodes
  assert.equal(lab.nodes[0].config.cluster_id, lab.nodes[1].config.cluster_id)
  if (mode === "--restore") {
    for (const n of lab.nodes) {
      console.log("Restoring SCADA writer", n.id)
      const { stdout } = await promisify(execFile)(
        binary,
        ["restore", "--config", join(n.dir, "node.yaml"), "--backup", archive],
        { windowsHide: true, timeout: 3600000 }
      )
      console.log(stdout.trim())
    }
  }
  return lab
}
async function put(n, body, key, expected = 204) {
  const response = await fetch(n.http + "/write?precision=s&db=" + db, {
    method: "POST",
    headers: { "Content-Type": "text/plain", ...(key ? { "Idempotency-Key": key } : {}) },
    body,
    signal: AbortSignal.timeout(60000),
  })
  assert.equal(response.status, expected, await response.text())
  if (expected !== 204) return
  const batch = response.headers.get("x-monsterdb-batch")
  assert.match(batch, /^[12]:[1-9][0-9]*:[0-9a-f]{64}$/)
  return { batch, copies: Number(response.headers.get("x-monsterdb-copies")) }
}
async function partition(a, b, yes, wait = true) {
  if (!large) {
    await Promise.all([a, b].map((n) => n.control(yes ? "isolate" : "connect")))
  } else {
    await a.data("mutation Toggle($paused:Boolean!){setActiveActivePaused(paused:$paused){paused}}", {
      paused: yes,
    })
  }
  if (yes)
    await until(async () => !(await status(a)).connected && !(await status(b)).connected, 30000, "partition")
  else if (wait) await connected(a, b)
}
async function create(a) {
  const c = await connect(a)
  try {
    await c.query("CREATE TABLE aa_assets(id INT PRIMARY KEY,label TEXT,details JSONB)")
    await c.query("CREATE TABLE aa_events(id INT PRIMARY KEY,asset INT)")
    await c.query(
      "CREATE TIMESERIES TABLE aa_required(time TIMESTAMPTZ NOT NULL,tag TEXT,level BIGINT NOT NULL) TIME time TAGS(tag) CONFLICTS REVIEW"
    )
    await c.query(
      "CREATE TIMESERIES TABLE aa_power(time TIMESTAMPTZ NOT NULL,tag TEXT NOT NULL,kind TEXT,occurrence TEXT,watts DOUBLE PRECISION,pressure DOUBLE PRECISION,doc JSONB,raw JSON,amps INT GENERATED ALWAYS AS (JSON_VALUE(doc,'$.amps' RETURNING INTEGER NULL ON EMPTY ERROR ON ERROR)) STORED) TIME time TAGS(tag,kind,occurrence) CONFLICTS REVIEW"
    )
    await c.query(
      "CREATE TIMESERIES TABLE aa_quality(time TIMESTAMPTZ NOT NULL,tag TEXT NOT NULL,quality BIGINT) TIME time TAGS(tag)"
    )
    await c.query("INSERT INTO aa_assets VALUES(1,'old','{}'),(2,'retired','{}'),(5,'standby','{}')")
  } finally {
    await c.end()
  }
  assert.equal((await put(a, "aa_power,tag=M7 watts=10.0 1735689600", "baseline")).copies, 2)
}
async function automaticTables(a, b) {
  for (const n of [a, b]) {
    const policy = (await n.data("{activeActive{sharedTables}}")).activeActive
    for (const table of ["aa_power", "aa_quality", "aa_assets", "aa_events"])
      assert(policy.sharedTables.includes(table))
    assert(!policy.sharedTables.includes("aa_required"))
    let after = null
    const metadata = []
    do {
      const { tables } = await n.data(
        "query Tables($id:ID!,$after:String){tables(databaseId:$id,first:100,after:$after){items{name kind sharedWrites ownerOnlyReason mergePolicy conflicts} pageInfo{endCursor hasNextPage}}}",
        { id: "db-" + db, after }
      )
      metadata.push(...tables.items)
      after = tables.pageInfo.hasNextPage ? tables.pageInfo.endCursor : null
    } while (after)
    for (const t of metadata) {
      assert.equal(t.sharedWrites, policy.sharedTables.includes(t.name))
      assert.equal(t.sharedWrites, !t.ownerOnlyReason)
      assert.equal(
        t.mergePolicy,
        t.kind === "RELATIONAL"
          ? "LAST_WRITE_WINS"
          : !t.sharedWrites
            ? "CATALOG_OWNER"
            : t.conflicts === "LATEST"
              ? "NEWEST_FIELD_WINS"
              : "FIELD_UNION"
      )
    }
    assert.match(metadata.find((t) => t.name === "aa_required").ownerOnlyReason, /Required fields/)
    for (const [name, rule] of [
      ["aa_power", "REVIEW"],
      ["aa_quality", "LATEST"],
      ["aa_assets", null],
    ])
      assert.equal(metadata.find((t) => t.name === name).conflicts, rule)
    if (large) {
      const original = metadata.filter((t) => !t.name.startsWith("aa_"))
      assert.equal(original.length, n.lab.inventory.length)
      console.info(
        "Discovered",
        original.filter((t) => t.sharedWrites).length,
        "of",
        original.length,
        "historical tables with shared writes on node",
        n.id
      )
    }
  }
  const c = await connect(b)
  await assert.rejects(c.query("CREATE TABLE aa_unauthorized(id INT PRIMARY KEY)"), { code: "25006" })
  await assert.rejects(c.query("INSERT INTO aa_required VALUES('2025-01-01T00:00:00Z','meter',1)"), {
    code: "25006",
  })
  await assert.rejects(c.query("CREATE VIEW aa_levels AS SELECT level FROM aa_required"), { code: "25006" })
  await c.end()
  const x = await connect(a)
  await x.query("CREATE VIEW aa_levels AS SELECT tag, level FROM aa_required")
  await x.query("CREATE OR REPLACE VIEW aa_levels AS SELECT tag, level, level * 2 AS twice FROM aa_required")
  await x.end()
  await put(a, "aa_required,tag=meter level=1i 1735689600", "required")
  await connected(a, b)
  const y = await connect(b)
  assert.equal((await y.query("SELECT level FROM aa_required")).rows[0].level, "1")
  assert.deepEqual((await y.query("SELECT * FROM aa_levels")).rows, [
    { tag: "meter", level: "1", twice: "2" },
  ])
  await y.end()
  console.info("PASS automatic catalog discovery, required-field ownership and replication")
}
async function databaseIsolation(a, b) {
  const c = await connect(a)
  await c.query("CREATE DATABASE east")
  await c.end()
  await connected(a, b)
  const x = await connect(a, "east")
  await x.query(
    "CREATE TIMESERIES TABLE aa_power(time TIMESTAMPTZ NOT NULL,tag TEXT NOT NULL,kind TEXT,occurrence TEXT,watts DOUBLE PRECISION) TIME time TAGS(tag,kind,occurrence) CONFLICTS REVIEW"
  )
  await connected(a, b)
  const y = await connect(b, "east")
  await partition(a, b, true)
  for (const [client, v] of [
    [x, 71],
    [y, 73],
  ])
    await client.query("INSERT INTO aa_power(time,tag,watts) VALUES ('2025-01-01T00:02:00Z','M7',$1)", [v])
  await partition(a, b, false)
  const conflicts = "query Conflicts($db:ID!){activeActiveConflicts(databaseId:$db){id candidates}}"
  const main = await b.data(conflicts, { db: "db-" + db })
  const east = await b.data(conflicts, { db: "db-east" })
  assert.equal(main.activeActiveConflicts.length, 1)
  assert.deepEqual(new Set(main.activeActiveConflicts[0].candidates), new Set([null, 22]))
  assert.deepEqual(
    east.activeActiveConflicts.map((x) => x.candidates),
    [[71, 73]]
  )
  assert.notEqual(main.activeActiveConflicts[0].id, east.activeActiveConflicts[0].id)
  const lookup = await y.query("SELECT candidates FROM monsterdb.measurement_conflicts")
  assert.deepEqual(
    lookup.rows.map((r) => JSON.parse(r.candidates)),
    [[71, 73]]
  )
  const input = {
    requestId: "choose-east",
    databaseId: "db-east",
    conflictId: east.activeActiveConflicts[0].id,
    candidateIndex: 1,
  }
  const choose = "mutation Resolve($input:ResolveObservation!){resolveActiveActive(input:$input){chosen}}"
  assert((await a.graphql(choose, { input: { ...input, databaseId: "db-" + db } })).errors)
  assert.equal((await a.data(choose, { input })).resolveActiveActive.chosen, 73)
  await connected(a, b)
  assert.equal((await y.query("SELECT watts FROM aa_power")).rows[0].watts, 73)
  assert.deepEqual(await a.data(conflicts, { db: "db-" + db }), main)
  assert.deepEqual((await b.data(conflicts, { db: "db-east" })).activeActiveConflicts, [])
  await Promise.all([x.end(), y.end()])
  console.info(
    "PASS automatic enrollment of a later database, same-name table isolation and scoped correction"
  )
}
async function newestWins(a, b) {
  const [x, y] = await Promise.all([connect(a), connect(b)])
  const before = (await status(a)).conflictCount
  // Required fields are writable on both nodes under the default rule.
  await x.query(
    "CREATE TIMESERIES TABLE aa_newest(time TIMESTAMPTZ NOT NULL,tag TEXT,level BIGINT NOT NULL,note TEXT) TIME time TAGS(tag)"
  )
  await assert.rejects(
    x.query("CREATE TIMESERIES TABLE aa_bad(time TIMESTAMPTZ NOT NULL,v INT) TIME time CONFLICTS OLDEST"),
    { code: "42601" }
  )
  await connected(a, b)
  await partition(a, b, true)
  await put(a, 'aa_newest,tag=M7 level=1i,note="west" 1735689600')
  await put(b, "aa_newest,tag=M7 level=2i 1735689600")
  await put(b, "aa_newest,tag=M8 level=5i 1735689600")
  await y.query("INSERT INTO aa_newest VALUES('2025-01-01T00:00:00Z','M9',7,'east')")
  await put(a, "aa_newest,tag=M8 level=6i 1735689600")
  // Both writers restart with an undelivered queue and its order.
  await a.persist(true)
  await a.kill()
  await a.start()
  await ready(a)
  await partition(a, b, false)
  const check = async (expected) => {
    for (const n of [a, b]) {
      const c = await connect(n)
      const { rows } = await c.query("SELECT tag,level::INT AS level,note FROM aa_newest ORDER BY tag")
      assert.deepEqual(
        rows.map((r) => [r.tag, r.level, r.note]),
        expected
      )
      await c.end()
      assert.equal((await status(n)).conflictCount, before)
    }
  }
  await check([
    ["M7", 2, "west"],
    ["M8", 6, null],
    ["M9", 7, "east"],
  ])
  // A corrected value replaces the previous one while connected.
  await put(a, "aa_newest,tag=M7 level=3i 1735689600")
  await put(b, "aa_newest,tag=M9 level=8i 1735689600")
  await connected(a, b)
  await check([
    ["M7", 3, "west"],
    ["M8", 6, null],
    ["M9", 8, "east"],
  ])
  assert(Number((await status(b)).olderFieldsSkipped) + Number((await status(a)).olderFieldsSkipped) >= 2)
  await Promise.all([x.end().catch(() => {}), y.end()])
  console.info("PASS newest measurement value, required fields on both writers, restart and corrections")
}
async function splitWork(a, b) {
  const [x, y] = await Promise.all([connect(a), connect(b)])
  await assert.rejects(y.query("INSERT INTO aa_assets VALUES(1,'duplicate','{}')"), { code: "23505" })
  await y.query("BEGIN")
  await y.query("UPDATE aa_assets SET label='older',details='{\"rev\":1}'::jsonb WHERE id=1 OR id=2")
  await y.query("INSERT INTO aa_assets VALUES(3,'valve','{\"rev\":3}')")
  await y.query("INSERT INTO aa_events VALUES(11,3)")
  await y.query("COMMIT")
  await y.query("BEGIN")
  await y.query("INSERT INTO aa_events VALUES(12,3)")
  await y.query("ROLLBACK")
  await x.query("BEGIN")
  await x.query("UPDATE aa_assets SET label='pump',details='{\"rev\":2}'::jsonb WHERE id=1")
  await x.query("DELETE FROM aa_assets WHERE id=2 OR id=5")
  await x.query("INSERT INTO aa_assets VALUES(4,'compressor','{}')")
  await x.query("INSERT INTO aa_events VALUES(9,1)")
  await x.query("COMMIT")
  await x.query("BEGIN")
  await x.query("INSERT INTO aa_events VALUES(10,1)")
  await x.query("ROLLBACK")
  await y.query("BEGIN")
  await y.query("INSERT INTO aa_assets VALUES(4,'compressor-east','{\"rev\":4}')")
  await y.query("UPDATE aa_assets SET label='reinstated' WHERE id=5")
  await y.query("COMMIT")
  assert.deepEqual(
    (await x.query("SELECT id FROM aa_assets ORDER BY id")).rows.map((r) => r.id),
    [1, 4]
  )
  assert.deepEqual(
    (await y.query("SELECT id FROM aa_assets ORDER BY id")).rows.map((r) => r.id),
    [1, 2, 3, 4, 5]
  )
  await x.query(
    "INSERT INTO aa_power(time,tag,watts,raw) VALUES ('2025-01-01T00:02:00Z','M7',NULL,' { \"k\": 2 } ')"
  )
  await y.query(
    "INSERT INTO aa_power(time,tag,pressure,doc) VALUES ('2025-01-01T00:00:00Z','M7',2.0,'{\"amps\":3}')"
  )
  const [first, second] = await Promise.all([
    put(
      a,
      [
        "aa_power,tag=M7 watts=20.0 1735689660",
        "aa_power,tag=M7 watts=30.0 1735689780",
        "aa_power,tag=M7,occurrence=1 watts=40.0 1735689840",
        "aa_quality,tag=M7 quality=1i 1735689660",
      ].join("\n"),
      "a-split"
    ),
    put(
      b,
      [
        "aa_power,tag=M7 watts=20.0 1735689660",
        "aa_power,tag=M7 watts=22.0 1735689720",
        "aa_power,tag=M7 watts=33.0,pressure=4.0 1735689780",
        "aa_power,tag=M7,occurrence=2 watts=50.0 1735689840",
        "aa_power,tag=M7 watts=5.0 1735603200",
      ].join("\n"),
      "b-split"
    ),
  ])
  assert.equal(first.copies, 1)
  assert.equal(second.copies, 1)
  assert(await visible(a, first.batch))
  assert.equal(await visible(b, first.batch), false)
  assert.equal((await x.query("SELECT count(*) n FROM aa_power")).rows[0].n, "5")
  assert.equal((await y.query("SELECT count(*) n FROM aa_power")).rows[0].n, "6")
  assert.deepEqual((await y.query("SELECT * FROM aa_events")).rows, [{ id: 11, asset: 3 }])
  assert.deepEqual((await x.query("SELECT * FROM aa_events")).rows, [{ id: 9, asset: 1 }])
  await Promise.all([x.end(), y.end()])
  return first.batch
}
async function visible(n, token) {
  const q = "query Seen($token:ID!){activeActiveBatch(token:$token,waitMs:100)}"
  return (await n.data(q, { token })).activeActiveBatch
}
async function correct(a, b) {
  const query =
    "query Conflicts($db:ID!){activeActiveConflicts(databaseId:$db){id time tags{name value} field candidates}}"
  const variables = { db: "db-" + db }
  const result = async (n) => (await n.data(query, variables)).activeActiveConflicts
  const conflicts = await result(a)
  assert.equal(conflicts.length, 2)
  assert.deepEqual(conflicts, await result(b))
  const c = await connect(b)
  const system = (
    await c.query(
      "SELECT conflict_id,table_name,field_name,candidates FROM monsterdb.measurement_conflicts ORDER BY time"
    )
  ).rows
  assert.deepEqual(
    system.map((row) => row.conflict_id),
    conflicts.map((row) => row.id)
  )
  assert.deepEqual(
    system.map((row) => JSON.parse(row.candidates)),
    conflicts.map((row) => row.candidates)
  )
  await c.end()
  assert.deepEqual(conflicts[0].tags, [{ name: "tag", value: "M7" }])
  const disputed = conflicts.find((c) => c.candidates.includes(33))
  assert.deepEqual(disputed.candidates, [30, 33])
  assert(conflicts.some((c) => c.candidates.includes(null) && c.candidates.includes(22)))
  const mutation =
    "mutation Decide($input:ResolveObservation!){resolveActiveActive(input:$input){requestId chosen alternatives revision}}"
  const input = {
    requestId: "choose-watts",
    databaseId: variables.db,
    conflictId: disputed.id,
    candidateIndex: 0,
  }
  assert((await b.graphql(mutation, { input })).errors)
  const receipt = await a.data(mutation, { input })
  assert.equal(receipt.resolveActiveActive.chosen, 30)
  assert.deepEqual(await a.data(mutation, { input }), receipt)
  assert((await a.graphql(mutation, { input: { ...input, requestId: "stale" } })).errors)
  await connected(a, b)
  await until(
    async () => {
      try {
        await put(b, "aa_power,tag=M7 watts=33.0 1735689780", "pre-correction-retry")
        return true
      } catch (e) {
        if (!String(e).includes("fenced")) throw e
      }
    },
    10000,
    "release reserved point"
  )
  await connected(a, b)
  for (const n of [a, b]) {
    const c = await connect(n)
    assert.equal(
      (await c.query("SELECT watts FROM aa_power WHERE tag='M7' AND time='2025-01-01T00:03:00Z'")).rows[0]
        .watts,
      30
    )
    assert.equal((await result(n)).length, 1)
    assert.deepEqual(
      (
        await n.data(
          "query History($db:ID!){activeActiveResolutions(databaseId:$db){chosen alternatives}}",
          variables
        )
      ).activeActiveResolutions,
      [{ chosen: 30, alternatives: [30, 33] }]
    )
    await c.end()
  }
  console.info("PASS access gates, visibility tokens, durable correction, stale decision and old retry")
}
async function checkSqlRows(c) {
  assert.deepEqual(
    (await c.query("SELECT id,label,details->>'rev' AS rev FROM aa_assets ORDER BY id")).rows,
    [
      { id: 1, label: "pump", rev: "2" },
      { id: 3, label: "valve", rev: "3" },
      { id: 4, label: "compressor-east", rev: "4" },
      { id: 5, label: "reinstated", rev: null },
    ]
  )
  assert.deepEqual((await c.query("SELECT * FROM aa_events WHERE id<20 ORDER BY id")).rows, [
    { id: 9, asset: 1 },
    { id: 11, asset: 3 },
  ])
}
// A change already present on a writer when COMMIT runs is a local
// snapshot conflict. The merge rule only reconciles accepted commits.
async function localSnapshot(a, b) {
  const [x, y] = await Promise.all([connect(a), connect(b)])
  try {
    await x.query("INSERT INTO aa_events VALUES(15,1)")
    await connected(a, b)
    await y.query("BEGIN")
    await y.query("UPDATE aa_events SET asset=3 WHERE id=15")
    await y.query("INSERT INTO aa_assets VALUES(16,'must roll back','{}')")
    await x.query("UPDATE aa_events SET asset=4 WHERE id=15")
    await connected(a, b)
    assert.equal((await y.query("SELECT asset FROM aa_events WHERE id=15")).rows[0].asset, 3)
    await assert.rejects(y.query("COMMIT"), { code: "40001" })
    assert.equal((await y.query("SELECT asset FROM aa_events WHERE id=15")).rows[0].asset, 4)
    assert.equal((await y.query("SELECT * FROM aa_assets WHERE id=16")).rows.length, 0)
    const change =
      "mutation Execute($input:ExecuteStatement!){executeStatement(input:$input){state commitIndex}}"
    const request = {
      input: {
        databaseId: "db-" + db,
        statement: "DELETE FROM aa_events WHERE id=15",
        requestId: "remove-snapshot-test",
      },
    }
    const result = await b.data(change, request)
    assert.equal(result.executeStatement.state, "APPLIED")
    assert.deepEqual(await b.data(change, request), result)
    await connected(a, b)
    for (const c of [x, y]) await checkSqlRows(c)
    console.info(
      "PASS overlapping transactions, snapshot rejection, atomic rollback and idempotent GraphQL DML"
    )
  } finally {
    await Promise.all([x.end(), y.end()])
  }
}
async function inspect(n) {
  const c = await connect(n)
  try {
    const values = await c.query(
      "SELECT watts,pressure,amps,occurrence,raw::text AS original FROM aa_power WHERE tag='M7' ORDER BY time,occurrence"
    )
    assert.deepEqual(
      values.rows.map((r) => r.watts),
      [5, 10, 20, null, null, 40, 50]
    )
    assert.equal(values.rows[1].pressure, 2)
    assert.equal(values.rows[1].amps, 3)
    assert.equal(values.rows[3].original, ' { "k": 2 } ')
    assert.equal(values.rows[4].pressure, 4)
    assert.deepEqual(
      values.rows.slice(-2).map((r) => r.occurrence),
      ["1", "2"]
    )
    await checkSqlRows(c)
    assert.equal(Number((await status(n)).olderSqlRowsSkipped), 2)
    const q = await n.influx("SELECT mean(watts),count(watts) FROM aa_power WHERE tag='M7'", "ms", db)
    assert.deepEqual(q.results[0].series[0].values[0].slice(1), [25, 5])
    const prom = await fetch(
      n.http +
        "/api/v1/query?" +
        new URLSearchParams({ query: 'aa_power_watts{tag="M7",occurrence="2"}', time: "1735689840" })
    )
    const result = await prom.json()
    assert.equal(result.data.result[0].value[1], "50", JSON.stringify(result))
  } finally {
    await c.end()
  }
}

async function run(lab) {
  const [a, b] = lab.nodes
  await Promise.all(lab.nodes.map((n) => n.start(!large, { preserveConfig: large })))
  await Promise.all(lab.nodes.map(ready))
  if (large) for (const n of lab.nodes) assert.equal((await n.status()).cluster_id, n.config.cluster_id)
  await connected(a, b)
  console.info("PASS independent local leaders and mutual enrollment")
  if (large) for (const n of lab.nodes) assert.deepEqual(await inventory(n, "aa_"), lab.inventory)
  const ctx = { a, b, connect, put, partition, connected, status, ready, large }
  if (mode === "--stream") {
    const streaming = await streamingLoad(ctx)
    for (const n of [a, b]) assert.deepEqual(await inventory(n, "aa_"), lab.inventory)
    return report(ctx, { streaming })
  }
  if (mode === "--recheck" || mode === "--workload") {
    const first = await connect(a)
    const second = await connect(b)
    for (const sql of [
      "SELECT tag,count(*) AS n FROM aa_power GROUP BY tag ORDER BY tag",
      "SELECT * FROM aa_events ORDER BY id",
      "SELECT * FROM monsterdb.measurement_conflicts ORDER BY time",
    ]) {
      assert.deepEqual((await first.query(sql)).rows, (await second.query(sql)).rows)
    }
    for (const c of [first, second]) {
      await checkSqlRows(c)
      await verifyReplays(c)
      await c.end()
    }
    console.info("PASS persistent active-active SCADA inventory, rows and conflicts")
    if (mode === "--recheck") return
    return runWorkload(ctx)
  }
  await create(a)
  await connected(a, b)
  await automaticTables(a, b)
  await put(b, "aa_power,tag=M7 watts=12.0", null, 400)
  await put(a, "aa_power,tag=M7 unknown=1i 1", null, 400)
  await put(a, "aa_power,tag=M7 watts=1.0 1\naa_power,tag=M7 watts=2.0 1", null, 400)
  await partition(a, b, true)
  const token = await splitWork(a, b)
  const changes = await subscribeOnce(
    b,
    "ActiveActiveChanged",
    "subscription ActiveActiveChanged { activeActiveChanged { nodeId connected queuedBatches } }"
  )
  assert.equal(changes.nodeId, "2")
  assert.equal(changes.connected, false)
  assert(Number(changes.queuedBatches) > 0)
  console.info(
    "PASS SQL and Line Protocol writes to disconnected endpoints",
    (await status(a)).queuedBytes,
    (await status(b)).queuedBytes
  )
  if (!large) {
    await a.persist(true)
    await b.persist()
    await Promise.all([a.kill(), b.kill()])
    await b.start()
    await ready(b)
    assert.equal((await put(b, "aa_quality,tag=M7 quality=2i 1735689720", "restart-b")).copies, 1)
    await a.start()
    await ready(a)
  }
  await partition(a, b, false)
  assert(await visible(b, token))
  for (const n of lab.nodes) {
    assert.equal((await status(n)).conflictCount, "2")
    await inspect(n)
  }
  console.info(
    "PASS duplicate suppression, field merge, gaps, occurrences, atomic ordinary SQL, InfluxQL and PromQL"
  )
  await correct(a, b)
  await localSnapshot(a, b)
  if (!large) {
    await databaseIsolation(a, b)
    await newestWins(a, b)
  }
  const before = BigInt((await status(a)).positions[0].sequence)
  const repeated = await Promise.all(
    Array.from({ length: 8 }, () => put(a, "aa_quality,tag=retry quality=9i 1735689799", "parallel-retry"))
  )
  assert.equal(new Set(repeated.map(({ batch }) => batch)).size, 1)
  await connected(a, b)
  assert.equal(BigInt((await status(b)).positions[0].sequence), before + 1n)
  assert.deepEqual(await put(b, "aa_quality,tag=retry quality=9i 1735689799", "parallel-retry"), {
    batch: repeated[0].batch,
    copies: 2,
  })
  const invalid = await fetch(b.http + "/write?precision=s&db=" + db, {
    method: "POST",
    headers: { "Idempotency-Key": "parallel-retry" },
    body: "aa_quality,tag=retry quality=10i 1735689799",
  })
  assert.equal(invalid.status, 409, await invalid.text())
  console.info("PASS WebSocket status, concurrent producer retries, cross-writer receipt and changed payload")
  return runWorkload(ctx)
}
async function runWorkload(ctx) {
  const { a, b } = ctx
  const stats = await activeLoad(ctx)
  const streaming = await streamingLoad(ctx)
  await offline(ctx)
  if (large) {
    for (const n of [a, b]) assert.deepEqual(await inventory(n, "aa_"), a.lab.inventory)
    await report(ctx, { stats, streaming })
  }
  console.info("Converged", (await status(a)).verifiedDigest)
}
async function report({ a, b }, values) {
  await writeFile(
    join(root, "trial-" + Date.now() + ".json"),
    JSON.stringify({ ...values, final: await Promise.all([status(a), status(b)]) }, null, 2) + "\n",
    { flag: "wx" }
  )
}
const lab = await setup()
if (mode !== "--restore") {
  let success = false
  try {
    await run(lab)
    success = true
  } catch (e) {
    for (const n of lab.nodes) {
      console.error("node", n.id, await status(n).catch(() => null))
      console.error((await readFile(join(n.dir, "server.log"), "utf8").catch(() => "")).slice(-1500))
    }
    throw e
  } finally {
    await lab.close(large || !success)
  }
}
