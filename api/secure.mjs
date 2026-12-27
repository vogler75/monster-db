// Public and peer TLS with independent certificate authorities. Private test
// keys and access tokens are generated per run and never copied into examples.
import assert from "node:assert/strict"
import { execFile } from "node:child_process"
import { createHash, randomBytes, X509Certificate } from "node:crypto"
import { writeFile, readFile } from "node:fs/promises"
import https from "node:https"
import { join } from "node:path"
import { promisify } from "node:util"
import pg from "pg"
import { binary, Lab, fixture, until } from "./lab.mjs"

const hash = (v) => createHash("sha256").update(v).digest("hex")
// Audit events are emitted at INFO. Set the tested server's filter
// explicitly even if the invoking shell normally suppresses these.
process.env.RUST_LOG = "monsterdb=info,openraft=warn"
const pair = process.argv.includes("--pair")
const active = process.argv.includes("--active-active")
const lab = await Lab.create({ size: pair || active ? 2 : 3, controls: false })
const file = (name) => join(lab.dir, name)
const openssl = (...args) =>
  promisify(execFile)("openssl", args, { cwd: lab.dir, windowsHide: true, timeout: 30000 })
const tokens = {}
const accounts = Object.entries({
  root: "admin",
  tenant: "admin",
  ingest: "writer",
  reader: "reader",
  second: "reader",
  observer: "monitor",
}).map(([id, role]) => {
  tokens[id] = randomBytes(32).toString("hex")
  return { id, token_hash: hash(tokens[id]), role, databases: id === "root" ? [] : ["lab"] }
})
async function pki() {
  await writeFile(
    file("issuer.cnf"),
    [
      "[req]",
      "distinguished_name=names",
      "[names]",
      "[ca]",
      "basicConstraints=critical,CA:TRUE",
      "keyUsage=critical,keyCertSign,cRLSign",
      "subjectKeyIdentifier=hash",
      "[leaf]",
      "basicConstraints=critical,CA:FALSE",
      "keyUsage=critical,digitalSignature,keyEncipherment",
      "extendedKeyUsage=clientAuth,serverAuth",
      "subjectAltName=IP:127.0.0.1,DNS:localhost",
      "subjectKeyIdentifier=hash",
      "authorityKeyIdentifier=keyid,issuer",
    ].join("\n")
  )
  const gen = (name, ...flags) =>
    openssl(
      "req",
      "-new",
      "-newkey",
      "ec",
      "-pkeyopt",
      "ec_paramgen_curve:prime256v1",
      "-noenc",
      "-config",
      "issuer.cnf",
      "-subj",
      "/CN=MDB-test-" + name,
      "-keyout",
      name + ".key",
      ...flags
    )
  for (const name of ["clients", "cluster"]) {
    await gen(name, "-x509", "-days", "2", "-extensions", "ca", "-out", name + ".crt")
  }
  async function leaf(base, ca, serial) {
    await gen(base, "-out", base + ".csr")
    await openssl(
      "x509",
      "-req",
      "-in",
      base + ".csr",
      "-CA",
      ca + ".crt",
      "-CAkey",
      ca + ".key",
      "-days",
      "1",
      "-set_serial",
      String(serial),
      "-extfile",
      "issuer.cnf",
      "-extensions",
      "leaf",
      "-out",
      base + ".crt"
    )
    return hash(new X509Certificate(await readFile(file(base + ".crt"))).raw)
  }
  await leaf("public", "clients", 1)
  const peer_fingerprints = {}
  for (const n of lab.nodes) peer_fingerprints[n.id] = await leaf("node" + n.id, "cluster", n.id)
  for (const n of lab.nodes) {
    n.config.profile = active ? "secure-active-active" : pair ? "secure-pair" : "secure"
    if (active)
      n.config.active_active = {
        catalog_owner: 2,
        ack_timeout_ms: 500,
        require_two_copies: true,
      }
    n.config.graphql = { allowed_origins: ["https://console.example.org"] }
    n.config.accounts = accounts
    n.config.tls = {
      certificate: file("public.crt"),
      private_key: file("public.key"),
      ca: file("clients.crt"),
      peer_ca: file("cluster.crt"),
      peer_certificate: file("node" + n.id + ".crt"),
      peer_key: file("node" + n.id + ".key"),
      peer_fingerprints,
    }
  }
}
let ca, peerCa
async function http(
  n,
  path,
  { user = "root", port = "admin", method = "GET", body = "", headers = {}, peer } = {}
) {
  const options = {
    ca: port === "raft" ? peerCa : ca,
    servername: "localhost",
    method,
    agent: false,
    timeout: 12000,
    headers: { ...(user ? { authorization: "Bearer " + tokens[user] } : {}), ...headers },
  }
  if (peer) {
    options.cert = await readFile(file("node" + peer + ".crt"))
    options.key = await readFile(file("node" + peer + ".key"))
  }
  return new Promise((ok, fail) => {
    const req = https.request("https://" + n.config[port] + path, options, (res) => {
      const buf = []
      res.on("data", (chunk) => buf.push(chunk))
      res.on("end", () => {
        const s = Buffer.concat(buf).toString()
        let data
        try {
          data = JSON.parse(s)
        } catch {
          data = s
        }
        ok({ status: res.statusCode, data })
      })
    })
    req.on("error", fail)
    req.on("timeout", () => req.destroy(new Error("timeout")))
    req.end(body)
  })
}
async function gql(n, user, query, variables = {}) {
  const res = await http(n, "/graphql", {
    user,
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ query, variables }),
  })
  assert.equal(res.status, 200, JSON.stringify(res))
  return res.data
}
async function connect(
  n,
  user,
  password = tokens[user],
  ssl = { ca, servername: "localhost" },
  database = "lab"
) {
  const client = new pg.Client({
    host: "127.0.0.1",
    port: Number(n.config.postgres.split(":")[1]),
    ssl,
    user,
    password,
    database,
    connectionTimeoutMillis: 4000,
  })
  client.on("error", () => {})
  await client.connect()
  lab.clients.add(client)
  return client
}
try {
  await pki()
  ca = await readFile(file("clients.crt"))
  peerCa = await readFile(file("cluster.crt"))
  for (const n of lab.nodes) {
    n.status = async () => {
      const r = await http(n, "/cluster/status")
      assert.equal(r.status, 200)
      return r.data
    }
  }
  if (active) await secureWriters()
  else if (pair) await securePair()
  else await secureCluster()
} finally {
  await lab.close(false)
}

async function secureWriters() {
  const [a, b] = lab.nodes
  await Promise.all(lab.nodes.map((n) => n.start(true)))
  const converged = () =>
    until(
      async () => {
        const list = await Promise.all(lab.nodes.map((n) => n.status()))
        return list.every((s) => s.activeActive.state === "VERIFIED")
      },
      30000,
      "mutually authenticated writers"
    )
  await converged()
  const observer = await gql(
    a,
    "observer",
    "{activeActive{state databaseId sharedTables} cluster{nodes{id ready}}}"
  )
  for (const name of ["reader", "observer"]) {
    assert((await gql(a, name, "{activeActiveIncidents{requestId}}")).errors)
  }
  assert.deepEqual(observer.data.activeActive, { state: "VERIFIED", databaseId: null, sharedTables: [] })
  assert.deepEqual(
    observer.data.cluster.nodes.map((x) => x.ready),
    [true, true]
  )
  const pause = "mutation Pause($paused:Boolean!){setActiveActivePaused(paused:$paused){paused}}"
  for (const user of ["observer", "reader", "tenant", "ingest"]) {
    assert((await gql(a, user, pause, { paused: true })).errors)
  }
  const declare = "mutation Lost($input:DeclareWriterLost!){declareWriterLost(input:$input){peerLost}}"
  const input = { lostNodeId: "2", confirmFenced: true, acceptPossibleDataLoss: true }
  for (const user of ["observer", "reader", "tenant", "ingest"]) {
    const refused = await gql(a, user, declare, { input })
    assert.equal(refused.errors[0].extensions.code, "FORBIDDEN")
  }
  assert.match((await gql(a, "root", declare, { input })).errors[0].message, /still answers/)
  const owner = await connect(b, "root")
  const config =
    "query Setup($target:ConfigTarget!){settings(target:$target){revision entries{key configuredValue}}}"
  const target = { scope: "NODE", nodeId: "1" }
  const original = (await gql(b, "root", config, { target })).data.settings
  const draft = {
    target,
    expectedRevision: original.revision,
    changes: [{ key: "COMPACTION_WORKERS", value: "2" }],
  }
  const validate = "query Check($draft:SettingsDraft!){validateSettings(input:$draft){valid}}"
  assert.equal((await gql(a, "root", validate, { draft })).data.validateSettings.valid, false)
  assert.equal((await gql(b, "root", validate, { draft })).data.validateSettings.valid, true)
  const save = "mutation Save($input:ApplySettings!){applySettings(input:$input){state}}"
  assert.equal(
    (await gql(b, "root", save, { input: { requestId: "writer-1-settings", draft } })).data.applySettings
      .state,
    "APPLIED"
  )
  const updated = (await gql(a, "root", config, { target })).data.settings
  assert.equal(updated.entries.find((e) => e.key === "COMPACTION_WORKERS").configuredValue, "2")
  assert((await gql(a, "root", config, { target: { scope: "NODE", nodeId: "3" } })).errors)
  await owner.query("CREATE TABLE equipment(id INT PRIMARY KEY, value INT NOT NULL)")
  const reader = await connect(a, "reader")
  const writer = await connect(a, "ingest")
  await assert.rejects(reader.query("INSERT INTO equipment VALUES(1,1)"), { code: "42501" })
  await writer.query("INSERT INTO equipment VALUES(1,1)")
  assert.equal((await owner.query("SELECT value FROM equipment")).rows[0].value, 1)
  await owner.query(
    "CREATE TIMESERIES TABLE power(time TIMESTAMPTZ NOT NULL,unit TEXT,watts DOUBLE PRECISION) TIME time TAGS(unit) CONFLICTS REVIEW"
  )
  const query = 'query A {activeActiveConflicts(databaseId:"db-lab"){id field candidates}}'
  assert((await gql(a, "observer", query)).errors)
  assert((await gql(a, "root", pause, { paused: true })).data.setActiveActivePaused.paused)
  await assert.rejects(writer.query("UPDATE equipment SET value=2 WHERE id=1"), /nothing was committed/)
  assert.equal((await reader.query("SELECT value FROM equipment")).rows[0].value, 1)
  assert.equal((await owner.query("SELECT value FROM equipment")).rows[0].value, 1)
  const requestId = "strict-graph-sql"
  const stmt = { requestId, databaseId: "db-lab", statement: "INSERT INTO equipment VALUES(2,7)" }
  const mutate = "mutation Write($input:ExecuteStatement!){executeStatement(input:$input){state}}"
  const check = "query Poll($requestId:ID!){operation(requestId:$requestId){state}}"
  const poll = async (n) => (await gql(n, "ingest", check, { requestId })).data.operation?.state
  assert.equal((await gql(a, "ingest", mutate, { input: stmt })).data.executeStatement.state, "REJECTED")
  assert.equal(await poll(a), undefined)
  assert.equal(await poll(b), undefined)
  const write = (node, user, key, value) =>
    http(node, "/write?db=lab&precision=s", {
      method: "POST",
      user,
      port: "http",
      headers: { "Content-Type": "text/plain", "Idempotency-Key": key },
      body: "power,unit=H1 watts=" + value + ".0 1735689600",
    })
  assert.equal((await write(a, "reader", "read", 10)).status, 403)
  await until(
    async () => !(await gql(b, "observer", "{activeActive{connected}}")).data.activeActive.connected
  )
  for (const r of await Promise.all([write(a, "ingest", "left", 10), write(b, "ingest", "right", 20)])) {
    assert.equal(r.status, 503, JSON.stringify(r))
    assert.match(r.data.error, /nothing was committed/)
  }
  assert.equal((await gql(a, "root", pause, { paused: false })).data.setActiveActivePaused.paused, false)
  await converged()
  assert.equal((await owner.query("SELECT count(*) AS n FROM power")).rows[0].n, "0")
  assert.equal((await write(a, "ingest", "left", 10)).status, 204)
  assert.equal((await write(b, "ingest", "right", 20)).status, 204)
  await writer.query("UPDATE equipment SET value=2 WHERE id=1")
  assert.equal((await gql(a, "ingest", mutate, { input: stmt })).data.executeStatement.state, "APPLIED")
  assert.equal(await poll(a), "APPLIED")
  assert.equal(await poll(b), "APPLIED")
  assert.deepEqual((await owner.query("SELECT value FROM equipment ORDER BY id")).rows, [
    { value: 2 },
    { value: 7 },
  ])
  await converged()
  const [row] = (await gql(b, "reader", query)).data.activeActiveConflicts
  assert.deepEqual(row.candidates, [10, 20])
  const mutation =
    'mutation Correct($id:ID!){ resolveActiveActive(input:{databaseId:"db-lab",requestId:"choose",conflictId:$id,candidateIndex:1}){chosen} }'
  assert((await gql(b, "ingest", mutation, { id: row.id })).errors)
  assert.equal((await gql(b, "root", mutation, { id: row.id })).data.resolveActiveActive.chosen, 20)
  await converged()
  assert.equal((await http(b, "/cluster/status", { user: null })).status, 401)
  const response = await http(b, "/internal/append", {
    port: "raft",
    peer: 1,
    method: "POST",
    headers: { "x-monster-target": "2", "x-monster-source": "1", "x-monster-cluster": a.config.cluster_id },
  })
  assert.equal(response.status, 409)
  console.info(
    "PASS secure-active-active, second catalog owner, mTLS, database grants, early strict rejection and later retry"
  )
}

async function securePair() {
  const [a, b] = lab.nodes
  await a.start(true)
  await b.start()
  const status = async (n) =>
    (await gql(n, "root", "{redundancy{pairId epoch state writable}}")).data.redundancy
  const s = await until(
    async () => {
      const p = await status(a)
      return p.state === "IN_SYNC" && p
    },
    30000,
    "secure pair"
  )
  const observed = await gql(b, "observer", "{cluster{nodes{id ready health}}}")
  assert.deepEqual(
    observed.data.cluster.nodes.map((n) => [n.id, n.ready, n.health]),
    [
      ["1", true, "HEALTHY"],
      ["2", true, "HEALTHY"],
    ]
  )
  assert.equal((await http(b, "/cluster/status", { user: null })).status, 401)
  const writer = await connect(a, "root")
  await writer.query("CREATE TABLE secure_test(id INT PRIMARY KEY)")
  await writer.query("INSERT INTO secure_test VALUES (42)")
  const reader = await connect(b, "root")
  assert.equal((await reader.query("SELECT id FROM secure_test")).rows[0].id, 42)
  await assert.rejects(reader.query("DELETE FROM secure_test"), { code: "25006" })
  const change = "mutation Test($input:SwitchActiveInput!){switchActive(input:$input){phase}}"
  const input = {
    requestId: "secure-switch",
    pairId: s.pairId,
    expectedEpoch: s.epoch,
    expectedActiveNodeId: "1",
    targetNodeId: "2",
  }
  for (const user of ["reader", "tenant", "ingest", "observer"]) {
    const reply = await gql(a, user, change, { input })
    assert(reply.errors?.length, JSON.stringify(reply))
  }
  assert((await gql(a, "root", change, { input })).data.switchActive)
  await until(async () => (await status(b)).writable, 30000, "secure role reversal")
  await assert.rejects(writer.query("DELETE FROM secure_test"), { code: "25006" })
  console.info("PASS secure pair, TLS, passive reads, administrator-only switch and old session fencing")
}
async function secureCluster() {
  const leader = await lab.start()
  const [a, b] = lab.live().filter((n) => n !== leader)
  assert.equal((await http(a, "/cluster/status", { user: null })).status, 401)
  const cors = {
    method: "POST",
    headers: { origin: "https://console.example.org", "content-type": "application/json" },
    body: JSON.stringify({ query: "{viewer{permissions}}" }),
  }
  assert.equal((await http(a, "/graphql", { ...cors, user: null })).status, 401)
  assert.deepEqual((await http(a, "/graphql", { ...cors, user: "observer" })).data.data.viewer.permissions, [
    "MONITOR",
  ])
  assert.equal((await http(a, "/cluster/status", { headers: cors.headers })).status, 403)
  console.info("PASS secure GraphQL origins still require authentication and preserve account roles")
  assert.equal((await http(a, "/cluster/status", { user: "observer" })).status, 200)
  assert.equal(
    (await http(a, "/cluster/status", { headers: { origin: "https://another.invalid" } })).status,
    403
  )
  const headers = {
    "x-monster-target": String(a.id),
    "x-monster-cluster": a.config.cluster_id,
    "x-monster-source": String(leader.id),
  }
  await assert.rejects(http(a, "/internal/status", { method: "POST", headers, port: "raft" }))
  assert.equal(
    (await http(a, "/internal/status", { method: "POST", headers, port: "raft", peer: b.id })).status,
    403
  )
  // A certified peer must also name its version. Repeat it from the public status.
  const status = () => http(a, "/internal/status", { method: "POST", headers, port: "raft", peer: leader.id })
  assert.equal((await status()).status, 409)
  headers["x-monster-version"] = (
    await gql(a, "root", "{capabilities{serverVersion}}")
  ).data.capabilities.serverVersion
  assert.equal((await status()).status, 200)
  // Only an unrestricted administrator can move the leader, through any voter.
  const move =
    "mutation Move($input:TransferLeadership!){transferLeadership(input:$input){leaderId previousLeaderId}}"
  const handover = (n, user, from, to) =>
    gql(n, user, move, {
      input: {
        clusterId: a.config.cluster_id,
        expectedLeaderId: String(from.id),
        targetNodeId: String(to.id),
      },
    })
  for (const user of ["observer", "reader", "tenant", "ingest"])
    assert.equal((await handover(a, user, leader, a)).errors[0].extensions.code, "FORBIDDEN")
  assert.equal((await handover(a, "root", leader, a)).data?.transferLeadership.leaderId, String(a.id))
  assert.equal((await handover(b, "root", a, leader)).data?.transferLeadership.leaderId, String(leader.id))
  // The release omits the route. An instrumented build rejects the same
  // request because secure nodes cannot enable fault injection.
  const expectedControlStatus = process.env.MDB_PACKAGE_TEST === "1" ? 404 : 403
  assert.equal((await http(a, "/test/isolate", { method: "POST" })).status, expectedControlStatus)
  const observer = await gql(a, "observer", "{viewer{permissions} cluster{leaderId quorum}}")
  assert.equal(observer.data.cluster.leaderId, String(leader.id))
  assert.deepEqual(observer.data.viewer.permissions, ["MONITOR"])
  assert.equal((await gql(a, "observer", "{databases{items{name}}}")).errors[0].extensions.code, "FORBIDDEN")
  const write = { method: "POST", port: "http", body: await fixture("readings.lp") }
  assert.equal((await http(a, "/write?db=lab&precision=s", { ...write, user: "reader" })).status, 403)
  assert.equal((await http(a, "/write?db=lab&precision=s", { ...write, user: "ingest" })).status, 204)
  const bulk = "/bulk?db=lab&table=readings"
  for (const method of ["GET", "POST"]) {
    for (const user of [null, "reader", "ingest", "observer", "tenant"]) {
      assert.equal((await http(leader, bulk, { method, user })).status, user ? 403 : 401)
    }
  }
  assert.equal((await http(leader, bulk)).status, 200)
  console.info("PASS bulk inventory and uploads require cluster administrator access")
  for (const [path, method] of [
    ["/tables/list?db=lab", "GET"],
    ["/tables/export?db=lab&table=readings", "GET"],
    ["/tables/create?db=lab&table=x", "POST"],
    ["/tables/import?db=lab&table=readings", "POST"],
  ])
    for (const user of [null, "reader", "ingest", "observer"]) {
      const headers = { "content-type": "application/json" }
      const body = path.includes("create") ? '{"format":1,"table":{}}' : ""
      const status = (await http(leader, path, { method, user, headers, body })).status
      assert(status === (user ? 403 : 401) || (path.includes("create") && status === 422), path + user)
    }
  const transfer = (args, token) =>
    promisify(execFile)(
      binary,
      [...args, "--database", "lab", "--ca", file("clients.crt"), "--server"].concat(
        leader.admin.replace("http:", "https:").replace("127.0.0.1", "localhost")
      ),
      { cwd: lab.dir, windowsHide: true, timeout: 60000, env: { ...process.env, MONSTERDB_TOKEN: token } }
    )
  await transfer(["export", "--table", "readings", "--out", "exported"], tokens.root)
  const exported = join(lab.dir, "exported", "readings.parquet")
  const imported = await transfer(["import", exported, "--existing", "skip"], tokens.root)
  assert.match(imported.stdout, /0 rows written, [1-9][0-9]* existing rows skipped/)
  await assert.rejects(transfer(["import", exported, "--existing", "replace"], tokens.ingest), /42501/)
  console.info("PASS table export and import over TLS require an administrator token")
  const q = "/query?db=lab&q=" + encodeURIComponent("SHOW MEASUREMENTS")
  const credentials = Buffer.from("reader:" + tokens.reader).toString("base64")
  const fields = await http(b, q, {
    port: "http",
    user: null,
    headers: { authorization: "Basic " + credentials },
  })
  assert.equal(fields.data.results[0].series[0].values[0][0], "readings")
  assert.equal(
    (await http(b, "/query?db=other&q=SHOW+MEASUREMENTS", { port: "http", user: "reader" })).status,
    403
  )
  assert.equal((await http(b, "/cluster/backup", { method: "POST", user: "reader" })).status, 403)
  console.info("PASS HTTPS, authenticated peers, certificate identity, monitoring and data permissions")
  await assert.rejects(connect(a, "root", tokens.root, false))
  await assert.rejects(connect(a, "reader", tokens.second))
  await assert.rejects(connect(a, "observer"))
  await assert.rejects(connect(a, "reader", tokens.reader, { ca, servername: "localhost" }, "other"))
  const admin = await connect(leader, "root")
  await admin.query("CREATE TABLE documents (id TEXT PRIMARY KEY, payload JSONB)")
  const scoped = await connect(b, "tenant")
  await scoped.query("CREATE TABLE tenant_table (id INT PRIMARY KEY)")
  await assert.rejects(scoped.query("CREATE DATABASE outside"), { code: "42501" })
  await assert.rejects(scoped.query("CREATE DATABASE IF NOT EXISTS outside"), { code: "42501" })
  await assert.rejects(scoped.query("DROP DATABASE IF EXISTS outside"), { code: "42501" })
  assert.equal((await http(b, "/cluster/backup", { method: "POST", user: "tenant" })).status, 403)
  const controls = await gql(a, "tenant", "query{viewer{permissions}}")
  assert(controls.data.viewer.permissions.includes("CATALOG_WRITE"))
  assert(!controls.data.viewer.permissions.includes("CONFIG_WRITE"))
  const secret = "secret-" + randomBytes(12).toString("hex")
  for (const query of [
    "{settings(target:{scope:CLUSTER}){revision}}",
    'mutation{createDatabase(input:{requestId:"s",name:"outside"}){state}}',
    'mutation{applySettings(input:{requestId:"' +
      secret +
      '",draft:{target:{scope:CLUSTER},expectedRevision:"0",changes:[{key:MAX_QUERY_ROWS,value:"1234"}]}}){state}}',
  ]) {
    const r = await gql(a, "tenant", query)
    assert.equal(r.errors?.[0]?.extensions?.code, "FORBIDDEN", JSON.stringify(r))
  }
  console.info("PASS database-specific administration and global operation restrictions")
  const writer = await connect(a, "ingest")
  await writer.query("INSERT INTO documents VALUES ($1,$2)", ["M7", '{"n":9007199254740993}'])
  await assert.rejects(writer.query("DROP TABLE documents"), { code: "42501" })
  const reader = await connect(b, "reader")
  await assert.rejects(reader.query("DELETE FROM documents"), { code: "42501" })
  const result = await reader.query("SELECT payload->>'n' AS n FROM documents WHERE id=$1", ["M7"])
  assert.equal(result.rows[0].n, "9007199254740993")
  const query = await gql(
    a,
    "reader",
    'mutation {startQuery(input:{requestId:"j",databaseId:"db-lab",language:SQL,statement:"SELECT payload FROM documents"}){id}}'
  )
  const id = query.data.startQuery.id
  const get = "query($id:ID!){queryJob(id:$id){state}}"
  await until(async () => (await gql(b, "reader", get, { id })).data?.queryJob?.state === "SUCCEEDED")
  for (const op of [
    get,
    "query($id:ID!){queryPage(id:$id){rows}}",
    "mutation($id:ID!){cancelQuery(id:$id){state}}",
  ]) {
    const denied = await gql(b, "second", op, { id })
    assert.equal(denied.errors[0].extensions.code, "FORBIDDEN")
  }
  const noDdl = await gql(
    a,
    "reader",
    'mutation{createDatabase(input:{requestId:"no", name:"other"}){state}}'
  )
  assert.equal(noDdl.errors[0].extensions.code, "FORBIDDEN")
  const edit = (user, requestId, statement) =>
    gql(
      a,
      user,
      "mutation($input:ExecuteStatement!){executeStatement(input:$input){state commandTag issues{code}}}",
      { input: { requestId, databaseId: "db-lab", statement } }
    )
  const touch = "UPDATE documents SET payload = payload WHERE id = 'M7'"
  assert.equal((await edit("ingest", "e1", touch)).data.executeStatement.commandTag, "UPDATE 1")
  for (const [user, id, statement] of [
    ["reader", "e2", touch],
    ["second", "e3", touch],
    ["ingest", "e4", "DROP TABLE documents"],
    ["ingest", "e5", "CREATE TABLE denied (id INT PRIMARY KEY)"],
    ["tenant", "e6", "CREATE DATABASE outside"],
  ]) {
    const denied = await edit(user, id, statement)
    assert.equal(denied.errors?.[0].extensions.code, "FORBIDDEN", user + " " + statement)
  }
  console.info("PASS editor statements follow account roles and database grants")
  await leader.kill()
  const next = await lab.ready()
  assert.equal((await reader.query("SELECT COUNT(*) AS n FROM documents")).rows[0].n, "1")
  console.info(
    "PASS TLS PostgreSQL, separate writer/reader permissions, cross-node job ownership and election of",
    next.id
  )

  // During maintenance another member may be routed to the old address.
  // Even a CA-signed certificate for this same IP must match the target ID
  // before the sender transmits any Raft request or snapshot.
  let handshakes = 0,
    requests = 0
  const other = lab.live().find((n) => n !== next)
  const misplaced = https.createServer(
    {
      cert: await readFile(file("node" + other.id + ".crt")),
      key: await readFile(file("node" + other.id + ".key")),
      requestCert: true,
      ca: peerCa,
      rejectUnauthorized: true,
    },
    (_, res) => {
      requests++
      res.writeHead(503).end()
    }
  )
  misplaced.on("tlsClientError", () => handshakes++)
  await new Promise((ok, fail) => {
    misplaced.once("error", fail)
    misplaced.listen(Number(leader.config.raft.split(":")[1]), "127.0.0.1", ok)
  })
  try {
    await until(() => handshakes >= 2 || requests > 0, 20000, "rejected destination certificate")
    assert.equal(requests, 0)
    assert(handshakes >= 2)
  } finally {
    misplaced.closeAllConnections()
    await new Promise((ok) => misplaced.close(ok))
  }
  await leader.start()
  await lab.ready()
  console.info("PASS destination identity before sending Raft traffic and successful reconnection")
  const logs = (await Promise.all(lab.nodes.map((n) => readFile(join(n.dir, "server.log"), "utf8")))).join(
    "\n"
  )
  assert.match(logs, /actor=tenant.*applySettings.*FORBIDDEN/)
  assert.match(logs, /actor=tenant.*CREATE TABLE.*APPLIED/)
  for (const v of [...Object.values(tokens), secret, "9007199254740993"]) {
    assert(!logs.includes(v), "sensitive data in server logs")
  }
  console.info("PASS change audit includes actor, operation and outcome without credentials or values")
}
