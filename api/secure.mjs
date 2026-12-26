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
import { Lab, fixture, until } from "./lab.mjs"

const hash = (v) => createHash("sha256").update(v).digest("hex")
// Audit events are emitted at INFO. Set the tested server's filter
// explicitly even if the invoking shell normally suppresses these.
process.env.RUST_LOG = "monsterdb=info,openraft=warn"
const pair = process.argv.includes("--pair")
const lab = await Lab.create({ size: pair ? 2 : 3, controls: false })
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
    n.config.profile = pair ? "secure-pair" : "secure"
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
  if (pair) await securePair()
  else await secureCluster()
} finally {
  await lab.close(false)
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
  assert.equal(
    (await http(a, "/internal/status", { method: "POST", headers, port: "raft", peer: leader.id })).status,
    200
  )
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
