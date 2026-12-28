import { nodeYaml, parseNode } from "./node-config.mjs"
// Release artifact check. Run with MONSTERDB_BIN pointing to a build made
// with default features (also works on an extracted distribution).
import assert from "node:assert/strict"
import { execFile } from "node:child_process"
import { createHash } from "node:crypto"
import { readFile, writeFile } from "node:fs/promises"
import { join } from "node:path"
import { promisify } from "node:util"
import { Lab, Server, binary, fixture, root } from "./lab.mjs"
import { basePort } from "./ports.mjs"
import { connect, grant, listener, query } from "./mcp-client.mjs"

// The package check must exercise the files users receive, even when run from a source checkout.
const assets = process.argv[2] ?? root
const lab = await Lab.create({ size: 1, controls: false })
const cli = (...args) =>
  promisify(execFile)(binary, args, { cwd: lab.dir, windowsHide: true, timeout: 30000 })
const nodePath = join(lab.dir, "test node")
const configPath = join(nodePath, "node.yaml")
let passed = false
try {
  const { stdout: version } = await cli("--version")
  console.info("Testing", version.trim())
  const { token, token_hash } = JSON.parse((await cli("token")).stdout)
  assert.equal(token_hash, createHash("sha256").update(token).digest("hex"))
  const hashed = await new Promise((ok, fail) => {
    const child = execFile(binary, ["password"], { windowsHide: true, timeout: 30000 }, (e, out, err) =>
      e ? fail(e) : ok({ ...JSON.parse(out), err })
    )
    child.stdin.end("short\n")
  })
  assert.match(hashed.token_hash, /^\$argon2id\$v=19\$/)
  assert.match(hashed.err, /min_password_length/)
  const port = await basePort(4)
  const init = () => cli("init", "--dir", nodePath, "--database", "lab", "--base-port", port)
  const { stdout } = await init()
  assert(stdout.includes("http://127.0.0.1:" + (Number(port) + 3) + "/ui/"))
  const template = await readFile(configPath, "utf8")
  const config = parseNode(template)
  const defaults = join(nodePath, "defaults.yml")
  const defaultsYaml = (await cli("config", "defaults")).stdout
  for (const yaml of [template, defaultsYaml, nodeYaml({ ...config, test_controls: false })]) {
    assert.doesNotMatch(yaml, /test_controls:/)
  }
  await writeFile(defaults, defaultsYaml)
  await cli("validate", "--config", defaults)
  for (const name of ["mcp", "pair", "active-active-1", "active-active-2"]) {
    const example = join(assets, "examples", name + ".yaml")
    await cli("validate", "--config", example)
  }
  const schema = await readFile(join(assets, "schemas", "monsterdb-config.schema.json"), "utf8")
  const lanExample = parseNode(await readFile(join(assets, "examples", "mcp-lan.yaml"), "utf8"))
  lanExample.mcp.auth.tokens[0].token_hash = token_hash
  const mcpLanPath = join(nodePath, "mcp-lan.yaml")
  await writeFile(mcpLanPath, nodeYaml(lanExample))
  await cli("validate", "--config", mcpLanPath)
  assert.deepEqual(JSON.parse((await cli("config", "schema")).stdout), JSON.parse(schema))
  await assert.rejects(cli("config", "defaults", "--format", "json"))
  for (const name of ["old.json", "renamed.yaml"]) {
    const file = join(nodePath, name)
    await writeFile(file, JSON.stringify(config))
    await assert.rejects(cli("validate", "--config", file), /YAML block mapping|\.yaml or \.yml/)
  }
  assert.equal(config.profile, "standalone")
  assert.equal(config.voters.length, 1)
  await assert.rejects(init())
  assert.equal(await readFile(configPath, "utf8"), template)
  await cli("validate", "--config", configPath)
  const reject = async (patch, pattern) => {
    const bad = join(nodePath, "invalid.yaml")
    await writeFile(bad, nodeYaml({ ...config, ...patch }))
    await assert.rejects(cli("validate", "--config", bad), (e) => pattern.test(e.stderr))
  }
  await reject({ test_controls: true }, /test controls require a test build/)
  await reject({ http: "0.0.0.0:8086" }, /listener/)
  await reject({ typo: true }, /unknown field/)
  const mcp = parseNode(await readFile(join(assets, "examples", "mcp.yaml"), "utf8")).mcp
  await reject({ mcp: { ...mcp, listen: config.admin } }, /separate nonzero port/)
  await reject({ mcp: { ...mcp, listen: "0.0.0.0:18084" } }, /TLS|port/)
  await reject(
    { mcp: { ...mcp, auth: { ...mcp.auth, scopes: ["catalog.read", "data.read", "data.write"] } } },
    /auto_approve/
  )
  const reader = { database: "lab", allowed_cidrs: ["192.168.1.0/25", "10.1.2.3/32"] }
  const lanPath = join(nodePath, "lan.yaml")
  const lanYaml = nodeYaml({ ...config, anonymous_read_access: reader })
  await writeFile(lanPath, lanYaml.replace("anonymous_read_access:", "lan_reader:"))
  await assert.rejects(cli("validate", "--config", lanPath), /unknown field/)
  await writeFile(lanPath, lanYaml)
  await cli("validate", "--config", lanPath)
  await reject({ anonymous_read_access: { ...reader, address: "192.168.1.7" } }, /unknown field/)
  await reject({ anonymous_read_access: { database: "lab" } }, /allowed_cidrs/)
  await reject({ anonymous_read_access: { ...reader, allowed_cidrs: ["10.0.0.0/7"] } }, /allowed_cidrs/)
  console.info(
    "PASS CLI creation, safe defaults, access token, validation, rejected overwrites and disabled test controls"
  )
  const n = new Server(nodePath, config, lab)
  lab.initial = lab.nodes = [n]
  await n.start(true, { preserveConfig: true })
  await lab.ready()
  assert.equal((await fetch(n.admin + "/test/compact", { method: "POST" })).status, 404)
  assert.equal((await fetch(n.admin + "/health/leader")).status, 200)
  assert.equal((await fetch(n.admin + "/ui/")).status, 200)
  for (const asset of ["graphs.js", "graph-edit.js", "graph-query.js"])
    assert.equal((await fetch(n.admin + "/ui/" + asset)).status, 200)
  await n.lp(await fixture("readings.lp"))
  const c = await n.pg()
  await c.query("CREATE TABLE release_check (id INTEGER PRIMARY KEY, source JSON, doc JSONB)")
  const json = ' { "x" : 8, "x" : 9007199254740993 } '
  await c.query("INSERT INTO release_check VALUES (1,$1,$2)", [json, json])
  await c.query("CREATE TABLE equipment (id TEXT PRIMARY KEY)")
  await c.query("CREATE TABLE supplies (id TEXT PRIMARY KEY, src TEXT, dst TEXT)")
  await c.query("INSERT INTO equipment VALUES ('feeder'), ('meter')")
  await c.query("INSERT INTO supplies VALUES ('link','feeder','meter')")
  await c.query(`CREATE PROPERTY GRAPH grid
    VERTEX TABLES (equipment KEY (id) LABEL asset PROPERTIES (id))
    EDGE TABLES (supplies KEY (id) SOURCE KEY (src) REFERENCES equipment (id)
      DESTINATION KEY (dst) REFERENCES equipment (id) LABEL wire PROPERTIES (id))`)
  await lab.stop()
  await assert.rejects(cli("serve", "--config", configPath, "--bootstrap"), (e) =>
    /refusing to bootstrap initialized storage/.test(e.stderr)
  )
  await n.start(false, { preserveConfig: true })
  await lab.ready()
  const pg = await n.pg()
  const got = await pg.query("SELECT source::text AS original, doc->>'x' AS x FROM release_check")
  assert.deepEqual(got.rows, [{ original: json, x: "9007199254740993" }])
  assert.equal((await pg.query("SELECT count(*) n FROM readings")).rows[0].n, "4")
  assert.equal(
    (await n.influx("SELECT mean(temperature) FROM readings WHERE machine='M7'")).results[0].series[0]
      .values[0][1],
    22
  )
  const graphRead = `SELECT * FROM GRAPH_TABLE (grid
      MATCH (f IS asset)-[e IS wire]->(m IS asset) WHERE f.id = $1
      COLUMNS (m.id AS meter)) AS connected`
  assert.deepEqual((await pg.query(graphRead, ["feeder"])).rows, [{ meter: "meter" }])
  assert.equal((await n.data('{graphs(databaseId:"db-lab"){totalCount}}')).graphs.totalCount, 1)
  console.info("PASS packaged graph projection restart, bound SQL/PGQ, GraphQL and graph assets")
  const info = await n.data("{localNode{id version} capabilities{serverVersion}}")
  assert.equal(info.localNode.id, "1")
  assert.equal(info.localNode.version, info.capabilities.serverVersion)
  assert.equal(version.trim(), "monsterdb " + info.capabilities.serverVersion)
  assert.equal(await readFile(configPath, "utf8"), template)
  await lab.stop()
  const url = await listener(n, [grant("reader", token)])
  await n.start()
  await lab.ready()
  const mcpClient = await connect(url, token)
  try {
    const result = await query(mcpClient, { database: "lab", statement: "SELECT count(*) FROM readings" })
    assert.deepEqual(result.rows, [["4"]])
    assert.equal(mcpClient.getServerVersion().version, info.capabilities.serverVersion)
    const tools = (await mcpClient.listTools()).tools.map((t) => t.name)
    assert(tools.includes("find_graph_nodes") && tools.includes("resolve_graph_measurements"))
    assert(!tools.includes("execute_change") && !tools.includes("apply_graph_changes"))
    console.info("PASS packaged MCP client discovery, scoped token and SQL read")
  } finally {
    await mcpClient.close()
  }
  passed = true
  console.info(
    "PASS packaged server, bootstrap guard, restart, JSON, JSONB, SQL, Line Protocol, InfluxQL, GraphQL and embedded UI"
  )
} finally {
  await lab.close(!passed)
}
