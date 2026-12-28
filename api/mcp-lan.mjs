// Opt-in test. Exercise the real LAN socket using this host alone and a disposable token.
import assert from "node:assert/strict"
import { readFile } from "node:fs/promises"
import { networkInterfaces } from "node:os"
import { join } from "node:path"
import { Lab, ports, root } from "./lab.mjs"
import { parseNode } from "./node-config.mjs"
import { call, change, connect, digest, query, secret, startChecked } from "./mcp-client.mjs"

const address = process.argv[2]
assert(
  Object.values(networkInterfaces())
    .flat()
    .some((i) => !i.internal && i.family === "IPv4" && i.address === address) &&
    /^(10\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.)/.test(address),
  "Supply this machine's private IPv4 address"
)
const { mcp } = parseNode(await readFile(join(root, "examples", "mcp-lan.yaml"), "utf8"))
const [port] = await ports(1)
const url = "http://" + address + ":" + port + "/mcp"
const token = secret()
const database = "lab"
mcp.listen = "0.0.0.0:" + port
mcp.allowed_hosts = [address, "127.0.0.1"]
mcp.allowed_cidrs = [address + "/32"]
mcp.auth.tokens[0].token_hash = digest(token)
mcp.auth.tokens[0].databases = [database]
const lab = await Lab.create({ size: 1, controls: false, settings: { mcp } })
const [node] = lab.nodes
const auth = { Authorization: "Bearer " + token }
const status = async (endpoint, headers) => {
  const response = await fetch(endpoint, { headers, signal: AbortSignal.timeout(5000) })
  await response.body?.cancel()
  return response.status
}
try {
  await startChecked(node)
  assert.equal(await status(url), 401)
  assert.equal(await status(url, { Authorization: "Bearer " + secret() }), 401)
  assert.equal(await status(url, { ...auth, "X-Forwarded-For": address }), 403)
  assert.equal(await status(url, { ...auth, Origin: "https://example.org" }), 403)
  assert.equal(await status(url.replace(address, "127.0.0.1"), auth), 403)
  const c = await connect(url, token)
  try {
    await change(c, database, "CREATE TABLE checks (id INT PRIMARY KEY, reading INT)")
    await change(c, database, "INSERT INTO checks VALUES (1, 42)")
    assert.deepEqual((await query(c, { database, statement: "SELECT reading FROM checks" })).rows, [[42]])
    await call(
      c,
      "prepare_change",
      { database, statement: "DROP TABLE checks", requestId: crypto.randomUUID() },
      true
    )
  } finally {
    await c.close()
  }
  await node.kill()
  // Keep the host, token and interface unchanged. Exclude our source address.
  mcp.allowed_cidrs = [address === "10.0.0.1" ? "10.0.0.2/32" : "10.0.0.1/32"]
  await startChecked(node, false)
  assert.equal(await status(url, auth), 403)
  assert.equal(await status(url), 403)
  const log = await readFile(join(node.dir, "server.log"), "utf8")
  assert.ok(log.includes("MCP LAN HTTP enabled") && !log.includes(token))
  console.log("PASS MCP LAN HTTP, tokens, private network enforcement, scoped SQL and startup warning")
} finally {
  await lab.close()
}
