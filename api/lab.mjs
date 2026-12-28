import { nodeYaml } from "./node-config.mjs"
// Real loopback processes with independent logs, storage and dynamic ports.
// Use disposable credentials and fresh storage. Never reuse an existing lab.
import { spawn } from "node:child_process"
import { randomUUID } from "node:crypto"
import { access, mkdir, mkdtemp, open, readFile, realpath, rm, writeFile } from "node:fs/promises"
import { createServer } from "node:net"
import { dirname, join, resolve } from "node:path"
import { setTimeout as delay } from "node:timers/promises"
import { fileURLToPath } from "node:url"
import pg from "pg"
import assert from "node:assert/strict"

export const root = fileURLToPath(new URL("../", import.meta.url))
const exe = process.platform === "win32" ? ".exe" : ""
export const binary = resolve(process.env.MONSTERDB_BIN ?? join(root, "target/debug/monsterdb" + exe))
export const fixture = (name) => readFile(join(root, "tests/cluster/fixtures", name), "utf8")

export async function until(fn, ms = 20000, reason = "condition", pause = 60) {
  const end = Date.now() + ms
  let last
  do {
    try {
      const answer = await fn()
      if (answer) return answer
      last = undefined
    } catch (e) {
      last = e
    }
    await delay(pause)
  } while (Date.now() < end)
  throw new Error("Timed out waiting for " + reason, { cause: last })
}

export async function ports(count) {
  const sockets = []
  try {
    for (let i = 0; i < count; i++) {
      const server = createServer()
      await new Promise((ok, fail) =>
        server.once("error", fail).listen({ host: "127.0.0.1", port: 0, exclusive: true }, ok)
      )
      sockets.push(server)
    }
    return sockets.map((s) => s.address().port)
  } finally {
    await Promise.all(sockets.map((s) => new Promise((ok) => s.close(ok))))
  }
}
async function response(r) {
  const text = await r.text()
  if (!r.ok) throw new Error(r.status + " " + text.slice(0, 2000))
  return text ? JSON.parse(text) : null
}
export class Server {
  constructor(dir, config, lab) {
    this.dir = dir
    this.config = config
    this.id = config.node_id
    this.admin = "http://" + config.admin
    this.http = "http://" + config.http
    this.lab = lab
  }
  async start(
    bootstrap = false,
    { preserveConfig = false, executable = binary, configFile = "node.yaml" } = {}
  ) {
    assert(!this.child)
    await mkdir(this.dir, { recursive: true })
    if (!preserveConfig) await writeFile(join(this.dir, "node.yaml"), nodeYaml(this.config))
    const log = await open(join(this.dir, "server.log"), "a")
    try {
      const args = ["serve", "--config", configFile]
      if (bootstrap) args.push("--bootstrap")
      this.child = spawn(executable, args, {
        cwd: this.dir,
        windowsHide: true,
        stdio: ["ignore", log.fd, log.fd],
      })
      this.done = new Promise((ok) => {
        this.child.once("exit", (code, signal) => ok({ code, signal }))
        this.child.once("error", (e) => ok({ error: e }))
      })
    } finally {
      await log.close()
    }
  }
  async kill() {
    const child = this.child
    if (!child) return
    if (child.exitCode == null && child.signalCode == null) child.kill("SIGKILL")
    const result = await this.done
    this.child = null
    return result
  }
  async status() {
    assert(this.child && this.child.exitCode == null, "process exited on " + this.id)
    return response(await fetch(this.admin + "/cluster/status", { signal: AbortSignal.timeout(1500) }))
  }
  async control(action, timeout = 30000) {
    assert(this.config.test_controls, "Test-only operation requested on an ordinary server")
    return response(
      await fetch(this.admin + "/test/" + action, { method: "POST", signal: AbortSignal.timeout(timeout) })
    )
  }
  async persist(compact = false) {
    if (this.config.test_controls) return this.control(compact ? "compact" : "checkpoint")
    const required = (await this.status()).applied_index
    assert(required > 0)
    return until(
      async () => (await this.status()).checkpoint_index >= required,
      20000,
      "automatic Parquet checkpoint"
    )
  }
  async graphql(query, variables = {}, operationName) {
    const r = await fetch(this.admin + "/graphql", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ query, variables, operationName }),
      signal: AbortSignal.timeout(30000),
    })
    return response(r)
  }
  async data(...args) {
    const answer = await this.graphql(...args)
    assert(!answer.errors?.length, JSON.stringify(answer.errors))
    return answer.data
  }
  async pg(database = "lab") {
    const client = new pg.Client({
      host: "127.0.0.1",
      user: this.config.database ?? "lab",
      database,
      port: Number(this.config.postgres.split(":").at(-1)),
      ssl: false,
      connectionTimeoutMillis: 5000,
      query_timeout: 30000,
    })
    client.on("error", (err) => {
      client.lastError = err
    })
    await client.connect()
    this.lab.clients.add(client)
    client.once("end", () => this.lab.clients.delete(client))
    return client
  }
  async lp(body, unit = "s", database = "lab", key) {
    const headers = { "Content-Type": "text/plain" }
    if (key) headers["Idempotency-Key"] = key
    const r = await fetch(this.http + "/write?" + new URLSearchParams({ db: database, precision: unit }), {
      method: "POST",
      headers,
      body,
      signal: AbortSignal.timeout(20000),
    })
    assert.equal(r.status, 204, await r.text())
  }
  async influx(q, epoch = "ms", db = "lab") {
    return response(
      await fetch(this.http + "/query?" + new URLSearchParams({ q, db, epoch }), {
        signal: AbortSignal.timeout(15000),
      })
    )
  }
}

export class Lab {
  clients = new Set()
  nodes = []
  static async create({
    size = 3,
    extras = 0,
    controls = process.env.MDB_PACKAGE_TEST !== "1",
    settings = {},
  } = {}) {
    await access(binary)
    const lab = new Lab()
    const tmp = join(root, ".local")
    await mkdir(tmp, { recursive: true })
    lab.dir = await mkdtemp(join(tmp, "integration-"))
    const endpoints = await ports((size + extras) * 4)
    const cluster_id = "integration-" + randomUUID()
    const peers = {}
    for (let i = 1; i <= size + extras; i++) {
      peers[i] = Object.fromEntries(
        ["http", "postgres", "raft", "admin"].map((name) => [name, "127.0.0.1:" + endpoints.shift()])
      )
    }
    const voters = Object.values(peers)
      .slice(0, size)
      .map((p) => p.raft)
    for (let id = 1; id <= size + extras; id++) {
      const config = {
        cluster_id,
        node_id: id,
        ...peers[id],
        voters,
        peers,
        profile: size === 1 ? "standalone" : "local-test",
        database: "lab",
        data_dir: "data",
        test_controls: controls,
        checkpoint_seconds: controls ? 600 : 1,
        ...settings,
      }
      lab.nodes.push(new Server(join(lab.dir, "node-" + id), config, lab))
    }
    lab.initial = lab.nodes.slice(0, size)
    return lab
  }
  async start() {
    for (const n of this.initial.slice(1)) await n.start()
    await this.initial[0].start(true)
    return this.ready()
  }
  async ready(nodes = this.live(), minTerm = 0) {
    return until(
      async () => {
        const states = await Promise.all(nodes.map((n) => n.status()))
        const leader = states[0].leader_id
        if (!leader || !states.every((s) => s.ready && s.term >= minTerm && s.leader_id === leader)) return
        return nodes.find((n) => n.id === leader)
      },
      40000,
      "converged cluster with elected leader",
      125
    )
  }
  live() {
    return this.nodes.filter((n) => !!n.child)
  }
  async stop() {
    await Promise.all([...this.clients].map((c) => c.end().catch(() => {})))
    await Promise.all(this.live().map((n) => n.kill()))
  }
  async close(keep = false) {
    await this.stop()
    if (keep || process.env.KEEP_MONSTERDB_LAB) {
      console.info("Preserved", this.dir)
      return
    }
    const path = await realpath(this.dir)
    assert.equal(dirname(path), await realpath(join(root, ".local")))
    assert.match(path, /[\\/]integration-[a-zA-Z0-9]+$/)
    await rm(path, { recursive: true, maxRetries: 4, retryDelay: 200 })
  }
}
export async function testLab(run, options) {
  const lab = await Lab.create(options)
  let success = false
  try {
    const leader = await lab.start()
    await run(lab, leader)
    success = true
  } finally {
    await lab.close(!success)
  }
}

export async function subscribeOnce(n, name, query, variables = {}) {
  const ws = new WebSocket(n.admin.replace("http://", "ws://") + "/graphql", "graphql-transport-ws")
  try {
    return await new Promise((ok, fail) => {
      const timer = setTimeout(() => fail(new Error("subscription timed out " + name)), 12000)
      ws.addEventListener("open", () => ws.send(JSON.stringify({ type: "connection_init", payload: {} })))
      ws.addEventListener("error", (event) => {
        clearTimeout(timer)
        fail(event.error)
      })
      ws.addEventListener("message", (e) => {
        const msg = JSON.parse(e.data)
        if (msg.type === "connection_ack") {
          ws.send(
            JSON.stringify({
              id: "test",
              type: "subscribe",
              payload: { query, variables, operationName: name },
            })
          )
        }
        if (msg.type === "next" || msg.type === "error") {
          clearTimeout(timer)
          if (msg.type === "error" || msg.payload.errors) fail(new Error(JSON.stringify(msg)))
          else ok(Object.values(msg.payload.data)[0])
        }
      })
    })
  } finally {
    ws.close()
  }
}
