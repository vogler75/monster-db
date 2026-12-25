// Temporary reference products. No external ports, project volumes or saved credentials.
import { execFile } from "node:child_process"
import { promisify } from "node:util"
import { randomUUID } from "node:crypto"
import { createServer } from "node:http"
import { once } from "node:events"
import { until } from "./lab.mjs"

const cli = promisify(execFile)
const docker = async (...args) =>
  (await cli("docker", args, { windowsHide: true, timeout: 85000, maxBuffer: 2 << 20 })).stdout.trim()
export async function temporary(image, port, args, exec = []) {
  const name = "mdb-reference-" + randomUUID(),
    base = ["run", "--rm", "-d", "--name", name]
  if (port) base.push("-p", "127.0.0.1::" + port)
  try {
    await docker(...base, ...args, image, ...exec)
    const published = port ? Number((await docker("port", name, port + "/tcp")).split(":").at(-1)) : null
    return {
      name,
      port: published,
      url: "http://127.0.0.1:" + published,
      async mappedPort(other) {
        const n = Number((await docker("port", name, other + "/tcp")).split(":").at(-1))
        if (!Number.isInteger(n) || n <= 0) throw Error("Missing test port")
        return n
      },
      async check(resource) {
        try {
          await until(
            async () => (await fetch(this.url + resource, { signal: AbortSignal.timeout(2000) })).ok,
            60000,
            image + " ready",
            350
          )
        } catch (e) {
          const log = await docker("logs", "--tail", "10", name).catch(() => "No logs")
          throw Error(image + " failed to start. " + log.slice(-800), { cause: e })
        }
      },
      async stop() {
        await docker("stop", "-t", "2", name)
      },
    }
  } catch {
    await docker("stop", "-t", "2", name).catch(() => {})
    throw Error("Could not start " + image + ". Check the local Docker engine and image.")
  }
}

// A fixed read-only gateway for the Grafana test. Exercise the same public APIs
// as an off-the-shelf reverse proxy. No application write retries.
export async function stableReadEndpoint(nodes) {
  let slot = 0
  const requests = []
  const server = createServer(async (req, res) => {
    const u = new URL(req.url, "http://localhost")
    if (!["/ping", "/query"].includes(u.pathname) || !["GET", "POST"].includes(req.method)) {
      res.writeHead(404).end()
      return
    }
    const data = []
    for await (const b of req) data.push(b)
    const options = {
      method: req.method,
      headers: { "Content-Type": req.headers["content-type"] ?? "application/x-www-form-urlencoded" },
    }
    if (req.method !== "GET") options.body = Buffer.concat(data)
    for (let i = 0; i < nodes.length; i++) {
      const n = nodes[(slot + i) % nodes.length]
      try {
        const r = await fetch(n.http + u.pathname + u.search, {
          ...options,
          signal: AbortSignal.timeout(4200),
        })
        const body = await r.text()
        requests.push({
          node: n.id,
          method: req.method,
          query: u.searchParams.get("q") || new URLSearchParams(options.body?.toString()).get("q"),
          status: r.status,
        })
        if (r.status === 503) continue
        const headers = {}
        for (const [k, v] of r.headers) if (k === "content-type" || k.startsWith("x-influx")) headers[k] = v
        res.writeHead(r.status, headers).end(body)
        slot = (slot + i) % nodes.length
        return
      } catch {
        requests.push({ node: n.id, status: 0 })
      }
    }
    res.writeHead(503).end("No available node")
  })
  server.listen(0, "127.0.0.1")
  await once(server, "listening")
  return {
    port: server.address().port,
    requests,
    stop: () =>
      new Promise((done) => {
        server.close(done)
        server.closeAllConnections()
      }),
  }
}
