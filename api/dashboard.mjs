// Serves the web console from this checkout and forwards its requests to a running MonsterDB.
// node api/dashboard.mjs [server URL] [--port 8100] [--listen 127.0.0.1]
import http from "node:http"
import https from "node:https"
import { readFile } from "node:fs/promises"
import { isIP } from "node:net"
import { dirname, extname, join, resolve } from "node:path"
import { fileURLToPath } from "node:url"
import { parseArgs } from "node:util"

const root = resolve(dirname(fileURLToPath(import.meta.url)), "..")
const types = {
  ".html": "text/html; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".svg": "image/svg+xml",
  ".graphql": "text/plain; charset=utf-8",
}
// The same policy as in src/ui.rs.
const policy =
  "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
const loopback = (host) => /^(localhost|127(\.\d+){3}|\[?::1\]?)$/i.test(host)
const forwarded = ["accept", "accept-encoding", "authorization", "content-length", "content-type"]

function sameOrigin({ host, origin }) {
  try {
    return !origin || new URL(origin).host === host
  } catch {
    return false
  }
}
function hostname(host) {
  try {
    return new URL("http://" + host).hostname
  } catch {
    return ""
  }
}

export async function serve(server, { port = 8100, listen = "127.0.0.1" } = {}) {
  const target = new URL(server)
  if (!["http:", "https:"].includes(target.protocol) || target.pathname !== "/" || target.username)
    throw Error("Expected the management address of a node, for example http://127.0.0.1:8089")
  if (!isIP(listen)) throw Error("Expected an IP address to listen on")
  const local = loopback(listen)
  let reachable = true
  // A node without TLS trusts its peer address. Everyone using this host would share its rights.
  if (!local && target.protocol !== "https:")
    throw Error("Listening beyond this computer needs a node with HTTPS and accounts")

  async function asset(name, res) {
    const file =
      name === "operations.graphql"
        ? join(root, "api", "examples", "dashboard.graphql")
        : join(root, "ui", name || "index.html")
    const text = await readFile(file)
    res.writeHead(200, {
      "content-type": types[extname(file)],
      "cache-control": "no-cache",
      "content-security-policy": policy,
      "referrer-policy": "no-referrer",
    })
    res.end(text)
  }
  function forward(req, res) {
    const headers = Object.fromEntries(
      forwarded.filter((name) => req.headers[name]).map((name) => [name, req.headers[name]])
    )
    const client = target.protocol === "https:" ? https : http
    const upstream = client.request(new URL(req.url, target), { method: req.method, headers }, (reply) => {
      reachable = true
      res.writeHead(reply.statusCode, reply.headers)
      reply.on("error", () => res.destroy())
      reply.pipe(res)
    })
    // Without an answer the console reports that the server is offline.
    upstream.on("error", (error) => {
      if (res.destroyed) return
      if (reachable) console.error("Cannot reach " + target.origin + ": " + (error.code || error.message))
      reachable = false
      res.destroy()
    })
    res.on("close", () => upstream.destroy())
    req.pipe(upstream)
  }
  const app = http.createServer(async (req, res) => {
    const end = (status, headers) => res.writeHead(status, headers).end()
    // Reject other websites, also when their name resolves to this computer.
    if (!sameOrigin(req.headers) || (local && !loopback(hostname(req.headers.host)))) return end(403)
    const path = req.url.split("?")[0]
    if (path === "/graphql" && req.method === "POST") return forward(req, res)
    if (req.method !== "GET") return end(405)
    if (path === "/ui/startup.json" || /^\/tables\/[^/]+\/files\/[^/]+$/.test(path)) return forward(req, res)
    if (path === "/" || path === "/ui") return end(307, { location: "/ui/" })
    const name = path.match(/^\/ui\/((?:[a-z0-9-]+\.(?:html|css|js|svg)|operations\.graphql)?)$/)
    if (!name) return end(404)
    try {
      await asset(name[1], res)
    } catch {
      end(404)
    }
  })
  await new Promise((done, fail) => app.once("error", fail).listen(port, listen, done))
  const address = isIP(listen) === 6 ? "[" + listen + "]" : listen
  return { app, target, url: "http://" + address + ":" + app.address().port }
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  try {
    const { values, positionals } = parseArgs({
      allowPositionals: true,
      options: { port: { type: "string" }, listen: { type: "string" } },
    })
    const { url, target } = await serve(positionals[0] || "http://127.0.0.1:8089", {
      listen: values.listen,
      port: values.port && Number(values.port),
    })
    console.info("Dashboard " + url + "/ui/ for " + target.origin)
  } catch (error) {
    console.error(error.message)
    process.exitCode = 1
  }
}
