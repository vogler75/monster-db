// Real cross-origin browser requests to disposable single-node databases.
import assert from "node:assert/strict"
import { createServer } from "node:http"
import { once } from "node:events"
import { chromium } from "playwright-core"
import { testLab } from "./lab.mjs"

const site = createServer((_, res) => res.end("<!doctype html><title>GraphQL client</title>"))
site.listen(0, "127.0.0.1")
await once(site, "listening")
const origin = "http://127.0.0.1:" + site.address().port
const desktop = "custom-app://client"
const query = "{viewer{id permissions} databases{items{name}}}"
const headers = { origin, "content-type": "application/json" }

function post(base, from, statement = query) {
  return fetch(base + "/graphql", {
    method: "POST",
    headers: { ...headers, origin: from },
    body: JSON.stringify({ query: statement }),
  })
}
function preflight(base, from) {
  return fetch(base + "/graphql", {
    method: "OPTIONS",
    headers: {
      origin: from,
      "access-control-request-method": "POST",
      "access-control-request-headers": "authorization,content-type,x-client-name",
    },
  })
}
const executablePath =
  process.env.MDB_CHROME ||
  (process.platform === "win32"
    ? "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe"
    : "/usr/bin/chromium")
const browser = await chromium.launch({ executablePath, headless: true })
try {
  const page = await browser.newPage()
  await page.goto(origin)
  for (const allowed of [undefined, [origin, desktop], ["*"]]) {
    const settings = allowed ? { graphql: { allowed_origins: allowed } } : {}
    await testLab(
      async (_, node) => {
        const base = node.admin
        const same = await (await post(base, base)).json()
        assert(same.data.viewer.permissions.includes("CONFIG_WRITE"))
        const wildcard = allowed?.includes("*")
        for (const from of [origin, desktop, origin + ".invalid", "https://other.invalid", "null"]) {
          const accepted = wildcard || allowed?.includes(from)
          const options = await preflight(base, from)
          const result = await post(base, from)
          if (!accepted) {
            assert.equal(options.status, 403)
            assert.equal(result.status, 403)
            assert(!result.headers.has("access-control-allow-origin"))
            continue
          }
          assert(options.ok)
          assert.match(options.headers.get("access-control-allow-methods"), /POST/)
          for (const name of ["content-type", "authorization", "x-client-name"]) {
            assert(options.headers.get("access-control-allow-headers").includes(name))
          }
          for (const res of [options, result]) {
            assert.equal(res.headers.get("access-control-allow-origin"), wildcard ? "*" : from)
            assert(!res.headers.has("access-control-allow-credentials"))
          }
          const { data } = await result.json()
          assert.deepEqual(data.viewer.permissions.sort(), ["CATALOG_READ", "DATA_READ", "MONITOR"])
          assert.deepEqual(data.databases.items, [{ name: "lab" }])
          assert.notEqual(data.viewer.id, same.data.viewer.id)
        }
        for (const path of ["/cluster/status", "/ui/", "/bulk?db=lab&table=x"]) {
          assert.equal((await fetch(base + path, { headers })).status, 403)
        }
        assert.equal((await fetch(node.http + "/ping", { headers })).status, 403)

        const outcome = await page.evaluate(
          async ({ base, query }) => {
            const gql = async (q) => {
              const res = await fetch(base + "/graphql", {
                method: "POST",
                headers: { "content-type": "application/json", "x-client-name": "browser" },
                body: JSON.stringify({ query: q }),
              })
              return res.json()
            }
            const read = await gql(query).catch(() => null)
            const ws = await new Promise((resolve) => {
              const socket = new WebSocket(base.replace("http:", "ws:") + "/graphql", "graphql-transport-ws")
              const timeout = setTimeout(() => {
                socket.close()
                resolve("timeout")
              }, 6000)
              socket.onerror = () => {
                clearTimeout(timeout)
                resolve("blocked")
              }
              socket.onopen = () => socket.send(JSON.stringify({ type: "connection_init" }))
              socket.onmessage = ({ data }) => {
                const msg = JSON.parse(data)
                if (msg.type === "connection_ack") {
                  socket.send(
                    JSON.stringify({
                      id: "1",
                      type: "subscribe",
                      payload: { query: "subscription { clusterChanged { quorum } }" },
                    })
                  )
                } else if (msg.type === "next") {
                  clearTimeout(timeout)
                  resolve(msg.payload.data?.clusterChanged?.quorum)
                  socket.close()
                }
              }
            })
            if (!read) return { ws }
            const write = await gql(
              'mutation { createDatabase(input:{requestId:"forbidden",name:"forbidden"}){state} }'
            )
            const job = await gql(
              'mutation {startQuery(input:{requestId:"select",databaseId:"db-lab",language:SQL,statement:"SELECT 42"}){id}}'
            )
            return { ws, read, write, job }
          },
          { base, query }
        )
        assert.equal(outcome.ws, allowed ? "AVAILABLE" : "blocked")
        if (!allowed) {
          assert(!outcome.read)
          return
        }
        assert.equal(outcome.write.errors[0].extensions.code, "FORBIDDEN")
        assert(outcome.read.data.viewer.permissions.includes("DATA_READ"))
        const id = outcome.job.data.startQuery.id
        const poll = '{queryJob(id:"' + id + '"){id}}'
        assert.equal((await (await post(base, origin, poll)).json()).data.queryJob.id, id)
        assert(!(await (await post(base, desktop, poll)).json()).data?.queryJob)
        assert.deepEqual((await (await post(base, base)).json()).data.databases.items, [{ name: "lab" }])
      },
      { size: 1, controls: false, settings }
    )
    console.info("PASS browser GraphQL, preflight, WebSocket and permissions", allowed ?? "same-origin only")
  }
} finally {
  await browser.close()
  site.close()
}
