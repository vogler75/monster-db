// Read-only smoke test. Run on the server with its configured private IPv4 address.
import assert from "node:assert/strict"
import { networkInterfaces } from "node:os"
import { chromium } from "playwright-core"
import { buildClientSchema, getIntrospectionQuery } from "graphql"

const [address, port, db] = process.argv.slice(2)
assert(
  Object.values(networkInterfaces())
    .flat()
    .some((i) => i.address === address && !i.internal && i.family === "IPv4")
)
assert(/^\d+$/.test(port) && db, "Expected LAN address, admin port and database")
const lan = "http://" + address + ":" + port
const local = "http://127.0.0.1:" + port
async function viewer(base) {
  const res = await fetch(base + "/graphql", {
    method: "POST",
    headers: { "content-type": "application/json", origin: base },
    body: JSON.stringify({ query: "{viewer{id permissions} databases{items{name}} cluster{quorum}}" }),
  })
  assert.equal(res.status, 200)
  const { data, errors } = await res.json()
  assert(!errors, JSON.stringify(errors))
  assert.equal(data.cluster.quorum, "AVAILABLE")
  return data
}
const remote = await viewer(lan)
const admin = await viewer(local)
async function introspect(base, origin) {
  return fetch(base + "/graphql", {
    method: "POST",
    headers: { "content-type": "application/json", ...(origin ? { origin } : {}) },
    body: JSON.stringify({ operationName: "IntrospectionQuery", query: getIntrospectionQuery() }),
  })
}
for (const base of [local, lan]) {
  for (const origin of [undefined, "custom-app://desktop", "https://example.org", "null"]) {
    const res = await introspect(base, origin)
    assert.equal(res.status, 200)
    const { data, errors } = await res.json()
    assert(!errors, JSON.stringify(errors))
    assert(buildClientSchema(data).getQueryType().getFields().databases)
  }
  const headers = { origin: "https://example.org", "content-type": "application/json" }
  const res = await fetch(base + "/graphql", {
    method: "POST",
    headers,
    body: JSON.stringify({ query: "{viewer{permissions}}" }),
  })
  assert.equal(res.headers.get("access-control-allow-origin"), "*")
  assert.deepEqual((await res.json()).data.viewer.permissions.sort(), [
    "CATALOG_READ",
    "DATA_READ",
    "MONITOR",
  ])
  assert.equal((await fetch(base + "/ui/", { headers })).status, 403)
}
console.info("PASS standard and cross-origin GraphQL introspection over localhost and LAN")
assert(admin.viewer.permissions.includes("CONFIG_WRITE"))
assert.notEqual(remote.viewer.id, admin.viewer.id)
assert.deepEqual(remote.viewer.permissions.sort(), ["CATALOG_READ", "DATA_READ", "MONITOR"])
assert.deepEqual(remote.databases.items, [{ name: db }])
for (const path of ["/cluster/status", "/bulk?db=" + encodeURIComponent(db) + "&table=readings"]) {
  assert.equal((await fetch(lan + path)).status, 403)
}
assert.equal((await fetch(lan + "/ui/", { headers: { origin: local } })).status, 403)
console.info("PASS anonymous reader, localhost administrator and restricted management routes")

const executablePath =
  process.env.MDB_CHROME ||
  (process.platform === "win32"
    ? "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe"
    : "/usr/bin/chromium")
const browser = await chromium.launch({ executablePath, headless: true })
try {
  const page = await browser.newPage()
  page.setDefaultTimeout(15000)
  const errors = []
  page.on("pageerror", (e) => errors.push(e.message))
  await page.goto(lan + "/ui/#query")
  await page.getByLabel("Query language", { exact: true }).selectOption("SQL")
  await page.getByLabel("Statement", { exact: true }).fill("SELECT 42 AS lan_check")
  await page.getByRole("button", { name: "Run query", exact: true }).click()
  await page.locator(".results .data").getByText("42", { exact: true }).first().waitFor()
  assert.deepEqual(errors, [])
  console.info("PASS dashboard SQL query over LAN HTTP")
} finally {
  await browser.close()
}
