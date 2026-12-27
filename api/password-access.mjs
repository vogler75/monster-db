// Opt-in. Use a private IPv4 address of this host and grant only that host access.
import assert from "node:assert/strict"
import { createHash } from "node:crypto"
import { request } from "node:http"
import { networkInterfaces } from "node:os"
import pg from "pg"
import { execFileSync } from "node:child_process"
import { chromium } from "playwright-core"
import { Lab, binary } from "./lab.mjs"

const address = process.argv[2]
assert(
  Object.values(networkInterfaces())
    .flat()
    .some((i) => !i.internal && i.family === "IPv4" && i.address === address),
  "Supply the test host's private IPv4 address"
)
const secret = (name) => (name + "-disposable-test-secret-").padEnd(40, "0")
const account = (id, role, databases) => ({
  id,
  role,
  databases,
  token_hash: createHash("sha256").update(secret(id)).digest("hex"),
})
const hashed = (id, role, password) => ({
  id,
  role,
  ...JSON.parse(
    execFileSync(binary, ["password"], { input: password + "\n", stdio: ["pipe", "pipe", "ignore"] })
  ),
})
const allowed_cidrs = [address + "/32"]
const grant = { allowed_cidrs, database: "lab" }
const settings = {
  profile: "standalone",
  advertise_address: "127.0.0.1",
  password_access: { allowed_cidrs },
  accounts: [
    account("root", "admin"),
    account("ingest", "writer", ["lab"]),
    account("viewer", "reader", ["lab"]),
  ],
}
const timeout = () => AbortSignal.timeout(10000)

async function run(extra, check) {
  const lab = await Lab.create({ size: 1, controls: false, settings: { ...settings, ...extra } })
  try {
    const [n] = lab.nodes
    for (const key of ["http", "postgres", "admin"])
      n.config[key] = n.config[key].replace("127.0.0.1", "0.0.0.0")
    await n.start(true)
    await lab.ready()
    const url = (base, path) => base.replace("127.0.0.1", address) + path
    const bearer = (id) => ({ authorization: "Bearer " + secret(id) })
    await check({
      n,
      async sql(user, password, text, host = address) {
        const port = Number(n.config.postgres.split(":").at(-1))
        const c = new pg.Client({
          host,
          port,
          user,
          password,
          database: "lab",
          connectionTimeoutMillis: 5000,
        })
        c.on("error", () => {})
        await c.connect()
        try {
          return (await c.query(text)).rows
        } finally {
          await c.end()
        }
      },
      http: (path, options = {}) => fetch(url(n.http, path), { signal: timeout(), ...options }),
      admin: (path, options = {}) => fetch(url(n.admin, path), { signal: timeout(), ...options }),
      bearer,
      // fetch cannot set Host.
      named: (path, headers) =>
        new Promise((ok, fail) =>
          request(url(n.admin, path), { headers: { host: "db.example:1", ...headers } }, (r) => {
            r.resume()
            ok(r.statusCode)
          })
            .on("error", fail)
            .end()
        ),
      viewer: async (options) =>
        (
          await (
            await fetch(url(n.admin, "/graphql"), {
              method: "POST",
              headers: { "content-type": "application/json", ...options },
              body: JSON.stringify({ query: "{viewer{id permissions} capabilities{passwordAccess}}" }),
              signal: timeout(),
            })
          ).json()
        ).data,
    })
  } finally {
    await lab.close()
  }
}
const line = { method: "POST", body: "meter watts=1.0 1735689600" }
const write = (user, x, db = "lab") =>
  x.http("/write?precision=s&db=" + db, { ...line, headers: user ? x.bearer(user) : {} })
const denied = (code) => (e) => e.code === code

const accounts = run({}, async (x) => {
  await x.sql("root", secret("root"), "CREATE TABLE prices (id BIGINT PRIMARY KEY, price DOUBLE PRECISION)")
  await x.sql("ingest", secret("ingest"), "INSERT INTO prices VALUES (1, 0.5)")
  assert.deepEqual(await x.sql("viewer", secret("viewer"), "SELECT price FROM prices"), [{ price: 0.5 }])
  await assert.rejects(x.sql("ingest", secret("ingest"), "DROP TABLE prices"), denied("42501"))
  await assert.rejects(x.sql("viewer", secret("viewer"), "DELETE FROM prices"), denied("42501"))
  for (const [user, password] of [
    ["root", secret("viewer")],
    ["nobody", secret("root")],
    ["lab", ""],
    ["lab", secret("root")],
  ])
    await assert.rejects(x.sql(user, password, "SELECT 1"), denied("28000"), user)
  // Loopback keeps its passwordless administrator. Accounts work there too.
  await x.sql("lab", undefined, "CREATE TABLE local_check (id BIGINT PRIMARY KEY)", "127.0.0.1")
  await assert.rejects(
    x.sql("viewer", secret("viewer"), "DROP TABLE local_check", "127.0.0.1"),
    denied("42501")
  )
  await assert.rejects(x.sql("viewer", secret("root"), "SELECT 1", "127.0.0.1"), denied("28000"))

  assert.equal((await write(null, x)).status, 401)
  assert.equal((await write("viewer", x)).status, 403)
  assert.equal((await write("ingest", x, "other")).status, 403)
  assert.equal((await write("ingest", x)).status, 204)
  const query = "/query?" + new URLSearchParams({ db: "lab", q: "SELECT watts FROM meter" })
  assert.equal((await x.http(query)).status, 401)
  assert.equal((await x.http(query, { headers: { authorization: "Bearer " + "x".repeat(40) } })).status, 401)
  const basic = "Basic " + Buffer.from("viewer:" + secret("viewer")).toString("base64")
  assert.equal((await x.http(query, { headers: { authorization: basic } })).status, 200)
  assert.equal((await x.http("/ping")).status, 204)

  // The login page loads by any host name. Data needs credentials.
  assert.equal(await x.named("/ui/", {}), 200)
  assert.equal(await x.named("/graphql", {}), 401)
  assert.equal(await x.named("/tables/a/files/b", {}), 403)
  assert.equal(await x.named("/tables/a/files/b", x.bearer("viewer")), 403)
  for (const [headers, status] of [
    [{}, 403],
    [x.bearer("viewer"), 403],
    [x.bearer("ingest"), 403],
    [x.bearer("root"), 200],
  ])
    assert.equal((await x.admin("/tables/list?db=lab", { headers })).status, status)
  const root = await x.viewer(x.bearer("root"))
  assert.equal(root.viewer.id, "root")
  assert(root.capabilities.passwordAccess && root.viewer.permissions.includes("CATALOG_WRITE"))
  assert(!(await x.viewer(x.bearer("viewer"))).viewer.permissions.includes("DATA_WRITE"))
  // These handlers trust every local-profile caller, so no account may reach them remotely.
  for (const user of ["root", "viewer"])
    for (const [path, method] of [
      ["/cluster/status", "GET"],
      ["/bulk?db=lab&table=prices", "GET"],
      ["/cluster/backup", "POST"],
      ["/cluster/membership", "POST"],
    ])
      assert.equal((await x.admin(path, { method, headers: x.bearer(user) })).status, 403, user + path)
})
// A console without a login must not look as if nothing had run.
async function queryLog(x) {
  const executablePath =
    process.env.MDB_CHROME ||
    (process.platform === "win32"
      ? "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe"
      : "/usr/bin/chromium")
  const browser = await chromium.launch({ executablePath, headless: true })
  try {
    const page = await browser.newPage()
    page.setDefaultTimeout(15000)
    await page.goto(x.n.admin.replace("127.0.0.1", address) + "/ui/#statements")
    await page.getByText("You see only your own statements. Administrators see all of them.").waitFor()
    await page.getByText("None of your own statements yet.").waitFor()
    if (process.env.SHOTS) await page.screenshot({ path: process.env.SHOTS + "/query-log-reader.png" })
    const shot = async (name) =>
      process.env.SHOTS && (await page.screenshot({ path: process.env.SHOTS + "/" + name + ".png" }))
    await page.setViewportSize({ width: 390, height: 844 })
    await shot("sign-in-phone")
    await page.setViewportSize({ width: 1280, height: 720 })
    await page.locator(".statement-scope").getByRole("button", { name: "Sign in" }).waitFor()
    await page.locator("#account").getByRole("button", { name: "Sign in" }).click()
    // The form starts in the first field, so the name can be typed at once.
    await page.getByText("Connect to your node").waitFor()
    await page.keyboard.type("root")
    await page.keyboard.press("Tab")
    await page.keyboard.type(secret("root"))
    assert.equal(await page.getByLabel("Account").inputValue(), "root")
    await shot("sign-in-form")
    await page.getByRole("button", { name: "Connect" }).click()
    await page.getByText("CREATE TABLE prices", { exact: false }).first().waitFor()
    assert.equal(await page.locator(".statement-scope").count(), 0)
    await shot("signed-in")
    await page.locator("#account").getByRole("button", { name: "Sign out" }).click()
    await page.locator("#account").getByRole("button", { name: "Sign in" }).waitFor()
  } finally {
    await browser.close()
  }
}
const mixed = run(
  { anonymous_read_access: grant, anonymous_write_access: structuredClone(grant) },
  async (x) => {
    await x.sql("root", secret("root"), "CREATE TABLE prices (id BIGINT PRIMARY KEY)")
    assert.deepEqual(await x.sql("lab", undefined, "SELECT id FROM prices"), [])
    await assert.rejects(x.sql("lab", undefined, "INSERT INTO prices VALUES (1)"), denied("42501"))
    await assert.rejects(x.sql("root", "x".repeat(40), "SELECT 1"), denied("28000"))
    assert.equal((await write(null, x)).status, 204)
    assert.equal((await write("viewer", x)).status, 403)
    const reader = await x.viewer({})
    assert.deepEqual(reader.viewer.permissions.sort(), ["CATALOG_READ", "DATA_READ", "MONITOR"])
    assert((await x.viewer(x.bearer("root"))).viewer.permissions.includes("CONFIG_WRITE"))
    assert.equal(await x.named("/graphql", {}), 403)
    await queryLog(x)
  }
)
const short = run(
  {
    min_password_length: 5,
    accounts: [
      hashed("boss", "admin", "manager"),
      hashed("tiny", "admin", "four"),
      hashed("locked", "admin", "secret"),
      { id: "digest", role: "admin", token_hash: createHash("sha256").update("manager").digest("hex") },
    ],
  },
  async (x) => {
    const basic = (user, password) => ({
      authorization: "Basic " + Buffer.from(user + ":" + password).toString("base64"),
    })
    await x.sql("boss", "manager", "CREATE TABLE prices (id BIGINT PRIMARY KEY)")
    assert.equal((await x.viewer(basic("boss", "manager"))).viewer.id, "boss")
    const begun = performance.now()
    for (let i = 0; i < 50; i++)
      assert.equal(
        (await x.http("/write?db=lab", { ...line, headers: basic("boss", "manager") })).status,
        204
      )
    console.info("50 authenticated writes took", Math.round(performance.now() - begun), "ms")
    // Too short, plain SHA-256 of a short password, and a password without its account.
    await assert.rejects(x.sql("tiny", "four", "SELECT 1"), denied("28000"))
    await assert.rejects(x.sql("digest", "manager", "SELECT 1"), denied("28000"))
    assert.equal((await x.http("/query", { headers: { authorization: "Bearer manager" } })).status, 401)
    for (let i = 0; i < 5; i++)
      await assert.rejects(x.sql("locked", "wrong" + i, "SELECT 1"), /invalid credentials/)
    await assert.rejects(x.sql("locked", "secret", "SELECT 1"), /too many failed logins/)
    await x.sql("boss", "manager", "SELECT 1")
    await new Promise((ok) => setTimeout(ok, 1200))
    await x.sql("locked", "secret", "SELECT 1")
  }
)
await Promise.all([accounts, mixed, short])
console.info(
  "PASS LAN password logins, roles, rejected credentials, short passwords, failed-login pauses, local-only routes and anonymous grants"
)
