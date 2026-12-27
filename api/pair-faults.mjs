// Short disconnects and strict two-copy writes of an active/passive pair.
// Requires a server built with --features test-controls.
import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { readFile } from "node:fs/promises"
import { join } from "node:path"
import { setTimeout as delay } from "node:timers/promises"
import { Lab, until } from "./lab.mjs"

const only = process.argv.slice(2)
assert(only.every((s) => ["--reconnect", "--strict"].includes(s)))
const enabled = (name) => !only.length || only.includes(name)
const FIELDS =
  "{redundancy{role state writable requireTwoCopies lastVerifiedIndex localAppliedIndex localDurableIndex}}"
const status = async (n) => (await n.data(FIELDS)).redundancy
const count = async (n, table) => {
  const c = await n.pg()
  try {
    return Number((await c.query("SELECT count(*) n FROM " + table)).rows[0].n)
  } finally {
    await c.end()
  }
}
async function paired(pair, run) {
  const settings = { profile: "local-pair", pair, checkpoint_seconds: 600 }
  const lab = await Lab.create({ size: 2, controls: true, settings })
  let success = false
  try {
    await run(...lab.nodes)
    success = true
  } finally {
    await lab.close(!success)
  }
}
const synchronized = (a, b, ms = 30000) =>
  until(
    async () => {
      const [x, y] = await Promise.all([status(a), status(b)])
      return (
        x.state === "IN_SYNC" &&
        y.state === "IN_SYNC" &&
        x.writable &&
        BigInt(y.localAppliedIndex) >= BigInt(x.localAppliedIndex) &&
        BigInt(y.localDurableIndex) >= BigInt(x.localAppliedIndex) &&
        x
      )
    },
    ms,
    "synchronized pair",
    50
  )
const log = (n) => readFile(join(n.dir, "server.log"), "utf8")
// Whether each return to IN_SYNC had to compare the data.
const compared = async (n) =>
  [...(await log(n)).matchAll(/pair is in sync.*compared=(true|false)/g)].map((m) => m[1] === "true")
const write = (n, body, key) =>
  fetch(n.http + "/write?db=lab&precision=s", {
    method: "POST",
    headers: key ? { "Idempotency-Key": key } : {},
    body,
    signal: AbortSignal.timeout(20000),
  })

async function reconnect(a, b) {
  await a.start(true)
  await until(async () => (await status(a)).writable, 15000, "active")
  await b.start()
  await synchronized(a, b)
  const total = 160000,
    size = 10000
  for (let i = 0; i < total; i += size)
    await a.lp(Array.from({ length: size }, (_, j) => "big,unit=A v=" + j + "i " + (i + j) * 10).join("\n"))
  // Move the pages to Parquet, so that a comparison has to decode them.
  await Promise.all([a, b].map((n) => n.control("compact")))
  await synchronized(a, b)
  for (const n of [a, b]) await n.control("slow-hash")

  for (const writes of [false, true]) {
    const runs = (await compared(a)).length
    await b.control("isolate")
    await until(async () => (await status(a)).state === "ALONE", 10000, "disconnect", 20)
    if (writes) await a.lp("big,unit=B v=1i 5")
    await b.control("connect")
    const begun = performance.now()
    await synchronized(a, b, 8000)
    const elapsed = Math.round(performance.now() - begun)
    assert.deepEqual((await compared(a)).slice(runs), [false], "a short disconnect compared the data")
    console.info("PASS reconnect without a comparison", { writes, elapsed })
  }
  assert.equal(await count(b, "big"), total + 1)

  // Cold nodes compare everything. The passive takes a second per batch.
  await Promise.all([a, b].map((n) => n.kill()))
  await b.start()
  await until(() => b.control("slow-hash"), 15000, "passive restart")
  await a.start()
  await until(async () => (await status(a)).state === "CATCHING_UP", 15000, "comparison", 20)
  const begun = performance.now()
  await synchronized(a, b, 60000)
  const elapsed = performance.now() - begun
  assert(elapsed > 5000, "comparison finished before the stall limit: " + elapsed)
  assert.equal((await compared(a)).at(-1), true)
  assert(!/pair verification failed/.test(await log(a)), "a comparison was cut off")
  console.info("PASS long comparison with steady progress", Math.round(elapsed))
}

async function pausedDashboard(n) {
  const { chromium } = await import("playwright-core")
  const browser = await chromium.launch({
    executablePath: process.env.CHROME_PATH || "C:/Program Files/Google/Chrome/Application/chrome.exe",
    headless: true,
  })
  try {
    const page = await browser.newPage()
    await page.goto(n.admin + "/ui/#redundancy")
    await page
      .locator("#notice")
      .getByText("Writes are paused until both nodes are in sync.", { exact: false })
      .waitFor({ timeout: 15000 })
    await page.locator(".stat").getByText("Writes paused", { exact: true }).waitFor({ timeout: 5000 })
    await page.getByRole("cell", { name: "Copies required" }).waitFor({ timeout: 5000 })
    console.info("PASS dashboard explains paused writes")
  } finally {
    await browser.close()
  }
}

async function strict(a, b) {
  await a.start(true)
  await until(async () => (await status(a)).role === "ACTIVE", 15000, "active")
  const rejected = async (body) => {
    const before = (await a.status()).applied_index
    const r = await write(a, body)
    assert.equal(r.status, 503)
    assert.match(await r.text(), /nothing was committed/)
    assert.equal((await a.status()).applied_index, before)
  }
  await until(async () => (await a.status()).applied_index > 0, 15000, "bootstrap")
  await rejected("strict v=0i 1")
  assert.equal((await status(a)).writable, false)
  await b.start()
  const joined = await synchronized(a, b)
  assert.equal(joined.requireTwoCopies, true)
  assert.equal((await a.data("{cluster{requiredDurableCopies}}")).cluster.requiredDurableCopies, 2)
  await a.lp("strict v=1i 1")

  // Lose the passive between the check and its acknowledgment.
  await b.control("pause-flush")
  const key = randomUUID()
  const pending = write(a, "strict v=2i 2", key)
  await until(async () => (await count(a, "strict")) === 2, 5000, "local commit", 10)
  const lost = await pending
  assert.equal(lost.status, 503)
  assert.match(await lost.text(), /locally committed.*second copy unconfirmed/)
  await b.control("isolate")
  await b.control("resume-flush")
  await until(async () => (await status(a)).state !== "IN_SYNC", 10000, "outage")
  await rejected("strict v=3i 3")
  if (process.env.MDB_PAIR_UI) await pausedDashboard(a)
  const sql = await a.pg()
  await assert.rejects(sql.query("INSERT INTO strict (time, v) VALUES (now(), 4)"), { code: "53300" })
  await sql.end()
  const statement = await a.data(
    "mutation Write($input:ExecuteStatement!){executeStatement(input:$input){state}}",
    {
      input: {
        requestId: randomUUID(),
        databaseId: "db-lab",
        statement: "CREATE TABLE refused (id INTEGER PRIMARY KEY)",
      },
    }
  )
  assert.equal(statement.executeStatement.state, "REJECTED")
  const retry = await write(a, "strict v=2i 2", key)
  assert.equal(retry.status, 503)
  assert.match(await retry.text(), /second copy unconfirmed/)
  assert.equal(await count(a, "strict"), 2)

  await b.control("connect")
  await synchronized(a, b)
  assert.equal((await write(a, "strict v=2i 2", key)).status, 204)
  await a.lp("strict v=5i 5")
  await synchronized(a, b)
  for (const n of [a, b]) assert.equal(await count(n, "strict"), 3)
  console.info("PASS strict loss and return of the passive")

  // The nodes must agree on the guarantee.
  await b.kill()
  await until(async () => !(await status(a)).writable, 10000, "passive stopped")
  b.config.pair = { ...b.config.pair, require_two_copies: false }
  await b.start()
  await delay(3000)
  assert.equal((await status(a)).writable, false)
  await rejected("strict v=6i 6")
  await b.kill()
  b.config.pair = { ...b.config.pair, require_two_copies: true }
  await b.start()
  await synchronized(a, b)
  await a.lp("strict v=6i 6")
  console.info("PASS different settings are refused")
}

await Promise.all([
  enabled("--reconnect") && paired({ ack_timeout_ms: 1000 }, reconnect),
  enabled("--strict") && paired({ ack_timeout_ms: 1000, require_two_copies: true }, strict),
])
