// Browser checks use two real writers, including a split controlled from the dashboard.
import assert from "node:assert/strict"
import { mkdir } from "node:fs/promises"
import { join } from "node:path"
import { chromium } from "playwright-core"
import { root, Lab, until } from "./lab.mjs"

const path =
  process.env.MDB_CHROME ||
  (process.platform === "win32"
    ? "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe"
    : process.platform === "darwin"
      ? "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
      : "/usr/bin/chromium")
const shots = join(root, ".local", "screens")
await mkdir(shots, { recursive: true })
const lab = await Lab.create({
  size: 2,
  controls: false,
  settings: { profile: "local-active-active", active_active: { catalog_owner: 1 } },
})
const [a, b] = lab.nodes
const browser = await chromium.launch({ executablePath: path, headless: true })
const errors = []
let success = false
try {
  await Promise.all([a.start(true), b.start(true)])
  const agreed = () =>
    until(
      async () =>
        (await a.status()).activeActive.state === "VERIFIED" &&
        (await b.status()).activeActive.state === "VERIFIED",
      30000
    )
  await agreed()
  const sql = await a.pg()
  await sql.query("CREATE TABLE machines(id INT PRIMARY KEY, label TEXT NOT NULL)")
  await sql.query(
    "CREATE TIMESERIES TABLE required(time TIMESTAMPTZ NOT NULL,unit TEXT,power DOUBLE PRECISION NOT NULL) TIME time TAGS(unit) CONFLICTS REVIEW"
  )
  await sql.query(
    "CREATE TIMESERIES TABLE meter(time TIMESTAMPTZ NOT NULL,unit TEXT,power DOUBLE PRECISION) TIME time TAGS(unit) CONFLICTS REVIEW"
  )
  await sql.query(
    "CREATE TIMESERIES TABLE newest(time TIMESTAMPTZ NOT NULL,power DOUBLE PRECISION NOT NULL) TIME time"
  )
  await agreed()
  const page = await browser.newPage({ viewport: { width: 1440, height: 1040 } })
  page.setDefaultTimeout(18000)
  page.on("pageerror", (e) => errors.push(String(e)))
  page.on("console", (m) => {
    if (m.type() === "error") errors.push(m.text())
  })
  const button = (name, area = page) => area.getByRole("button", { name, exact: true })
  const dialog = page.getByRole("dialog")
  const confirm = async (name) => {
    await button(name).click()
    await button(name, dialog).click()
    await dialog.waitFor({ state: "hidden" })
  }
  const visible = (text) => page.getByText(text, { exact: true }).first().waitFor({ state: "visible" })
  await page.goto(a.admin + "/ui/")
  await visible("Active-active overview")
  await visible("Independent writers")
  await page.getByRole("link", { name: "Active-active", exact: true }).click()
  await visible("Matching data")
  await visible("Newest row or delete wins per primary key")
  await confirm("Pause delivery")
  await visible("Resume delivery")
  const second = await browser.newPage()
  second.setDefaultTimeout(18000)
  second.on("pageerror", (e) => errors.push(String(e)))
  await second.goto(b.admin + "/ui/")
  await second.getByRole("link", { name: "Settings", exact: true }).click()
  await second.getByText("Change settings on node 1, the catalog owner.", { exact: true }).waitFor()
  await second.getByLabel("Configuration scope").selectOption("1")
  await second.getByText("Node storage", { exact: true }).waitFor()
  assert(await second.getByLabel("Compaction workers", { exact: true }).isDisabled())
  await second.getByRole("link", { name: "Databases", exact: true }).click()
  await button("machines", second).click()
  await second
    .getByText("Both nodes accept SQL writes. The newest whole row or delete wins per primary key.", {
      exact: true,
    })
    .waitFor()
  assert.equal(await button("Create table", second).count(), 0)
  await button("required", second).click()
  await second.getByText(/Write on node 1.*Required fields/).waitFor()
  await button("meter", second).click()
  await second.getByText(/Both nodes accept timestamped observations/).waitFor()
  await button("newest", second).click()
  await second.getByText(/The newest value wins per field/).waitFor()
  await second.goto(b.admin + "/ui/#query")
  await second.getByLabel("Statement", { exact: true }).fill("INSERT INTO machines VALUES(17,'Pump')")
  await button("Run query", second).click()
  await button("Run change", second.getByRole("dialog")).click()
  await second.getByText("INSERT 0 1", { exact: true }).waitFor()
  assert.equal((await sql.query("SELECT * FROM machines")).rows.length, 0)
  await second.close()
  await Promise.all([
    a.lp("meter,unit=M7 power=16.0 1735689600"),
    b.lp("meter,unit=M7 power=18.0 1735689600"),
  ])
  await button("Refresh data").click()
  await page
    .getByText(/Delivery paused.*one durable copy/)
    .first()
    .waitFor()
  await confirm("Resume delivery")
  await agreed()
  assert.deepEqual((await sql.query("SELECT * FROM machines")).rows, [{ id: 17, label: "Pump" }])
  await button("Refresh data").click()
  await visible("16 · 18")
  await page.screenshot({ path: join(shots, "active-active.png"), fullPage: true, animations: "disabled" })
  await button("Review").click()
  await dialog.getByRole("combobox").selectOption("1")
  await button("Apply correction", dialog).click()
  await dialog.waitFor({ state: "hidden" })
  await visible("Correction history")
  assert.equal((await sql.query("SELECT power FROM meter")).rows[0].power, 18)
  await agreed()
  await page.setViewportSize({ width: 390, height: 844 })
  await page.goto(b.admin + "/ui/#replication")
  await visible("Correction history")
  const width = await page.locator("body").boundingBox()
  assert(width.width <= 390)
  await page.screenshot({
    path: join(shots, "active-active-mobile.png"),
    fullPage: true,
    animations: "disabled",
  })
  await page.setViewportSize({ width: 1440, height: 1040 })
  await a.kill()
  await until(async () => !(await b.status()).activeActive.connected, 15000)
  await button("Refresh data").click()
  await button("Declare writer lost").click()
  await dialog.getByRole("textbox").fill("1")
  await button("Declare lost", dialog).click()
  await dialog.waitFor({ state: "hidden" })
  await page
    .getByText(/Node 1 was declared lost/)
    .first()
    .waitFor()
  assert.equal(await button("Declare writer lost").count(), 0)
  assert.equal(await button("Pause delivery").count(), 0)
  assert.deepEqual(errors, [])
  success = true
  console.info(
    "PASS browser overview, pause and reconnect, candidate review, correction, and second writer on mobile"
  )
} finally {
  if (!success) console.error(errors)
  await browser.close()
  await lab.close(!success)
}
