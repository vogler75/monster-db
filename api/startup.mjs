// The dashboard shows the progress while a slowed-down server loads its files.
// Requires a binary built with --features test-controls.
import assert from "node:assert/strict"
import { mkdir } from "node:fs/promises"
import { join } from "node:path"
import { chromium } from "playwright-core"
import { root, testLab, until } from "./lab.mjs"

const executablePath =
  process.env.MDB_CHROME ||
  (process.platform === "win32"
    ? "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe"
    : process.platform === "darwin"
      ? "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
      : "/usr/bin/chromium")
const shots = join(root, ".local", "screens")
await mkdir(shots, { recursive: true })
const browser = await chromium.launch({ executablePath, headless: true })
const days = 12
try {
  await testLab(
    async (_, node) => {
      const slowStart = async () => {
        await node.kill()
        process.env.MDB_SLOW_START_MS = "600"
        try {
          await node.start()
        } finally {
          delete process.env.MDB_SLOW_START_MS
        }
      }
      const progress = async () => {
        const r = await fetch(node.admin + "/ui/startup.json")
        return r.ok && (await r.json())
      }
      const loading = (n) =>
        until(async () => {
          const p = await progress()
          return p.phase === "LOADING_FILES" && p.files >= n && p
        })
      // Every UTC day gets a file of its own.
      const rows = Array.from({ length: days }, (_, i) => "points,device=a value=" + i + " " + i * 86400)
      await node.lp(rows.join("\n"))
      await node.control("compact")

      await slowStart()
      const first = await loading(1)
      assert.equal(first.totalFiles, days)
      assert(first.percent < 100 && first.totalBytes > first.bytes)
      for (const path of ["/health/ready", "/cluster/status"])
        assert.equal((await fetch(node.admin + path)).status, 503)
      const refused = await fetch(node.admin + "/graphql", { method: "POST", body: "{}" })
      assert.equal(refused.status, 503)
      assert.equal((await refused.json()).code, "57P03")
      const page = await browser.newPage({ viewport: { width: 1440, height: 940 }, locale: "en-US" })
      page.setDefaultTimeout(20000)
      await page.goto(node.admin + "/")
      await page.getByRole("heading", { name: "The database is starting" }).waitFor()
      await page.getByText("Verifying and loading data files", { exact: true }).waitFor()
      await page.getByText(new RegExp("^\\d+ of " + days + " files")).waitFor()
      await page.screenshot({ path: join(shots, "startup.png") })
      const bar = page.getByRole("progressbar", { name: "Startup progress" })
      const before = Number(await bar.getAttribute("value"))
      await until(async () => Number(await bar.getAttribute("value")) > before)
      await page.setViewportSize({ width: 390, height: 844 })
      const overflow = await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth)
      assert.equal(overflow, 0, "page overflow on a phone")
      await page.screenshot({ path: join(shots, "startup-phone.png") })
      await page.setViewportSize({ width: 1440, height: 940 })
      await page.getByRole("link", { name: "Databases", exact: true }).waitFor()
      assert.equal((await fetch(node.admin + "/ui/startup.json")).status, 404)
      console.info("PASS dashboard showed the startup progress and continued on its own")

      await slowStart()
      await page.getByText(/^The database is starting\. Verifying and loading data files, \d+%…$/).waitFor()
      await page.screenshot({ path: join(shots, "startup-notice.png") })
      await page.getByText(/^The database is starting/).waitFor({ state: "detached" })
      await page.locator("#cluster-label").getByText("Healthy", { exact: true }).waitFor()
      console.info("PASS open dashboard followed a restart")
    },
    { size: 1 }
  )
} finally {
  await browser.close()
}
