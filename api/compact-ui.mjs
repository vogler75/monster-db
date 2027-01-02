// Combine the Parquet files of a table in the dashboard. Uses a single node, so
// that it does not depend on the history of the other browser tests.
import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { mkdir, readFile, readdir, utimes } from "node:fs/promises"
import { join } from "node:path"
import { launchGraphBrowser } from "./graph-browser.mjs"
import { root, testLab, until } from "./lab.mjs"

const shots = join(root, ".local", "screens")
await mkdir(shots, { recursive: true })
const browser = await launchGraphBrowser()
try {
  await testLab(
    async (_, node) => {
      for (let i = 0; i < 2; i++) {
        const days = Array.from(
          { length: 30 },
          (_, d) => `small,machine=M${i} value=1 ${1735689600 + d * 86400 + i}`
        )
        await node.lp(days.join("\n"))
        await node.persist()
      }
      const errors = []
      const page = await browser.newPage({ viewport: { width: 1440, height: 940 }, colorScheme: "dark" })
      page.setDefaultTimeout(11000)
      page.on("pageerror", (e) => errors.push(String(e)))
      const button = (name, area = page) => area.getByRole("button", { name, exact: true })
      const nav = (name) => page.getByRole("link", { name, exact: true }).click()
      const snap = (name) =>
        page.screenshot({ path: join(shots, name + ".png"), fullPage: true, animations: "disabled" })
      const folder = page.locator("details.files")
      const open = async () => {
        await nav("Databases")
        await button("small").click()
      }
      const row = (name) => folder.locator(".merge-plan tbody tr").filter({ hasText: name })
      const merge = (name) => button("Merge " + name, folder)
      const dialog = page.getByRole("dialog")
      const status = folder.getByRole("status")
      /** Uploads of ten hours each, so that some of them cross midnight. */
      async function uploads(page) {
        const sql = await node.pg()
        for (const name of ["steps", "history"])
          await sql.query(
            `CREATE TIMESERIES TABLE ${name} (time TIMESTAMPTZ NOT NULL, k TEXT NOT NULL, v FLOAT8) TIME time TAGS (k)`
          )
        await sql.end()
        const start = 1735689600
        await node.lp(
          Array.from({ length: 120 }, (_, h) => `steps,k=a v=${h} ${start + h * 3600}`).join("\n")
        )
        const call = (name, variables) =>
          page.evaluate(
            async ([name, variables]) => (await import("./core.js")).api(name, variables),
            [name, variables]
          )
        const { databases } = await call("DatabaseList", {})
        const { tables } = await call("ExploreDatabase", {
          db: databases.items.find((d) => d.name === "lab").id,
        })
        const tableId = tables.items.find((t) => t.name === "steps").id
        const at = (h) => new Date((start + h * 3600) * 1000).toISOString()
        for (let h = 0; h < 120; h += 10) {
          const input = { tableId, from: at(h), to: at(h + 10), requestId: randomUUID() }
          const { id } = (await call("ExportRange", { input })).startExport
          const job = await until(
            async () => {
              const latest = (await call("ExportStatus", { id })).exportJob
              return latest.state !== "RUNNING" && latest
            },
            20000,
            "export"
          )
          const r = await fetch(node.admin + "/bulk?db=lab&table=history", {
            method: "POST",
            body: await readFile(job.path),
          })
          assert.equal(r.status, 200, await r.text())
        }
        await node.persist()
      }
      try {
        await page.goto(node.admin + "/ui/")
        await open()
        await folder.getByText("60 files ·").first().waitFor()
        await folder.locator("summary").click()
        await folder.getByText("60 files · 60 stored rows").waitFor()
        // Every kind of file is checked without a choice.
        await row("Live data").getByText("30 files", { exact: true }).waitFor()
        assert.match(await row("Live data").innerText(), /60 files\s+30 files/)
        assert.equal(await row("Bulk uploads").count(), 0, "only kinds that exist")
        // The opened period limits the merge.
        await page.getByLabel("Count rows").selectOption("MONTH")
        await page.locator(".bars svg").press("Enter")
        await folder.getByText("in 2025-01 (UTC)").waitFor()
        await row("Live data").getByText("30 files", { exact: true }).waitFor()
        await snap("merge-now")
        await merge("live data").click()
        await dialog.getByText("Merge 60 files into 30?").waitFor()
        await snap("merge-confirm")

        await node.control("slow-compact")
        await button("Merge files", dialog).click()
        await status.getByText("Running", { exact: true }).waitFor()
        assert(await merge("live data").isDisabled(), "one merge at a time")
        await status.getByRole("progressbar", { name: "New files" }).waitFor()
        await status.getByText("Writing new files").waitFor()
        await snap("merge-running")
        // The job goes on without the page, which finds it again.
        await nav("Overview")
        await page.getByText("Compacting Parquet files").first().waitFor()
        await page.reload()
        await open()
        await folder.locator("summary").click()
        await status.getByText("Running", { exact: true }).waitFor()
        await node.control("fast-compact")
        await status.getByText("Finished", { exact: true }).waitFor()
        await status.getByText("60 files became 30").waitFor()
        await folder.getByText("30 files · 60 stored rows").waitFor()
        await row("Live data").getByText("No change").waitFor()
        await snap("merge-finished")

        // Cancel a second job on new files.
        await node.lp(
          Array.from({ length: 30 }, (_, d) => `small,machine=M3 value=1 ${1735689700 + d * 86400}`).join(
            "\n"
          )
        )
        await node.persist()
        await open()
        await row("Live data").getByText("60 files", { exact: true }).waitFor()
        await node.control("slow-compact")
        await merge("live data").click()
        await button("Merge files", dialog).click()
        await button("Cancel", status).click()
        await status.getByText("Cancelled", { exact: true }).waitFor()
        await node.control("fast-compact")

        await uploads(page)
        await nav("Overview")
        await nav("Databases")
        await button("history").click()
        if (!(await folder.evaluate((e) => e.open))) await folder.locator("summary").click()
        const bulk = row("Bulk uploads")
        await bulk.getByText("1 file", { exact: true }).waitFor()
        await page.getByLabel("Files per period").selectOption("DAY")
        await bulk.getByText("5 files", { exact: true }).waitFor()
        assert.match(await bulk.innerText(), /12 files\s+5 files/)
        assert.equal(await row("Live data").count(), 0)
        await snap("merge-uploads")
        await merge("bulk uploads").click()
        await dialog.getByText("Merge 12 files into 5?").waitFor()
        await node.control("slow-compact")
        await button("Merge files", dialog).click()
        await status.getByText("Running", { exact: true }).waitFor()
        await page.getByRole("tab", { name: "Structure" }).click()
        await node.control("fast-compact")
        await page.locator("#toast").getByText("Merge finished: 12 files became 5.").waitFor()
        await page.getByRole("tab", { name: "Storage" }).click()
        await status.getByText("12 files became 5").waitFor()
        await bulk.getByText("already merged as far as possible").waitFor()
        console.info("PASS uploads that cross midnight are offered and merged into one file per day")

        // The setting of the table is separate and changes only when it is saved.
        const settings = page.locator("section").filter({ hasText: "Table settings" })
        await settings.getByText("One file per day", { exact: true }).waitFor()
        const change = button("Change automatic merging", settings)
        await change.click()
        await dialog.getByLabel("Live data of finished days").selectOption("MONTH")
        await dialog.getByLabel("Wait this many days").fill("7")
        await dialog.getByText("SET (merge_period = 'month', merge_after = '7 days')").waitFor()
        await snap("merge-setting")
        await button("Cancel", dialog).click()
        await settings.getByText("One file per day", { exact: true }).waitFor()
        await change.click()
        await dialog.getByLabel("Live data of finished days").selectOption("MONTH")
        await dialog.getByLabel("Wait this many days").fill("7")
        await button("Save setting", dialog).click()
        await settings.getByText("Shared files per month", { exact: true }).waitFor()
        await settings.getByText("after 7 days", { exact: true }).waitFor()

        // The server merges finished days on its own, which shows at the table.
        await page.goto("about:blank")
        await node.lp(
          Array.from({ length: 30 }, (_, d) => `small,machine=M4 value=1 ${1735689800 + d * 86400}`).join(
            "\n"
          )
        )
        await node.persist()
        await page.goto(node.admin + "/ui/")
        await open()
        const auto = page.locator(".auto-merge")
        await auto.getByText(/^Next: 2025-01-\d\d, from .* UTC if nothing changes it\.$/).waitFor()
        await page.goto("about:blank")
        await node.kill()
        const tables = join(node.dir, "data", "tables")
        const old = new Date(Date.now() - 48 * 3600000)
        for (const name of await readdir(tables)) await utimes(join(tables, name), old, old)
        await node.start()
        await until(async () => (await node.status()).ready, 20000, "restart")
        await node.control("slow-merge")
        await page.goto(node.admin + "/ui/")
        await open()
        if (!(await folder.evaluate((e) => e.open))) await folder.locator("summary").click()
        await auto.getByText(/^Merging 2025-01-\d\d$/).waitFor()
        await auto.getByRole("progressbar", { name: "Rows" }).waitFor()
        await auto.getByText(/finished days? still to merge/).waitFor()
        await snap("merge-automatic")
        await node.control("fast-merge")
        await auto.getByText("Nothing to merge.").waitFor({ timeout: 30000 })
        await auto.getByText(/^Last merged: 2025-01-\d\d, \d files became 1, .* UTC\.$/).waitFor()
        await page.getByText("30 files ·").first().waitFor()
        await row("Live data").getByText("No change").waitFor()
        await snap("merge-automatic-done")
        console.info("PASS automatic merging of finished days is visible at the table")
        assert.deepEqual(errors, [])
        console.info("PASS preview, progress, result and cancellation of combining files in the dashboard")
      } catch (e) {
        await snap("merge-failure").catch(() => {})
        console.error((await folder.innerText()).slice(-900), errors)
        throw e
      } finally {
        await page.close()
      }
    },
    { size: 1 }
  )
} finally {
  await browser.close()
}
