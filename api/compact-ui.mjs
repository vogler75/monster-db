// Combine the Parquet files of a table in the dashboard. Uses a single node, so
// that it does not depend on the history of the other browser tests.
import assert from "node:assert/strict"
import { mkdir } from "node:fs/promises"
import { join } from "node:path"
import { launchGraphBrowser } from "./graph-browser.mjs"
import { root, testLab } from "./lab.mjs"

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
      const mode = page.getByLabel("Combine files", { exact: true })
      const status = folder.getByRole("status")
      try {
        await page.goto(node.admin + "/ui/")
        await open()
        await folder.getByText("60 files ·").first().waitFor()
        await folder.locator("summary").click()
        await folder.getByText("60 files · 60 stored rows").waitFor()
        const size = page.getByLabel("Merged file size", { exact: true })
        const each = page.getByLabel("Merged file period", { exact: true })
        assert(!(await size.isVisible()), "checkpoint files have no choice of size")
        await mode.selectOption("MERGE_BULK")
        await size.selectOption({ label: "up to 256 MiB" })
        await each.selectOption("MONTH")
        await snap("combine-bulk")
        await button("Preview", folder).click()
        await folder.getByText("No files to combine on node 1.").waitFor()

        await mode.selectOption({ label: "Merge slices" })
        assert(!(await size.isVisible()))
        await button("Preview", folder).click()
        await folder.getByText("No files to combine on node 1.").waitFor()

        // The opened period limits the preview.
        await mode.selectOption("MERGE_CHECKPOINTS")
        await button("Preview", folder).click()
        await folder.getByText("60 files become 30 on node 1").waitFor()
        await page.getByLabel("Count rows").selectOption("MONTH")
        await page.locator(".bars svg").press("Enter")
        await folder.getByText("in 2025-01 (UTC)").waitFor()
        assert.equal(await folder.getByText("60 files become 30").count(), 0, "an old preview is gone")
        await button("Preview", folder).click()
        await folder.getByText("60 files become 30 on node 1").waitFor()
        await snap("combine-preview")

        await node.control("slow-compact")
        await button("Combine files", folder).click()
        await status.getByText("Running", { exact: true }).waitFor()
        await status.getByRole("progressbar", { name: "New files" }).waitFor()
        await status.getByText("Writing new files").waitFor()
        await snap("combine-running")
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
        await snap("combine-finished")

        // Cancel a second job on new files.
        await node.lp(
          Array.from({ length: 30 }, (_, d) => `small,machine=M3 value=1 ${1735689700 + d * 86400}`).join(
            "\n"
          )
        )
        await node.persist()
        await button("Preview", folder).click()
        await folder.getByText("60 files become 30 on node 1").waitFor()
        await node.control("slow-compact")
        await button("Combine files", folder).click()
        await button("Cancel", status).click()
        await status.getByText("Cancelled", { exact: true }).waitFor()
        await node.control("fast-compact")

        // The setting changes only after a confirmation.
        const merging = page.getByLabel("Merge finished days", { exact: true })
        assert.equal(await merging.inputValue(), "DAY")
        const dialog = page.getByRole("dialog")
        await merging.selectOption("MONTH")
        await dialog.getByText("SET (merge_period = 'month')").waitFor()
        await snap("merge-period")
        await button("Cancel", dialog).click()
        assert.equal(await merging.inputValue(), "DAY")
        await merging.selectOption("MONTH")
        await button("Change setting", dialog).click()
        await page
          .locator('select[aria-label="Merge finished days"]:has(option[value="MONTH"]:checked)')
          .waitFor()
        await open()
        assert.equal(await merging.inputValue(), "MONTH")
        assert.deepEqual(errors, [])
        console.info("PASS preview, progress, result and cancellation of combining files in the dashboard")
      } catch (e) {
        await snap("combine-failure").catch(() => {})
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
