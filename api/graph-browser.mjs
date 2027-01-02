import { chromium } from "playwright-core"

const executablePath =
  process.env.MDB_CHROME ||
  (process.platform === "win32"
    ? "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe"
    : process.platform === "darwin"
      ? "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
      : "/usr/bin/chromium")
export const launchGraphBrowser = (args = []) => chromium.launch({ executablePath, headless: true, args })

// The same journey runs on the opt-in private restore and on synthetic data.
// Keep values in memory for the oracle. Never save a private screenshot.
export async function renderSwitch(n, graph, kind, start, end) {
  const browser = await launchGraphBrowser()
  try {
    const page = await browser.newPage({ viewport: { width: 1512, height: 1040 } })
    page.setDefaultTimeout(20000)
    const problems = []
    page.on("pageerror", () => problems.push("Page error"))
    page.on("console", (m) => {
      if (m.type() === "error") problems.push("Console error")
    })
    const click = (name, base = page) => base.getByRole("button", { name, exact: true }).click()
    const label = (name) => page.getByLabel(name, { exact: true })
    const add = async (name) => {
      const details = page.locator(".graph-details")
      await details.getByRole("heading", { name, exact: true }).waitFor()
      await click("Add to query", details)
    }
    await page.goto(
      n.admin + "/ui/#graphs?" + new URLSearchParams({ graph, node: "room", start, end, asOf: start })
    )
    await add("Synthetic room")
    await label("Property graph").selectOption(kind)
    await page
      .locator(".graph-entry")
      .filter({ has: page.getByText("Synthetic motors", { exact: true }) })
      .first()
      .click()
    await add("Synthetic motors")
    await label("Aggregate").selectOption("AVG")
    await click("Resolve")
    await click("Run query")
    const output = page.locator(".graph-results")
    await output.locator(".chart").first().waitFor()
    await click("Table", output)
    const rows = output.locator("tbody tr")
    await rows.first().waitFor()
    const more = output.getByRole("button", { name: "More results", exact: true })
    for (let i = 0; await more.isVisible(); i++) {
      if (i >= 100) throw Error("Unexpected number of graph result pages")
      const before = await rows.count()
      await more.click()
      await rows.nth(before).waitFor()
    }
    const values = await rows.evaluateAll((items) =>
      items.map((r) => Array.from(r.cells, (c) => c.textContent))
    )
    await click("Open SQL")
    const sql = await label("Statement").inputValue()
    if (sql.match(/GRAPH_TABLE/g)?.length !== 2 || (await label("Parameter value").count()) !== 4)
      throw Error("Missing membership predicate or chart parameter")
    if (problems.length) throw Error("Browser reported errors on the SCADA chart")
    return values
  } finally {
    await browser.close()
  }
}
