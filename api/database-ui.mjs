// One database selector for Databases, Graphs and the query editor, with the
// database in the address. Uses a single node and its own databases.
import assert from "node:assert/strict"
import { mkdir } from "node:fs/promises"
import { join } from "node:path"
import { launchGraphBrowser } from "./graph-browser.mjs"
import { setup } from "./graph-lab.mjs"
import { root, testLab, until } from "./lab.mjs"

const shots = join(root, ".local", "screens")
await mkdir(shots, { recursive: true })
const browser = await launchGraphBrowser()
// Names are shown as text and survive the way through the address.
const odd = 'Ä "b" & <b>?#=x</b>'
const wide = { width: 1440, height: 940 }
const phone = { width: 390, height: 844 }
try {
  await testLab(
    async (_, node) => {
      const pg = await setup(node)
      await pg.query("CREATE TABLE machines(id INT PRIMARY KEY)")
      await pg.query('CREATE TABLE "' + odd.replaceAll('"', '""') + '"(id INT PRIMARY KEY)')
      await pg.query("CREATE DATABASE plant")
      await pg.query("CREATE DATABASE spare")
      const plant = await node.pg("plant")
      await plant.query("CREATE TABLE pumps(id INT PRIMARY KEY)")
      await plant.query("CREATE TABLE tanks(id INT PRIMARY KEY)")
      const errors = []
      const open = async (viewport = wide) => {
        const page = await browser.newPage({ viewport })
        page.setDefaultTimeout(11000)
        page.on("pageerror", (e) => errors.push(String(e)))
        page.on("console", (m) => {
          if (m.type() === "error") errors.push(m.text())
        })
        return page
      }
      const page = await open()
      const label = (name, area = page) => area.getByLabel(name, { exact: true })
      const button = (name, area = page) => area.getByRole("button", { name, exact: true })
      const click = (name, area) => button(name, area).click()
      const nav = (name) => page.getByRole("link", { name, exact: true }).click()
      const shown = (text, area = page) => area.getByText(text, { exact: true }).first().waitFor()
      const selector = label("Database")
      const dialog = page.getByRole("dialog")
      const statement = label("Statement")
      const origin = page.locator(".result-origin")
      const text = (area = page.locator(".page")) => area.innerText()
      const go = (hash, target = page) => target.goto(node.admin + "/ui/" + hash)
      const at = (hash) => page.waitForFunction((hash) => location.hash === hash, hash)
      const selected = (name) =>
        page.waitForFunction(
          (name) => document.querySelector("#database select").selectedOptions[0]?.textContent === name,
          name
        )
      const choose = (name) => selector.selectOption({ label: name })
      const table = (name) => page.locator(".table-detail h2").getByText(name, { exact: true }).waitFor()
      const snap = (name) =>
        page.screenshot({ path: join(shots, "database-" + name + ".png"), fullPage: true })
      /** Keeps a query running until the returned function is called. */
      async function hold(operation) {
        let release
        const gate = new Promise((ok) => (release = ok))
        const slow = async (route) => {
          if (route.request().postDataJSON().operationName === operation) await gate
          await route.fallback()
        }
        await page.route("**/graphql", slow)
        return async () => {
          release()
          await page.unroute("**/graphql", slow)
        }
      }

      // One selector in one place. Other pages do not show it.
      await go("")
      await page.locator(".activity .plot svg").waitFor()
      for (const size of [wide, phone]) {
        await page.setViewportSize(size)
        for (const name of ["Overview", "Query log", "Settings"]) {
          await nav(name)
          await page.locator("#navigation [aria-current]").getByText(name).waitFor()
          await selector.waitFor({ state: "hidden" })
        }
        const boxes = []
        for (const name of ["Databases", "Graphs", "Query editor"]) {
          await nav(name)
          await page.locator(".page h1").getByText(name, { exact: true }).waitFor()
          await page.locator(".page .card").first().waitFor()
          assert.equal(
            await page
              .getByLabel(/database/i)
              .and(page.locator("select"))
              .count(),
            1
          )
          boxes.push(JSON.stringify(await selector.boundingBox()))
          assert.equal(await page.evaluate(() => document.documentElement.scrollWidth - innerWidth), 0, name)
          await snap(name.toLowerCase().replace(" ", "-") + "-" + size.width)
        }
        assert.equal(new Set(boxes).size, 1, boxes.join())
      }
      await page.setViewportSize(wide)

      // The periodic refresh keeps the selector and its focus.
      await selector.focus()
      const before = await selector.elementHandle()
      for (let i = 0; i < 2; i++)
        await page.waitForResponse(
          (r) => r.url().endsWith("/graphql") && r.request().postDataJSON().operationName === "Dashboard"
        )
      await page.waitForTimeout(100)
      assert(await before.evaluate((node) => node.isConnected && node === document.activeElement))

      // The address holds the database and the table.
      await nav("Databases")
      await choose("plant")
      await at("#databases?db=plant&table=pumps")
      await table("pumps")
      await click("tanks")
      await at("#databases?db=plant&table=tanks")
      await table("tanks")
      await page.reload()
      await table("tanks")
      await selected("plant")
      let loads = 0
      const count = (r) => {
        if (r.url().endsWith("/graphql") && r.postDataJSON().operationName === "ExploreDatabase") loads++
      }
      page.on("request", count)
      await page.goBack()
      await table("pumps")
      await page.goBack()
      await selected("lab")
      await page.locator(".table-detail h2").first().waitFor()
      await page.waitForTimeout(300)
      assert.equal(loads, 2, "each step back loads the page once")
      page.off("request", count)
      await page.goForward()
      await table("pumps")
      await selected("plant")
      assert.equal(await page.locator("#toast > *").count(), 0)

      // Links between the pages keep the database.
      await nav("Overview")
      await nav("Graphs")
      await at("#graphs?db=plant")
      await shown("Connect your measurements")
      await nav("Query editor")
      await at("#query?db=plant")
      assert.match(await statement.inputValue(), /FROM "pumps"/)

      // A link opens the same in a new page, also with an unusual name.
      await go("#databases?db=lab")
      await click(odd)
      await table(odd)
      const other = await open()
      await other.goto(page.url())
      await other.locator(".table-detail h2").getByText(odd, { exact: true }).waitFor()
      await other.close()
      await click("Query")
      await at("#query?db=lab")
      assert(await statement.inputValue().then((sql) => sql.includes('"' + odd.replaceAll('"', '""') + '"')))

      // Links from before the database was part of them.
      await go("#databases")
      await selected("lab")
      const { id } = await page.evaluate(async () => {
        const { api, state } = await import("./core.js")
        const { tables } = await api("ExploreDatabase", { db: state.db.id })
        return tables.items.find((t) => t.name === "machines")
      })
      await go("#query?" + new URLSearchParams({ table: id }))
      await at("#query?db=lab")
      assert.match(await statement.inputValue(), /FROM "machines"/)
      await go("#graphs?graph=home&node=living&asOf=2026-01-01T12:00:29Z")
      await at("#graphs?db=lab&graph=home")
      await page.locator(".graph-heading h2").getByText("Living room", { exact: false }).waitFor()
      assert.equal(await label("As of UTC").inputValue(), "2026-01-01T12:00:29Z")

      // Back returns to the previous graph, and a reload stays on it.
      await label("Property graph").selectOption("functions")
      await at("#graphs?db=lab&graph=functions")
      await page.goBack()
      await at("#graphs?db=lab&graph=home")
      await page.waitForFunction(
        () => document.querySelector('[aria-label="Property graph"]')?.value === "home"
      )
      await page.goForward()
      await at("#graphs?db=lab&graph=functions")
      await page.reload()
      await page.locator(".graph-heading h2").waitFor()
      assert.equal(await label("Property graph").inputValue(), "functions")

      // A page that finishes loading does not replace the address of a link opened just before.
      await page.evaluate(async () => {
        const { setAddress } = await import("./core.js")
        location.hash = "#graphs?db=lab&graph=home"
        setAddress({ db: "lab", graph: "functions" })
      })
      await at("#graphs?db=lab&graph=home")
      await page.waitForFunction(
        () => document.querySelector('[aria-label="Property graph"]')?.value === "home"
      )

      // Unknown names are reported, and nothing else opens instead.
      for (const name of ["databases", "graphs", "query"]) {
        await go("#" + name + "?" + new URLSearchParams({ db: odd }))
        await shown("Database not found")
        assert((await text()).includes('"' + odd + '"'))
        await selected("Select a database")
        await snap("unknown-" + name)
        if (name === "query") {
          // What is typed here stays, also if the link named a table.
          await go("#query?" + new URLSearchParams({ db: odd, table: "pumps" }))
          await shown("Database not found")
          await statement.fill("SELECT 'typed'")
          await page.getByRole("button", { name: "Refresh data", exact: true }).click()
          await page.waitForTimeout(500)
          assert.equal(await statement.inputValue(), "SELECT 'typed'")
        }
        await choose("plant")
        await page.getByText("Database not found").waitFor({ state: "detached" })
        await selected("plant")
      }
      await go("#databases?" + new URLSearchParams({ db: "lab", table: "nowhere" }))
      await shown("Table not found")
      assert.equal(await page.locator(".navrow.selected").count(), 0)
      await click("machines")
      await table("machines")
      await go("#query?" + new URLSearchParams({ db: "lab", table: "nowhere" }))
      await shown("Table not found")
      await go("#graphs?" + new URLSearchParams({ db: "lab", graph: "<i>nowhere</i>" }))
      await shown("Graph not found")
      assert((await text()).includes('"<i>nowhere</i>"'))
      await snap("unknown-graph")
      await label("Property graph").selectOption("home")
      await at("#graphs?db=lab&graph=home")
      await page.locator(".graph-heading h2").waitFor()
      console.info("PASS database in the address, back, reload, shared and unknown links")

      // Only an example that nobody edited follows the database.
      await nav("Query editor")
      await label("Query language").selectOption("SQL")
      assert.doesNotMatch(await statement.inputValue(), /pumps/)
      await choose("plant")
      await page.waitForFunction(() => document.querySelector(".code-editor").value.includes('"pumps"'))
      await statement.fill("SELECT $1 AS mine")
      await click("Parameter")
      await label("Parameter value").fill("7")
      await label("Query language").selectOption("PROMQL")
      await statement.fill("my_metric")
      await label("Evaluation time").fill("2025-01-01T00:01:00Z")
      await label("Maximum rows").fill("12")
      await label("Timeout in milliseconds").fill("8765")
      await choose("lab")
      await at("#query?db=lab")
      await page.goBack()
      await selected("plant")
      await page.waitForTimeout(300)
      assert.equal(await label("Query language").inputValue(), "PROMQL")
      assert.equal(await statement.inputValue(), "my_metric")
      assert.equal(await label("Evaluation time").inputValue(), "2025-01-01T00:01:00Z")
      assert.equal(await label("Maximum rows").inputValue(), "12")
      assert.equal(await label("Timeout in milliseconds").inputValue(), "8765")
      await label("Query language").selectOption("SQL")
      assert.equal(await statement.inputValue(), "SELECT $1 AS mine")
      assert.equal(await label("Parameter value").inputValue(), "7")
      await click("Remove parameter")

      // A running query and its result stay with their database.
      await statement.fill("SELECT current_database() AS here")
      let release = await hold("Results")
      await click("Run query")
      await page.getByText(/^Running on node/).waitFor()
      assert.equal(await text(origin), "Database plant")
      await choose("lab")
      await shown("Not the selected database", origin)
      assert.match(await text(origin), /Database plant/)
      assert(await page.getByText(/^Running on node/).isVisible())
      await release()
      await shown("plant", page.locator(".results .data"))
      assert.match(await text(origin), /Database plant[^]*Not the selected database/)
      await snap("result-of-another")
      await click("Run query")
      await shown("lab", page.locator(".results .data"))
      assert.equal(await text(origin), "Database lab")

      // So does a change that is confirmed after the selection moved on.
      await statement.fill("INSERT INTO machines VALUES(5)")
      release = await hold("Execute")
      await click("Run query")
      await shown("Starting query…")
      await choose("plant")
      await shown("Not the selected database", origin)
      await release()
      await shown("Database lab", dialog)
      await click("Run change", dialog)
      await shown("INSERT 0 1")
      assert.match(await text(origin), /Database lab/)
      assert.equal((await pg.query("SELECT id FROM machines")).rows[0].id, 5)

      // The selector follows databases that are created and dropped.
      const change = async (sql) => {
        await statement.fill(sql)
        await click("Run query")
        await click("Run change", dialog)
        await shown("Change applied")
        await dialog.waitFor({ state: "hidden" })
      }
      const names = async () => (await selector.locator("option").allTextContents()).slice(1).sort()
      await change("CREATE DATABASE fresh")
      await until(async () => (await names()).includes("fresh"))
      await selected("plant")
      await choose("spare")
      await selected("spare")
      // A database cannot drop itself, but it can be selected while the statement starts.
      const dropping = "DROP DATABASE plant"
      await plant.end()
      await statement.fill(dropping)
      release = await hold("Execute")
      await click("Run query")
      await shown("Starting query…")
      await choose("plant")
      await shown("Not the selected database", origin)
      await release()
      await shown("Database spare", dialog)
      await click("Run change", dialog)
      await shown("Change applied")
      await selected("fresh")
      await at("#query?db=fresh")
      assert.deepEqual(await names(), ["fresh", "lab", "spare"])
      assert.equal(await statement.inputValue(), dropping)
      assert.equal(await page.getByText("Database not found").count(), 0)
      await nav("Databases")
      await click("Create database")
      await label("Database name").fill("made_here")
      await click("Create database", dialog)
      await at("#databases?db=made_here")
      await selected("made_here")
      await click("Create table", page.locator(".title"))
      await label("Table name").fill("first")
      await click("Create table", dialog)
      await at("#databases?db=made_here&table=first")
      await table("first")
      await click("Drop table")
      await label("Type first to confirm").fill("first")
      await click("Drop table", dialog)
      await at("#databases?db=made_here")
      await shown("Create a relational or time-series table to get started.")
      assert.equal(await page.getByText("Table not found").count(), 0)
      await go("#graphs?db=lab&graph=functions")
      await click("Inspect definition")
      await click("Drop graph", dialog)
      await click("Preview changes", dialog)
      await click("Confirm change", dialog)
      await at("#graphs?db=lab&graph=home")
      await page.locator(".graph-heading h2").waitFor()
      assert.equal(await page.getByText("Graph not found").count(), 0)
      console.info("PASS statement, running query and changes across databases, create and drop")

      // A statement of the log selects its database, or says that it is gone.
      const gone = await node.pg("spare")
      await gone.query("SELECT 'spare statement' AS origin")
      await gone.end()
      const openStatement = async () => {
        await nav("Query log")
        await label("Find statements").fill("spare statement")
        await page
          .locator(".statements tbody")
          .getByRole("button", { name: /spare statement/ })
          .first()
          .click()
        await click("Open in query editor", dialog)
      }
      const reopen = async () => {
        await openStatement()
        await statement.waitFor()
        assert.equal(await statement.inputValue(), "SELECT 'spare statement' AS origin")
      }
      await reopen()
      await at("#query?db=spare")
      await selected("spare")
      // Leaving before the editor has loaded gives the statement up.
      release = await hold("ExploreDatabase")
      await openStatement()
      await at("#query?db=spare")
      await page.goBack()
      await label("Find statements").waitFor()
      await release()
      await go("#databases?db=lab&table=machines")
      await table("machines")
      await click("Query")
      await at("#query?db=lab")
      assert.match(await statement.inputValue(), /FROM "machines"/)
      await pg.query("DROP DATABASE spare")
      await reopen()
      await shown("Database not found")
      await selected("Select a database")
      assert(await button("Run query").isDisabled())
      await choose("lab")
      await selected("lab")
      await page.getByText("Database not found").waitFor({ state: "detached" })
      assert.equal(await statement.inputValue(), "SELECT 'spare statement' AS origin")
      await click("Run query")
      await shown("spare statement", page.locator(".results .data"))
      assert.equal(await text(origin), "Database lab")
      console.info("PASS statements of the query log with their database")

      // The details of a table are in tabs, which load when they open.
      await node.lp("levels,tank=A value=1 1735689600\nflows,pump=B value=2 1735689600")
      const tab = (name, target = page) => target.getByRole("tab", { name: new RegExp("^" + name) })
      const opened = (name, target = page) =>
        target.getByRole("tab", { name: new RegExp("^" + name), selected: true }).waitFor()
      const heading = (name) =>
        page.locator(".table-detail .card h2:visible").getByText(name, { exact: true }).first()
      const loaded = []
      const record = (r) => r.url().endsWith("/graphql") && loaded.push(r.postDataJSON().operationName)
      await go("#databases?db=lab&table=levels&tab=structure")
      page.on("request", record)
      await page.reload()
      await opened("Structure")
      await heading("Columns").waitFor()
      await heading("Indexes").waitFor()
      assert.equal(await heading("Rows over time").count(), 0)
      for (const name of ["RowsOverTime", "TableSegmentGroups", "AutomaticMerge"])
        assert(!loaded.includes(name), name + " must wait for its tab")
      // The tab of a link stays for the next table too.
      await click("flows")
      await opened("Structure")
      await click("levels")
      await opened("Structure")
      await tab("Storage").click()
      await at("#databases?db=lab&table=levels")
      for (const name of ["Rows over time", "Table settings", "Parquet files"]) await heading(name).waitFor()
      assert.equal(await heading("Columns").count(), 0)
      assert(loaded.includes("RowsOverTime"))
      page.off("request", record)
      // Measurements counts its entries. The arrow keys move between the tabs.
      assert.match(await tab("Measurements").innerText(), /Measurements\s*1/)
      await tab("Storage").press("ArrowLeft")
      await opened("Measurements")
      await heading("Measurements").waitFor()
      assert(await tab("Measurements").evaluate((e) => e === document.activeElement))
      await at("#databases?db=lab&table=levels&tab=measurements")
      const ids = await tab("Measurements").getAttribute("aria-controls")
      assert.equal(await page.locator("#" + ids).getAttribute("role"), "tabpanel")
      // The next table opens with the same tab, and Back returns to the one of the address.
      await click("flows")
      await at("#databases?db=lab&table=flows&tab=measurements")
      await opened("Measurements")
      await tab("Structure").click()
      await page.goBack()
      await table("levels")
      await opened("Measurements")
      // Alt and an arrow belong to the browser, and a chosen period to its own table.
      await tab("Measurements").press("Alt+ArrowLeft")
      await page.waitForTimeout(300)
      assert.equal(await page.getByRole("tab", { name: "Storage", selected: true }).count(), 0)
      await go("#databases?db=lab&table=levels")
      await table("levels")
      await label("Count rows").selectOption("MONTH")
      await page.getByText("2025-01 UTC", { exact: true }).waitFor()
      await page.locator(".bars svg").press("Enter")
      await page.getByText("2025-01-01 UTC", { exact: true }).waitFor()
      const from = label("From (UTC)Included")
      await click("Export")
      assert.equal(await from.inputValue(), "2025-01-01T00:00")
      await click("Close", dialog)
      await tab("Structure").click()
      await click("flows")
      await table("flows")
      await click("Export")
      assert.notEqual(await from.inputValue(), "2025-01-01T00:00")
      await click("Close", dialog)
      // An ordinary table starts with its structure and has only files in the other tab.
      await go("#databases?db=lab&table=machines&tab=unknown")
      await table("machines")
      await opened("Structure")
      await at("#databases?db=lab&table=machines")
      await tab("Storage").click()
      await at("#databases?db=lab&table=machines&tab=storage")
      assert(await page.locator("details.files").evaluate((e) => e.open))
      assert.equal(await heading("Rows over time").count(), 0)
      const narrow = await open(phone)
      await narrow.goto(node.admin + "/ui/#databases?db=lab&table=levels")
      await opened("Storage", narrow)
      const bar = await narrow.locator(".tabs").boundingBox()
      for (const name of ["Storage", "Structure", "Measurements"]) {
        const box = await tab(name, narrow).boundingBox()
        assert(box.x >= bar.x && box.x + box.width <= bar.x + bar.width + 1, name + " fits")
      }
      await narrow.screenshot({ path: join(shots, "database-tabs-390.png"), fullPage: true })
      await narrow.close()
      for (const name of ["Storage", "Structure", "Measurements"]) {
        await click("levels")
        await tab(name).click()
        await page.waitForTimeout(300)
        await snap("tab-" + name.toLowerCase())
      }
      assert.deepEqual(errors, [])
      console.info("PASS tabs of a table in the address, with the keyboard and on a narrow screen")
    },
    { size: 1, controls: false }
  )
} finally {
  await browser.close()
}
