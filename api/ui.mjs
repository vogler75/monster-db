// Real browser, embedded resources and GraphQL on a follower. No mock API.
import assert from "node:assert/strict"
import { readFile, readdir, mkdir, rename, writeFile } from "node:fs/promises"
import { createHash } from "node:crypto"
import { dirname, join } from "node:path"
import { chromium } from "playwright-core"
import { root, testLab, fixture, ports } from "./lab.mjs"
import { call, connect } from "./mcp-client.mjs"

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
try {
  const [mcpPort] = await ports(1)
  const mcp = { enabled: true, listen: "127.0.0.1:" + mcpPort, auth: { mode: "none", databases: ["lab"] } }
  await testLab(
    async (_, node) => {
      const client = await connect("http://" + mcp.listen + "/mcp")
      const page = await browser.newPage()
      try {
        const args = { database: "lab", kind: "TIME_SERIES", prefix: "meter", pageSize: 10 }
        await call(client, "list_objects", args)
        await page.goto(node.admin + "/")
        await page.getByRole("link", { name: "Query log", exact: true }).click()
        await page.getByLabel("Language", { exact: true }).selectOption("MCP")
        await page.getByLabel("Find statements").fill("meter")
        await page
          .locator(".statements tbody")
          .getByRole("button", { name: /list_objects/ })
          .click()
        const details = page.getByRole("dialog")
        assert.deepEqual(JSON.parse(await details.locator(".statement-text").textContent()), {
          name: "list_objects",
          arguments: args,
        })
        assert.equal(await details.getByRole("button", { name: "Open in query editor" }).count(), 0)
        await details.getByRole("button", { name: "Close", exact: true }).click()
        console.info("PASS dashboard MCP language filter, tool arguments and non-executable details")
        const pg = await node.pg()
        await pg.query("CREATE TABLE sensors(id INT PRIMARY KEY)")
        await pg.query("INSERT INTO sensors VALUES(1)")
        const file = join(node.dir, "inputs", "sensors.parquet")
        await mkdir(dirname(file))
        const response = await fetch(node.admin + "/tables/export?db=lab&table=sensors")
        assert.equal(response.status, 200)
        await writeFile(file, Buffer.from(await response.arrayBuffer()))
        await pg.query("CREATE EXTERNAL TABLE historic STORED AS PARQUET LOCATION 'sensors.parquet'")
        await page.getByRole("link", { name: "Databases", exact: true }).click()
        await page.getByRole("button", { name: "External", exact: true }).click()
        await page.getByRole("button", { name: "historic", exact: true }).click()
        const detail = page.locator(".table-detail")
        await detail.getByText("Available", { exact: true }).waitFor()
        await detail.getByText("sensors.parquet", { exact: true }).waitFor()
        assert.equal(await detail.getByRole("button", { name: /Add column|Publish measurement/ }).count(), 0)
        await rename(file, file + ".offline")
        await detail.getByRole("button", { name: "Check again" }).click()
        await detail.getByText("Missing or inaccessible").waitFor()
        await detail.getByRole("button", { name: "Drop table" }).click()
        await page
          .getByRole("dialog")
          .getByText(/Parquet file will be kept/)
          .waitFor()
        await details.getByLabel("Type historic to confirm").fill("historic")
        await details.getByRole("button", { name: "Drop table", exact: true }).click()
        await details.waitFor({ state: "hidden" })
        await page.getByRole("button", { name: "External", exact: true }).waitFor({ state: "detached" })
        await assert.rejects(pg.query("SELECT * FROM historic"), { code: "42P01" })
        assert.equal((await readFile(file + ".offline")).subarray(-4).toString(), "PAR1")
        console.info("PASS dashboard external file state, recheck and drop without deleting the file")
      } finally {
        await client.close()
        await page.close()
      }
    },
    { size: 1, controls: false, settings: { mcp, external_dir: "inputs" } }
  )
  await testLab(async (lab, leader) => {
    const follower = lab.nodes.find((n) => n !== leader)
    const pg = await follower.pg()
    await leader.lp(await fixture("readings.lp"))
    await pg.query(
      "CREATE TABLE telemetry (machine TEXT, recorded_at TIMESTAMPTZ NOT NULL, payload JSONB, source JSON, temp_c DOUBLE PRECISION, PRIMARY KEY (machine, recorded_at))"
    )
    const literal = ' { "n" : 9007199254740993, "d":1, "d":2, "tag":"<script>bad()</script>" } '
    for (const [m, s, v] of [
      ["M7", 0, 20],
      ["M7", 30, 22],
      ["M7", 60, 24],
      ["M8", 0, 30],
    ]) {
      const t = new Date((1735689600 + s) * 1000).toISOString()
      await pg.query("INSERT INTO telemetry VALUES ($1,$2,$3,$4,$5)", [m, t, literal, literal, v])
    }
    await follower.persist()
    const page = await browser.newPage({ viewport: { width: 1440, height: 940 }, locale: "en-US" })
    page.setDefaultTimeout(11000)
    const external = [],
      errors = [],
      seen = new Set()
    page.on("pageerror", (error) => errors.push(error.message))
    page.on("console", (msg) => {
      if (msg.type() === "error") errors.push(msg.text())
    })
    page.on("request", (r) => {
      if (
        ["http:", "https:"].includes(new URL(r.url()).protocol) &&
        !r.url().startsWith(follower.admin + "/")
      )
        external.push(r.url())
      if (r.url().endsWith("/graphql")) seen.add(r.postDataJSON().operationName)
    })
    const at = (s) => page.locator(s)
    const label = (s) => page.getByLabel(s, { exact: true })
    const button = (name, area = page) => area.getByRole("button", { name, exact: true })
    const click = async (name, area) => button(name, area).click()
    const nav = async (name) => page.getByRole("link", { name, exact: true }).click()
    const tab = async (name) => page.getByRole("tab", { name: new RegExp("^" + name) }).click()
    const shown = async (s, area = page) =>
      area.getByText(s, { exact: true }).first().waitFor({ state: "visible" })
    const snap = (name) =>
      page.screenshot({ path: join(shots, name + ".png"), fullPage: true, animations: "disabled" })
    const dialog = page.getByRole("dialog")
    const saved = async (name) => {
      await click(name, dialog)
      await dialog.waitFor({ state: "hidden" })
    }
    const run = async (statement, language = "SQL", fail = false) => {
      await label("Query language").selectOption(language)
      await label("Statement").fill(statement)
      const result = page.waitForResponse(
        (r) => r.url().endsWith("/graphql") && r.request().postDataJSON().operationName === "Execute"
      )
      await click("Run query")
      await result
      await at(fail ? ".results .query-failure" : ".results .page-data").waitFor()
      if (fail) return
      await at(".results .data").waitFor()
    }
    const viewport = async (width, height, name) => {
      await page.setViewportSize({ width, height })
      await page.waitForTimeout(140)
      const overflow = await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth)
      assert.equal(overflow, 0, "page overflow on " + name)
      await snap(name)
    }
    try {
      await page.goto(follower.admin + "/")
      await at(".activity .plot svg").waitFor()
      assert.equal(new URL(page.url()).pathname, "/ui/")
      assert.ok((await at(".page").innerText()).includes("3 / 3"))
      await label("Metric").selectOption("memoryBytes")
      await at(".activity .chart-readout").getByText("Process memory", { exact: false }).first().waitFor()
      await snap("overview")
      await click("Node " + leader.id)
      await shown("Commit index", dialog)
      await click("Close", dialog)
      await viewport(390, 844, "overview-phone")
      await page.setViewportSize({ width: 1440, height: 940 })
      await nav("Databases")
      await click("telemetry")
      await shown("payload")
      await tab("Storage")
      await shown("Parquet files")
      const panel = at("details.files")
      await panel.getByText("1 file ·").first().waitFor()
      await at(".parquet-files .file").first().waitFor()
      const header = await at(".parquet-files th").first().boundingBox()
      const cell = await at(".parquet-files td").first().boundingBox()
      assert.equal(header.x, cell.x)
      const files = await pg.query(
        "SELECT file_name FROM monsterdb.segments WHERE table_name = 'telemetry' ORDER BY file_name"
      )
      assert.ok(files.rows.length > 0)
      assert.deepEqual(
        (await at(".parquet-files .file").evaluateAll((all) => all.map((item) => item.title))).sort(),
        files.rows.map((row) => row.file_name)
      )
      await snap("catalog")
      // The table list can show one kind of table.
      const listed = at(".table-list .navrow")
      const all = await listed.count()
      await click("Relational")
      assert.deepEqual(await listed.allInnerTexts().then((x) => x.map((t) => t.split("\n")[0])), [
        "telemetry",
      ])
      await shown("1 of " + all)
      await snap("catalog-relational")
      await click("Time series")
      assert.equal(await listed.count(), all - 1)
      assert.equal(await button("telemetry", at(".table-list")).count(), 0)
      await click("All")
      assert.equal(await listed.count(), all)
      await button("File details").first().click()
      await shown("__mdb_version", dialog)
      await snap("file-details")
      await click("Close", dialog)
      const parquet = page.waitForEvent("download")
      await button("Download file").first().click()
      const received = await parquet
      const stored = await readFile(await received.path())
      assert.equal(
        createHash("sha256").update(stored).digest("hex") + ".parquet",
        received.suggestedFilename()
      )
      const unknown = follower.admin + "/tables/unknown/files/" + received.suggestedFilename()
      assert.equal((await fetch(unknown)).status, 400)
      const exported = async (from, to) => {
        await click("Export", at(".detail-head"))
        await label("From (UTC)Included").fill(from)
        await label("To (UTC)Not included").fill(to)
        await click("Export", dialog)
      }
      await exported("2025-01-01T00:00", "2025-01-01T00:01")
      await dialog.getByText("Exported 3 rows", { exact: false }).waitFor()
      await snap("export")
      const target = await dialog.locator(".export-state code").textContent()
      assert.equal((await readFile(target)).subarray(0, 4).toString(), "PAR1")
      await click("Close", dialog)
      await exported("2024-01-01T00:00", "2024-02-01T00:00")
      await dialog.getByRole("alert").getByText("no rows in this time range").waitFor()
      await click("Close", dialog)
      assert.equal((await readdir(dirname(target))).length, 1)
      await click("readings")
      await at(".plot .bar").first().waitFor()
      assert.equal(await at(".plot .bar").count(), 1)
      await label("Count rows").selectOption("MONTH")
      await shown("2025-01 UTC")
      await at(".bars svg").press("Enter")
      await shown("2025-01-01 UTC")
      await shown("2025-01 · 4 rows")
      await snap("rows-over-time")
      await click("Back")
      await shown("2025-01 UTC")
      await click("telemetry")
      await tab("Structure")
      await shown("payload")
      await tab("Measurements")
      assert.equal(await page.getByText("Grafana").count(), 0)
      await click("Publish measurement")
      await label("Measurement name").fill("devices")
      await label("Alias for temp_c").fill("temperature")
      await saved("Publish measurement")
      await shown("devices")
      const report = await follower.influx('SELECT mean("temperature") FROM devices WHERE "machine"=\'M7\'')
      assert.equal(report.results[0].series[0].values[0][1], 22)
      await click("Remove measurement")
      await label("Type devices to confirm").fill("devices")
      await saved("Remove measurement")
      assert.equal((await pg.query("SELECT COUNT(*) AS n FROM telemetry")).rows[0].n, "4")
      await pg.query("CREATE TABLE places(machine TEXT PRIMARY KEY, site TEXT, contact TEXT)")
      await pg.query("INSERT INTO places VALUES('M7','Hall 1','Shift A')")
      await click("Refresh data")
      await click("readings")
      await click("Join with lookup table")
      await label("Alias for places.site").waitFor()
      await label("Measurement name").fill("plant")
      await label("Use contact").uncheck()
      await label("Alias for places.site").fill("hall")
      await snap("join-dialog")
      await saved("Publish measurement")
      await shown("Joined with places")
      await snap("joined-measurement")
      const halls = await follower.influx("SELECT count(temperature) FROM plant WHERE hall='Hall 1'")
      assert.equal(halls.results[0].series[0].values[0][1], 3)
      await click("places")
      await shown("Lookup for readings")
      await click("telemetry")
      await tab("Structure")
      await shown("payload")
      await click("Query")
      await run(
        "SELECT machine, recorded_at, payload, source, temp_c FROM telemetry ORDER BY machine, recorded_at"
      )
      await at(".document-cell").first().click()
      await click("Tree", dialog)
      await shown("9007199254740993", dialog)
      assert.equal(await dialog.locator("script").count(), 0)
      await click("Close", dialog)
      await at(".document-cell").nth(1).click()
      assert.equal(await dialog.locator("pre").textContent(), literal)
      const download = page.waitForEvent("download")
      await click("Download JSON", dialog)
      assert.equal(await readFile(await (await download).path(), "utf8"), literal)
      await click("Tree", dialog)
      assert.equal(await dialog.getByText('"d"', { exact: true }).count(), 2)
      await snap("document")
      await click("Close", dialog)
      await click("Chart")
      await at(".chart-view .plot svg").waitFor()
      assert.equal(await at(".legend-key").count(), 2)
      await snap("editor")
      await viewport(390, 844, "editor-phone")
      await page.setViewportSize({ width: 1280, height: 880 })
      await click("Table")
      await run(
        "SELECT NULL::jsonb AS sql_null, 'null'::jsonb AS literal_null, '" +
          '"null"' +
          "'::json AS string_null"
      )
      await shown("NULL", at(".data"))
      assert.deepEqual(await at(".document-cell").allTextContents(), ["null", '"null"'])
      await run("SELECT * FROM generate_series(1,111)")
      assert.equal(await at(".data tbody tr").count(), 50)
      await click("Next")
      await shown("Page 2")
      await click("Next")
      await shown("Page 3")
      assert.equal(await at(".data tbody tr").count(), 11)
      await click("Previous")
      await shown("Page 2")
      await click("Parameter")
      await label("Parameter value").fill("M8")
      await run("SELECT temp_c FROM telemetry WHERE machine=$1")
      await shown("30", at(".data"))
      await click("Remove parameter")
      const change = async (statement) => {
        await label("Statement").fill(statement)
        await click("Run query")
        await dialog.getByText("Run this change?").waitFor()
      }
      const rowCount = async (table) =>
        Number((await pg.query("SELECT COUNT(*) AS n FROM " + table)).rows[0].n)
      await change("DELETE FROM telemetry")
      await shown("There is no WHERE clause. This affects every row in the table.", dialog)
      await snap("confirm-change")
      await click("Cancel", dialog)
      assert.equal(await rowCount("telemetry"), 4, "a cancelled change must not run")
      await change("CREATE TABLE scratch (id INT PRIMARY KEY, name TEXT)")
      await saved("Run change")
      await shown("CREATE TABLE")
      await change("INSERT INTO scratch VALUES (1,'a'),(2,'b')")
      await saved("Run change")
      await shown("INSERT 0 2")
      await snap("change-applied")
      assert.equal(await rowCount("scratch"), 2)
      await change("INSERT INTO scratch VALUES (1,'again')")
      await click("Run change", dialog)
      await dialog.getByRole("alert").getByText("23505").waitFor()
      await click("Close", dialog)
      await change("DROP TABLE scratch")
      await saved("Run change")
      await run("BEGIN", "SQL", true)
      await run(await fixture("rollup.influxql"), "INFLUXQL")
      await shown("21", at(".data"))
      await shown("24", at(".data"))
      await label("Query language").selectOption("PROMQL")
      await label("Evaluation time").fill("2025-01-01T00:01:00Z")
      await run('readings_temperature{machine="M7"}', "PROMQL")
      await shown("24", at(".data"))
      await click("Active queries")
      await click("Close", dialog)
      await pg.query("SELECT 'from the log' AS origin, $1::int AS n", [7])
      await pg.query("SELECT * FROM missing_table").catch(() => {})
      await follower.influx("SELECT value FROM from_grafana")
      // The run time of a query and the share of each step in it.
      await run("SELECT machine, count(*) AS n FROM telemetry WHERE machine IN ('M7','M8') GROUP BY machine")
      await at(".results-tools .pill")
        .getByText(/ ms$|^[\d.]+ s$/)
        .waitFor()
      await click("Explain")
      await shown("Query plan")
      await shown("Read telemetry", at(".plan"))
      const read = at(".plan tbody tr").filter({ hasText: "Read telemetry" })
      assert.match(await read.locator("td").nth(1).textContent(), /^[\d.]+ (ms|s)$/)
      assert.equal(await read.locator("td").nth(3).textContent(), "4")
      await snap("query-plan")
      await viewport(390, 844, "query-plan-phone")
      await page.setViewportSize({ width: 1440, height: 940 })
      await label("Statement").fill(
        "SELECT * FROM telemetry WHERE machine='M7' AND recorded_at='2025-01-01T00:00:00Z'"
      )
      await click("Explain")
      await at(".plan").getByText("Selected by machine, recorded_at").waitFor()
      await click("Text")
      await at(".plan-text").getByText("read_time=").waitFor()
      await nav("Query log")
      const list = at(".statements tbody tr")
      await list.first().waitFor()
      await label("Find statements").fill("from the LOG")
      await shown("1 statement · keeps the last 1,000")
      await snap("query-log")
      await list.getByRole("button").click()
      await shown("SELECT 'from the log' AS origin, $1::int AS n", dialog)
      await shown("PostgreSQL", dialog)
      await snap("query-log-details")
      await click("Close", dialog)
      await label("Find statements").fill("missing_table")
      await label("State").selectOption("FAILED")
      await shown("1 statement · keeps the last 1,000")
      await list.getByRole("button").click()
      await dialog.getByText("42P01 ·", { exact: false }).waitFor()
      await click("Open in query editor", dialog)
      await at(".code-editor").waitFor()
      assert.equal(await label("Statement").inputValue(), "SELECT * FROM missing_table")
      await nav("Query log")
      await label("Find statements").fill("")
      await label("State").selectOption("")
      await label("Language").selectOption("INFLUXQL")
      await label("Find statements").fill("from_grafana")
      await shown("1 statement · keeps the last 1,000")
      await list.getByRole("button").click()
      await shown("InfluxDB or Prometheus endpoint", dialog)
      await click("Open in query editor", dialog)
      await at(".code-editor").waitFor()
      assert.equal(await label("Query language").inputValue(), "INFLUXQL")
      assert.equal(await label("Statement").inputValue(), "SELECT value FROM from_grafana")
      await nav("Query log")
      await label("Find statements").fill("")
      await label("Language").selectOption("PROMQL")
      await list.first().getByText("PromQL").waitFor()
      await label("Language").selectOption("")
      await label("Order").selectOption("SLOWEST")
      await list.nth(5).waitFor()
      const own = await list.getByRole("button").allTextContents()
      assert(!own.some((text) => text.includes("query_log")), "the page must not fill the log")
      assert.doesNotMatch(await at(".page").innerText(), /\b(false|null|undefined)$/)
      await viewport(390, 844, "query-log-phone")
      await page.setViewportSize({ width: 1440, height: 940 })
      // Every node keeps its own log.
      await pg.query("SELECT 'only here' AS origin")
      await label("Order").selectOption("NEWEST")
      await label("Find statements").fill("only here")
      await shown("1 statement · keeps the last 1,000")
      await label("Node").selectOption(String(leader.id))
      await shown("No statements since the start.")
      await label("Node").selectOption(String(follower.id))
      await label("Find statements").fill("")
      console.info(
        "PASS dashboard, read-only Influx mapping, all query languages, parameters, chart, pagination and exact JSON export"
      )
      await nav("Databases")
      assert.equal(await at(".influx-list").count(), 0, "no Influx databases yet")
      await pg.query("CREATE INFLUX DATABASE plant ON TABLE plant_data")
      await pg.query("CREATE INFLUX DATABASE lab_alias ON DATABASE lab")
      await pg.query(
        "CREATE INFLUX DATABASE plant_ro AS SELECT time, measurement, value FROM plant_data WHERE value > 0"
      )
      await page.reload()
      await nav("Databases")
      const influxNames = at(".influx-list .navrow")
      await influxNames.first().waitFor()
      assert.deepEqual(
        (await influxNames.allInnerTexts()).map((t) => t.split("\n").map((x) => x.trim())),
        [
          ["lab_alias", "Whole database"],
          ["plant", "One table"],
          ["plant_ro", "Read-only query"],
        ]
      )
      await click("plant_ro", at(".influx-list"))
      await at(".table-detail .statement").getByText("WHERE value > 0").waitFor()
      await at(".table-detail").getByText("Read only · Owned by lab").waitFor()
      await snap("influx-database")
      await viewport(390, 844, "influx-database-phone")
      await page.setViewportSize({ width: 1440, height: 940 })
      await click("lab_alias", at(".influx-list"))
      await at(".table-detail").getByText("Each table is a measurement.").waitFor()
      await click("plant", at(".influx-list"))
      await click("plant_data", at(".table-detail"))
      await tab("Measurements")
      const users = at(".table-detail section").filter({ has: page.getByText("Influx databases") })
      await users.locator("tbody tr").first().waitFor()
      assert.equal(await users.locator("tbody tr").count(), 2, "names that use the table")
      await snap("influx-table")
      for (const name of ["plant_ro", "plant", "lab_alias"]) await pg.query("DROP INFLUX DATABASE " + name)
      await pg.query("DROP TABLE plant_data")
      await page.reload()
      await nav("Databases")
      await click("telemetry")
      assert.equal(await at(".influx-list").count(), 0, "dropped names disappear")
      console.info("PASS Influx database names with their targets")
      await click("Create database")
      await label("Database name").fill("console_lab")
      await saved("Create database")
      await shown("Create a relational or time-series table to get started.")
      await click("Create table", at(".title"))
      await label("Table name").fill("docs")
      await click("Add column", dialog)
      await label("Column name").nth(1).fill("doc")
      await page.getByRole("combobox", { name: "Data type" }).nth(1).selectOption("JSONB")
      await click("Add column", dialog)
      await label("Column name").nth(2).fill("weight")
      await page.getByRole("combobox", { name: "Data type" }).nth(2).selectOption("FLOAT64")
      await label("From JSON").nth(2).check()
      await label("Source column").last().fill("doc")
      await label("JSON path").last().fill("$.weight")
      await snap("create")
      await saved("Create table")
      await shown("doc → $.weight")
      await click("Add column")
      await label("Column name").fill("note")
      await saved("Add column")
      await shown("note", at(".table-detail"))
      await click("Drop table")
      await label("Type docs to confirm").fill("wrong")
      await click("Drop table", dialog)
      await dialog.getByRole("alert").waitFor()
      await label("Type docs to confirm").fill("docs")
      await saved("Drop table")
      await click("Create table", at(".title"))
      await label("Table name").fill("observations")
      await page.getByRole("combobox", { name: /Table kind/ }).selectOption("TIME_SERIES")
      await saved("Create table")
      await tab("Structure")
      await shown("Series time")
      await follower.lp("observations,machine=M7 value=42.5 1735689600", "s", "console_lab")
      await click("Query")
      await run("SELECT * FROM observations")
      await shown("42.5", at(".data"))
      // One file per day. More than 100 files open as periods.
      const points = Array.from(
        { length: 120 },
        (_, i) => "daily,machine=M7 value=1 " + (1735689600 + i * 86400)
      )
      await follower.lp(points.join("\n"), "s", "console_lab")
      await follower.persist()
      await nav("Databases")
      await label("Database").selectOption({ label: "console_lab" })
      await click("daily")
      await tab("Storage")
      const folder = at("details.files")
      assert.equal(await folder.getAttribute("open"), null, "files below the chart are collapsed by default")
      await folder.getByText("120 files ·").first().waitFor()
      await folder.locator("summary").click()
      await click("2025", folder)
      await click("2025-02", folder)
      await folder.getByText("28 files · 28 stored rows").waitFor()
      assert.equal(await at(".parquet-files tbody tr").count(), 25)
      const card = await folder.boundingBox()
      const save = await button("Download file", folder).first().boundingBox()
      assert(save.x + save.width <= card.x + card.width, "file actions stay visible")
      await click("Next", folder)
      await folder.getByText("Page 2").waitFor()
      assert.equal(await at(".parquet-files tbody tr").count(), 3)
      await click("All files", folder)
      await click("List files", folder)
      await folder.getByText("Page 1").waitFor()
      // A checkpoint between two pages changes the list, not the position.
      const firstFile = at(".parquet-files .file").first()
      assert.equal(await firstFile.innerText(), "2025-04-30 00:00:00")
      const day = (i) => 1735689600 + i * 86400
      await follower.lp("daily,machine=M7 value=1 " + day(120), "s", "console_lab")
      await follower.persist()
      await click("Next", folder)
      await folder.getByText("Page 2").waitFor()
      await folder.getByText("121 files · 121 stored rows").waitFor()
      assert.equal(await firstFile.innerText(), "2025-04-05 00:00:00")
      // A rejected cursor keeps the page, and reloading stays in the list.
      const reject = (route) => {
        const body = route.request().postDataJSON()
        if (body.operationName !== "TableSegmentGroups" || !body.variables.after) return route.continue()
        body.variables.after = "e30.AAAA"
        return route.continue({ postData: JSON.stringify(body) })
      }
      await page.route("**/graphql", reject)
      await click("Next", folder)
      await folder.getByRole("alert").getByText("invalid or expired cursor").waitFor()
      await folder.getByText("Page 2").waitFor()
      assert.equal(await firstFile.innerText(), "2025-04-05 00:00:00")
      await page.unroute("**/graphql", reject)
      await click("Next", folder)
      await folder.getByText("Page 3").waitFor()
      assert.equal(await folder.getByRole("alert").count(), 0)
      await page.route("**/graphql", reject)
      await click("Next", folder)
      await folder.getByRole("alert").waitFor()
      await page.unroute("**/graphql", reject)
      await click("Reload files", folder)
      await folder.getByText("Page 1").waitFor()
      assert.equal(await firstFile.innerText(), "2025-05-01 00:00:00")
      console.info("PASS Parquet file pages across a checkpoint and a rejected cursor")
      await label("Count rows").selectOption("MONTH")
      await shown("2025-05 UTC")
      await at(".bars svg").press("Enter")
      await folder.getByText("1 file · 1 stored rows").waitFor()
      await snap("files")
      // Each checkpoint writes one file with two complete series.
      const wide = Array.from(
        { length: 65536 },
        (_, i) => `grouped,machine=M${i >> 14} value=1 ${1735689600 + (i & 16383)}`
      )
      for (let i = 0; i < wide.length; i += 8192) {
        await follower.lp(wide.slice(i, i + 8192).join("\n"), "s", "console_lab")
        if (i + 8192 === wide.length / 2) await follower.persist()
      }
      await follower.persist()
      await nav("Overview")
      await nav("Databases")
      await label("Database").selectOption({ label: "console_lab" })
      await click("grouped")
      await folder.getByText("2 files ·").first().waitFor()
      await folder.locator("summary").click()
      const group = folder.locator(".button.group")
      await group.waitFor()
      assert.equal(await at(".parquet-files tbody tr").count(), 1)
      assert.match(await at(".parquet-files tbody tr").innerText(), /\s2\s+65,536\s.*Checkpoint/s)
      await group.click()
      await at(".parquet-files .member .file").nth(1).waitFor()
      assert.equal(await group.getAttribute("aria-expanded"), "true")
      assert.equal(await button("Download file", folder).count(), 2)
      await snap("file-group")
      assert.match(await at(".table-detail .card h2").last().innerText(), /^Parquet files$/)
      // A long table list grows with the details instead of ending at the window.
      const heights = await page.evaluate(() => {
        const list = document.querySelector(".table-list")
        const added = Array.from({ length: 80 }, () => list.lastElementChild.cloneNode(true))
        list.append(...added)
        const height = (s) => document.querySelector(s).getBoundingClientRect().height
        const result = [height(".explorer"), height(".table-detail"), window.innerHeight - 200]
        added.forEach((item) => item.remove())
        return result
      })
      assert(heights[1] > heights[2], "details are taller than the window")
      assert(Math.abs(heights[0] - heights[1]) <= 1, "table list height " + heights)
      await group.click()
      assert.equal(await at(".parquet-files .member:visible").count(), 0)
      console.info("PASS Parquet files with the same time range as one group")
      await nav("Settings")
      await label("Configuration scope").selectOption(String(follower.id))
      await label("Compaction workers").fill("0")
      await click("Review changes")
      await shown("Enter a whole number in the permitted range for every setting.")
      await label("Compaction workers").fill("3")
      await click("Review changes")
      await shown("These settings take effect immediately.")
      await saved("Apply changes")
      await shown("3", at(".config-table"))
      await snap("settings")
      await nav("Overview")
      await at(".activity").waitFor()
      const old = (await leader.status()).term
      await leader.kill()
      const next = await lab.ready(lab.live(), old + 1)
      await click("Refresh data")
      await shown("Leader · Node " + next.id)
      await shown("2 / 3")
      await leader.start()
      await lab.ready()
      await click("Refresh data")
      await shown("3 / 3")
      for (const k of [
        "Dashboard",
        "NodeHistory",
        "ExploreDatabase",
        "InspectTable",
        "TableSegments",
        "TableSegmentGroups",
        "SegmentPeriods",
        "SegmentLayout",
        "RowsOverTime",
        "ExportRange",
        "ExportStatus",
        "NewTable",
        "NewDatabase",
        "ExtendTable",
        "PublishMeasurement",
        "RemoveMeasurement",
        "RemoveTable",
        "Execute",
        "RunStatement",
        "Poll",
        "Results",
        "RunningQueries",
        "Configuration",
        "PreviewConfiguration",
        "SaveConfiguration",
      ])
        assert(seen.has(k), k)
      assert.deepEqual(errors, [])
      assert.deepEqual(external, [])
      console.info(
        "PASS schema changes, JSON projection, native measurement, form validation, node settings, leader election and rejoin in Chromium",
        browser.version()
      )
    } catch (e) {
      await snap("failure").catch(() => {})
      console.error((await at("body").innerText()).slice(-900), errors)
      throw e
    } finally {
      await page.close()
    }
  })
} finally {
  await browser.close()
}

// A fresh database for the complete two-tree journey, separate from the
// existing console fixture. Also runnable alone via npm run test:graph-ui.
await import("./graph-ui.mjs")

// The database selector and the address. Runnable alone with node database-ui.mjs.
await import("./database-ui.mjs")

// Combining files has its own node too. Runnable alone with node compact-ui.mjs.
await import("./compact-ui.mjs")
