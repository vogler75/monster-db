// Browser journey against the embedded console, with real GraphQL and SQL jobs.
import assert from "node:assert/strict"
import { mkdir } from "node:fs/promises"
import { join } from "node:path"
import { launchGraphBrowser } from "./graph-browser.mjs"
import { provisionTLS } from "./lab-tls.mjs"
import { secret, digest } from "./mcp-client.mjs"
import { Lab, root, until } from "./lab.mjs"
import { checkDrawing } from "./graph-drawing.mjs"
import { read, script, setup, minute, asOf, cutoff, fixture } from "./graph-lab.mjs"

const browser = await launchGraphBrowser()
const lab = await Lab.create({ size: 1, controls: false })
const shots = join(root, ".local", "screens")
await mkdir(shots, { recursive: true })
const problems = []
const page = await browser.newPage({ viewport: { width: 1512, height: 1040 } })
// Requests that a test aborts itself end with ERR_FAILED. Chrome can ask for the icon of a page
// that has just been left for about:blank.
const expected = /net::ERR_FAILED$|brand\.svg' from origin 'null'/
function watch(p) {
  p.setDefaultTimeout(7500)
  p.on("pageerror", (e) => problems.push(e.message))
  p.on("console", (m) => {
    if (m.type() === "error" && !expected.test(m.text())) problems.push(m.text())
  })
}
watch(page)
const button = (name, base = page) => base.getByRole("button", { name, exact: true })
const label = (name, base = page) => base.getByLabel(name, { exact: true })
const click = (name, base) => button(name, base).click()
const modal = page.getByRole("dialog")
const shot = async (name, fullPage = true) => {
  if (fullPage) {
    await page.evaluate(() => window.scrollTo(0, 0))
    await page.locator("#toast > *").first().waitFor({ state: "hidden" })
  }
  await page.screenshot({ path: shot.path(name), fullPage, animations: "disabled" })
}
shot.path = (name) => join(shots, "graph-" + name + ".png")
const firstDay = "2026-01-01T00:00:00Z"
const inspect = () => page.locator(".graph-heading h2")
const current = () => page.locator(".graph-details")
const graph = (name) => label("Property graph").selectOption(name)
const node = (name) =>
  page
    .locator(".graph-entry")
    .filter({ has: page.getByText(name, { exact: true }) })
    .first()
const pick = async (name) => {
  await node(name).click()
  await current().getByRole("heading", { name, exact: true }).waitFor()
}
async function preview(d = modal) {
  await click("Preview changes", d)
  await d.getByText("Validated", { exact: true }).waitFor()
}
async function apply(d = modal, danger = false) {
  await click(danger ? "Confirm change" : "Apply changes", d)
  await d.waitFor({ state: "hidden" })
  await page.locator(".graph-heading").waitFor()
}
async function create(name, kind) {
  await click("New graph")
  await label("Template", modal).selectOption(kind)
  await label("Effective at UTC", modal).fill(firstDay)
  await preview()
  assert.match(await modal.locator(".graph-code").innerText(), /CREATE PROPERTY GRAPH/)
  await shot("wizard", false)
  await apply()
  await page.waitForFunction(
    (value) => document.querySelector('[aria-label="Property graph"]')?.value === value,
    name
  )
}
try {
  const server = await lab.start()
  const pg = await server.pg()
  await script(pg, "sources")
  const url = server.admin + "/ui/#graphs"
  await page.goto(url)
  await create("home", "locations")
  await pick("Living Room")
  await click("Attach", current())
  await label("Attach from", modal).selectOption("sources")
  await modal.getByRole("button", { name: /^climate/ }).click()
  await label("Device ID", modal).fill("D1")
  await label("Tag device", modal).fill("D1")
  for (const [field, id, unit] of [
    ["temperature", "t1", "°C"],
    ["humidity", "h1", "%"],
  ]) {
    await label("Use " + field, modal).check()
    await label("Signal ID for " + field, modal).fill(id)
    await label("Unit for " + field, modal).fill(unit)
    await label("Quantity for " + field, modal).fill(field)
  }
  await click("Check binding", modal)
  await modal
    .getByText(/Matching series/)
    .first()
    .waitFor()
  await click("Preview samples", modal)
  await modal.locator(".graph-validation table").first().waitFor()
  await preview()
  await apply()
  const remaining = (await fixture("signals")).slice(2)
  const home = (await read(server, "GraphNodes", { graphId: "home", asOf })).items
  assert(home.some((item) => item.signalId === "t1"))
  const get = async (name) =>
    (await server.data('query { graph(databaseId:"db-lab", graphId:"' + name + '"){revision} }')).graph
  const rest = await read(server, "ApplyGraph", {
    graphId: "home",
    requestId: "attach-other",
    expectedRevision: (await get("home")).revision,
    effectiveAt: firstDay,
    signals: remaining,
    measurements: [
      { parent: "living-room", id: "lp", signalId: "p3" },
      { parent: "kitchen", id: "kt", signalId: "t2" },
      { parent: "bedroom", id: "bt", signalId: "t4" },
    ],
  })
  assert.equal(rest.state, "APPLIED", JSON.stringify(rest))
  await create("functions", "groups")
  await pick("Temperature-Sensors")
  await click("Attach", current())
  for (const name of ["D1 temperature", "D2 temperature", "D4 temperature"]) await label(name, modal).check()
  await preview()
  await apply()
  await current().getByText("D1 temperature", { exact: true }).waitFor()
  await current().getByText("D1 temperature", { exact: true }).click()
  await click("Memberships", current())
  await current()
    .getByRole("button", { name: /home .*House .*Living Room/ })
    .waitFor()
  await graph("home")
  await pick("Living Room")
  await click("Add to query", current())
  await pick("Living Room")
  await current().getByText("D1 temperature", { exact: true }).click()
  await click("Move", current())
  await label("Effective at UTC", modal).fill(cutoff)
  await label("New parent ID", modal).fill("kitchen")
  await modal.getByRole("checkbox", { name: /D1 humidity/ }).check()
  await preview()
  assert.equal(await modal.locator(".graph-review tr").filter({ hasText: "Move" }).count(), 2)
  await apply()
  await label("As of UTC").fill(asOf)
  await click("Apply")
  await current().getByRole("button", { name: "Living Room", exact: true }).waitFor()
  if (await button("Collapse Living Room").count()) await click("Collapse Living Room")
  await button("Expand Living Room").waitFor()
  await button("Expand Living Room").focus()
  await page.keyboard.press("ArrowRight")
  await button("Collapse Living Room").waitFor()
  await pick("Living Room")
  await current().getByText("D1 temperature", { exact: true }).waitFor()
  await shot("tree")
  await click("Network")
  await page.locator(".graph-node").first().waitFor()
  await shot("network")
  await graph("functions")
  await pick("Temperature-Sensors")
  await click("Add to query", current())
  await click("Configure Living Room")
  await label("Query direction", modal).selectOption("OUT")
  await label("Query edge kinds", modal).fill("CONTAINS")
  await label("Query depth", modal).fill("2")
  await click("Update group", modal)
  await page
    .locator(".graph-chip")
    .getByText(/OUT .*2 hops .*CONTAINS/)
    .waitFor()
  await label("Window start UTC").fill(minute.start)
  await label("Window end UTC").fill(minute.end)
  await label("Aggregate").selectOption("AVG")
  await click("Resolve")
  await click("Run query")
  await page.locator(".graph-plot .chart").waitFor()
  await shot("query")
  await click("Table", page.locator(".graph-results"))
  const result = await page.locator(".graph-plot tbody tr").first().locator("td").allTextContents()
  assert.deepEqual(result.slice(4), ["1", "20"])
  await click("Open SQL")
  const sql = await label("Statement").inputValue()
  assert.equal(sql.match(/GRAPH_TABLE/g).length, 2)
  assert.equal(await label("Parameter value").count(), 4)
  assert.equal(await label("Parameter type").last().inputValue(), "TIMESTAMP_NS")
  await click("Run query")
  await page.locator(".results .data").waitFor()
  assert.match(await page.locator(".results .data").innerText(), /20/)
  await page.goBack()
  await page.locator(".graph-chip").first().waitFor()
  assert.equal(await page.locator(".graph-chip").count(), 2)
  await label("Membership").selectOption("frozen")
  await click("Resolve")
  await click("Run query")
  await page.locator(".graph-plot .chart").waitFor()
  await click("Table", page.locator(".graph-results"))
  const frozen = await page.locator(".graph-plot tbody tr").first().locator("td").allTextContents()
  assert.deepEqual(frozen.slice(4), ["2", "21"])
  await label("Membership").selectOption("sample")
  assert.equal(await page.locator(".graph-results").count(), 0)
  await label("Window start UTC").fill("2026-01-01T11:00:00Z")
  await label("Window end UTC").fill(minute.start)
  await click("Resolve")
  await click("Run query")
  await page.getByText("No data in this window · 1 loaded signal").click()
  await page.getByText("NO_DATA", { exact: true }).waitFor()
  await page.setViewportSize({ width: 390, height: 844 })
  await shot("mobile")
  assert.equal(
    await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth),
    true,
    "mobile page overflow"
  )
  await page.setViewportSize({ width: 1512, height: 1040 })
  console.info(
    "PASS managed wizard, source and field picker, shared paths, keyboard, network, atomic move, chart, editor replay and mobile"
  )
  await page.goto(url)
  await graph("home")
  await pick("Living Room")
  await current().getByText("D1 temperature", { exact: true }).click()
  await click("History", current())
  await current()
    .getByText(/2026-01-01T12:00:30Z/)
    .first()
    .waitFor()
  await click("Rebind", current())
  await label("Attach from", modal).selectOption("unbind")
  await label("Binding to close", modal).selectOption({ index: 1 })
  await label("Effective at UTC", modal).fill(cutoff)
  await preview()
  assert.match(await modal.innerText(), /functions/)
  await apply(modal, true)
  const status = async (instant) =>
    (
      await read(server, "ResolveGraph", {
        selectors: [{ graphId: "home", nodeId: "signal:t1" }],
        asOf: instant,
      })
    ).items[0].status
  assert.equal(await status(asOf), "BOUND")
  assert.equal(await status(cutoff), "UNBOUND")
  await label("As of UTC").fill(asOf)
  await click("Apply")
  await graph("functions")
  await pick("Temperature-Sensors")
  const other = await browser.newPage()
  watch(other)
  await other.goto(url)
  await label("Property graph", other).selectOption("functions")
  await other.getByRole("heading", { name: "Sensor groups", exact: true }).waitFor()
  await click("Edit name", other.locator(".graph-details"))
  const conflict = other.getByRole("dialog")
  await label("Name", conflict).fill("Competing name")
  await preview(conflict)
  await current().getByText("D1 temperature", { exact: true }).click()
  await click("Unlink", current())
  await label("Effective at UTC", modal).fill(asOf)
  await preview()
  await apply(modal, true)
  await click("Apply changes", conflict)
  await conflict.getByText(/REVISION_CONFLICT/).waitFor()
  await click("Reload graph", conflict)
  await other.close()
  assert.equal((await read(server, "Memberships", { signalId: "t1", asOf })).totalCount, 1)
  await click("Add node", current())
  await label("Name", modal).fill("<b>test</b>")
  await label("Node ID", modal).fill("groups")
  await click("Preview changes", modal)
  await modal.getByText(/duplicate node/).waitFor()
  await click("Cancel", modal)
  await page.getByRole("link", { name: "Databases", exact: true }).click()
  await button("Used in graphs").first().waitFor()
  await page.getByRole("link", { name: "Graphs", exact: true }).click()
  await script(pg, "plant")
  await script(pg, "plant-data")
  await pg.query("DROP PROPERTY GRAPH plant")
  await create("plant", "plant")
  await click("Add node", current())
  await label("Node ID", modal).fill("safe")
  await label("Name", modal).fill("<b>test</b>")
  await label("Node properties", modal).fill('{"note":"<img src=x onerror=alert(1)>"}')
  await preview()
  await apply()
  await current().getByRole("heading", { name: "<b>test</b>", exact: true }).waitFor()
  await click("History", current())
  await current()
    .getByText(/<img src=x/)
    .waitFor()
  assert.equal(await current().locator("b,img").count(), 0)
  await click("Link", current())
  await label("Destination node ID", modal).fill("T1")
  await label("Link properties", modal).fill('{"voltage":230}')
  await preview()
  await apply()
  const plant = (await read(server, "GraphNodes", { graphId: "plant", asOf })).items
  assert(plant.some((m) => m.nodeId === "T1" && m.parents.some((l) => l.from === "safe")))
  await click("New graph")
  await label("Graph name", modal).fill("Mapped plant")
  await label("Graph model", modal).selectOption("MAPPED")
  await label("Vertex table", modal).waitFor()
  await page.waitForFunction(() =>
    document.querySelector('[aria-label="Property graph SQL"]')?.value.includes('SOURCE KEY ("src")')
  )
  const ddl = label("Property graph SQL", modal)
  assert.match(await ddl.inputValue(), /EDGE TABLES \("links"/)
  await preview()
  await apply()
  await page.waitForFunction(
    () => document.querySelector('[aria-label="Property graph"]')?.value === "Mapped plant"
  )
  await label("As of UTC").fill("2026-12-24T12:00:00Z")
  await click("Apply")
  await page.locator(".graph-node").first().waitFor()
  assert.equal(await button("Edit name", current()).count(), 0)
  await click("Inspect definition")
  await modal.getByText(/Edit the underlying SQL tables/).waitFor()
  await click("Drop graph", modal)
  await preview()
  await apply(modal, true)
  assert.equal(Number((await pg.query("SELECT count(*) AS n FROM links")).rows[0].n), 3)
  console.info(
    "PASS managed network, safe metadata rendering, cycle, SQL mapping, preview and projection-only drop"
  )
  // A large gateway cannot inline an unbounded list of parents. Pick
  // a particular incoming relationship from the second Links page.
  const inputs = Array.from({ length: 52 }, (_, i) => "plc-" + String(i).padStart(2, "0"))
  const station = await read(server, "ApplyGraph", {
    requestId: "gateway-ui",
    graph: "station",
    createIfMissing: true,
    expectedRevision: "ABSENT",
    mode: "NETWORK",
    root: "hub",
    edgeKind: "REPORTS_TO",
    effectiveAt: firstDay,
    nodes: [{ id: "hub", name: "Gateway" }, ...inputs.map((id) => ({ id, name: id }))],
    edges: inputs.map((from) => ({ id: "report-" + from, from, to: "hub" })),
  })
  assert.equal(station.state, "APPLIED", JSON.stringify(station.issues))
  const inbound = async (when) =>
    read(server, "GraphLinks", { graphId: "station", nodeId: "hub", asOf: when, direction: "IN", first: 100 })
  const hub = (await read(server, "GraphNodes", { graphId: "station", search: "Gateway", asOf })).items[0]
  assert.equal(hub.parentCount, 52)
  assert.equal(hub.parents.length, 16)
  await page.goto("about:blank")
  await page.goto(url + "?" + new URLSearchParams({ graph: "station", node: "hub", asOf }))
  await click("Choose incoming link", current())
  await click("More links", current())
  await click("Unlink here", current().locator(".graph-link").filter({ hasText: "report-plc-51" }))
  await label("Effective at UTC", modal).fill(cutoff)
  await preview()
  await apply(modal, true)
  const prior = await inbound(asOf),
    now = await inbound(cutoff)
  assert.equal(prior.totalCount, 52)
  assert.equal(now.totalCount, 51)
  assert(!now.items.some((l) => l.id === "report-plc-51"))
  assert(now.items.some((l) => l.id === "report-plc-50"))
  // The drawing starts at one of the inputs. Its neighbor has more incoming links than a node lists.
  await page.goto("about:blank")
  await page.goto(url + "?" + new URLSearchParams({ graph: "station", node: "plc-03", asOf }))
  await current().getByRole("heading", { name: "plc-03", exact: true }).waitFor()
  await click("Show in network", current())
  await page.waitForFunction(() => document.querySelectorAll(".graph-node").length === 2)
  assert.equal(await page.locator(".graph-wire").count(), 1)
  await click("Traversal filters")
  await label("Direction").selectOption("IN")
  await click("Update")
  await page.waitForFunction(() => document.querySelectorAll(".graph-wire").length === 52)
  console.info("PASS paged incoming gateway links, targeted unlink on page two and historical coverage")
  // Match decimal relations by precision and scale, even when the SQL family
  // is the same. Values that would be rounded must remain readable as text.
  await pg.query(
    "CREATE TIMESERIES TABLE precise (time TIMESTAMPTZ NOT NULL, machine TEXT NOT NULL, counter UINT64, price DECIMAL(26,4), rate DECIMAL(12,2), running BOOLEAN, event_name TEXT) TIME time TAGS(machine)"
  )
  await pg.query(
    "INSERT INTO precise VALUES ('2026-01-01T12:00:29Z','D1',18446744073709551614,'9007199254740993.1250','12.50',true,'Opened')"
  )
  const precision = await read(server, "ApplyGraph", {
    requestId: "precision-ui",
    graph: "precision",
    createIfMissing: true,
    expectedRevision: "ABSENT",
    mode: "TREE",
    root: "p",
    effectiveAt: firstDay,
    nodes: [{ id: "p", name: "Control" }],
    measurements: ["counter", "price", "rate", "running", "event_name"].map((field) => ({
      parent: "p",
      id: "attach-" + field,
      kind: field === "event_name" ? "EVENT" : "READING",
      newSignal: {
        id: field,
        name: field,
        binding: {
          source: "precise",
          field,
          deviceId: "D1",
          tags: [{ name: "machine", value: "D1" }],
        },
      },
    })),
  })
  assert.equal(precision.state, "APPLIED", JSON.stringify(precision.issues))
  await page.goto("about:blank")
  await page.goto(url + "?" + new URLSearchParams({ graph: "precision", node: "p", asOf, ...minute }))
  await current().getByRole("heading", { name: "Control", exact: true }).waitFor()
  await click("Add to query", current())
  await label("Aggregate").selectOption("RAW")
  await click("Resolve")
  const selection = label("Query output")
  for (const [type, value] of [
    ["UINT64", "18446744073709551614"],
    ["DECIMAL(26, 4)", "9007199254740993.1250"],
    ["BOOLEAN", "true"],
    ["TEXT", "Opened"],
  ]) {
    await selection.selectOption({ label: type + " · RAW" })
    await click("Run query")
    const grid = page.locator(".graph-plot tbody")
    await grid.getByText(value, { exact: true }).waitFor()
    assert.equal(await button("Chart", page.locator(".graph-results")).isDisabled(), true)
    assert.equal(await page.locator(".graph-availability details").count(), 0)
  }
  await selection.selectOption({ label: "DECIMAL(12, 2) · RAW" })
  await click("Run query")
  await page.locator(".graph-plot .chart").waitFor()
  assert.equal(await page.locator(".graph-availability details").count(), 0)
  await selection.selectOption({ label: "Inventory" })
  await click("Run query")
  await page.locator(".graph-plot tbody tr").first().waitFor()
  assert.equal(await page.locator(".graph-plot tbody tr").count(), 5)
  await click("Configure Control")
  const edgeFilter = label("Query edge kinds", modal)
  assert.equal(await edgeFilter.getAttribute("placeholder"), "All edge kinds")
  await edgeFilter.fill("EVENT")
  await click("Update group", modal)
  await click("Resolve")
  await selection.selectOption({ label: "Inventory" })
  await click("Run query")
  await page.locator(".graph-plot tbody").getByText("event_name", { exact: true }).first().waitFor()
  assert.equal(await page.locator(".graph-plot tbody tr").count(), 1)
  await checkDrawing({ browser, page, server, watch, shot })
  console.info("PASS mixed-kind tree includes all five channels by default and only one with EVENT")
  console.info("PASS typed inventory, text and Boolean events, distinct decimals and exact integer display")
  await pg.end()
  // Reopen the same durable data on a TLS node with a real reader grant.
  // Keep the credential inside this disposable Playwright context.
  await page.goto("about:blank")
  await lab.stop()
  const token = secret()
  await provisionTLS(lab)
  server.config.profile = "secure-standalone"
  server.config.accounts = [
    { id: "root", role: "admin", token_hash: digest(secret()), databases: [] },
    { id: "viewer", role: "reader", token_hash: digest(token), databases: ["lab"] },
  ]
  await server.start()
  const secure = server.admin.replace("http://", "https://")
  const viewer = await browser.newPage({
    ignoreHTTPSErrors: true,
    extraHTTPHeaders: { Authorization: "Bearer " + token },
  })
  watch(viewer)
  try {
    await Promise.race([
      until(
        async () => {
          // The console answers earlier, while the data still loads.
          const r = await viewer.request.get(secure + "/ui/startup.json", { timeout: 1000 })
          return r.status() === 404
        },
        20000,
        "secured dashboard startup",
        100
      ),
      server.done.then((r) => {
        throw Error("secure reader node exited " + JSON.stringify(r))
      }),
    ])
    await viewer.goto(
      secure + "/ui/#graphs?" + new URLSearchParams({ graph: "home", node: "living-room", asOf, ...minute })
    )
    await viewer
      .locator(".graph-details")
      .getByRole("heading", { name: "Living Room", exact: true })
      .waitFor()
    assert.equal(await label("As of UTC", viewer).inputValue(), asOf)
    await click("Add to query", viewer.locator(".graph-details"))
    assert.equal(await label("Window start UTC", viewer).inputValue(), minute.start)
    assert.equal(await label("Window end UTC", viewer).inputValue(), minute.end)
    await click("Resolve", viewer)
    await button("Run query", viewer).waitFor()
    for (const action of [
      "New graph",
      "Edit name",
      "Add node",
      "Move",
      "Attach",
      "Rebind",
      "Unlink",
      "Retire",
    ])
      assert.equal(await button(action, viewer).count(), 0, action)
    const forbidden = await viewer.request.post(secure + "/graphql", {
      data: {
        query: "mutation($input:GraphEdits!){applyGraphEdits(input:$input){state}}",
        variables: {
          input: {
            databaseId: "db-lab",
            requestId: "forbidden",
            graphId: "home",
            expectedRevision: "1",
            unlinks: ["lp"],
          },
        },
      },
    })
    const rejection = await forbidden.json()
    assert(
      rejection.errors?.some((e) => /forbidden|permission|authorized|denied/i.test(e.message)),
      JSON.stringify(rejection)
    )
    console.info(
      "PASS secure reader after restart, shared time links, inventory, hidden edit controls and forbidden GraphQL write"
    )
  } finally {
    await viewer.close()
  }
  await lab.stop()
  const pair = await Lab.create({
    size: 2,
    controls: false,
    settings: { profile: "local-pair", pair: { ack_timeout_ms: 1500 } },
  })
  try {
    const [a, b] = pair.nodes
    await a.start(true)
    await until(async () => (await a.status()).applied_index > 0)
    await b.start()
    const sync = async () =>
      until(
        async () => {
          const [x, y] = await Promise.all(
            pair.nodes.map((n) =>
              n.data("{redundancy { state role localAppliedIndex }}").then((s) => s.redundancy)
            )
          )
          return (
            x.state === "IN_SYNC" &&
            y.state === "IN_SYNC" &&
            y.role === "PASSIVE" &&
            x.localAppliedIndex === y.localAppliedIndex
          )
        },
        30000,
        "passive catch-up",
        150
      )
    await sync()
    await (await setup(a)).end()
    await sync()
    await a.kill()
    await page.goto(b.admin + "/ui/#graphs?graph=home")
    await page.getByText(/Passive node .*Editing is unavailable/).waitFor()
    await pick("Living Room")
    await current().getByText("D1 temperature", { exact: true }).waitFor()
    for (const action of ["New graph", "Edit name", "Add node", "Move", "Attach", "Unlink", "Retire"])
      assert.equal(await button(action).count(), 0, action)
    await click("Add to query", current())
    await page.locator(".graph-chip").first().waitFor()
    await shot("passive")
    await page.goto("about:blank")
    console.info("PASS disconnected passive console reads, stale-data warning and no editing actions")
  } finally {
    await pair.close()
  }
  assert.deepEqual(problems, [])
  console.info("PASS binding history, unlink, two-tab conflict and invalid inputs")
} catch (e) {
  await shot("error", false).catch(() => {})
  console.error(
    "Browser diagnostics",
    problems,
    await page
      .locator("body")
      .innerText()
      .then((s) => s.slice(-1250))
      .catch(() => "?")
  )
  throw e
} finally {
  await browser.close()
  await lab.close()
}
