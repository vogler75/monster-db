// The network drawing in the browser: layout, zoom, movement, paging and full screen.
import assert from "node:assert/strict"
import { asOf, read } from "./graph-lab.mjs"

const day = "2026-01-01T00:00:00Z"
const evil = "<img src=x onerror=alert(1)> \u202e\"'<b>Pump</b> with a very long name"
// A ring with several parents, parallel, opposite and self-links, and enough nodes for two pages.
async function seed(server) {
  const nodes = [
    { id: "hub", name: "Substation", kind: "SITE" },
    { id: "a", name: "Feeder A", kind: "FEEDER" },
    { id: "b", name: "Breaker B", kind: "BREAKER" },
    { id: "c", name: "Bus C", kind: "BUS" },
    { id: "evil", name: evil, kind: "<i>PUMP</i>" },
  ]
  const edges = []
  const link = (from, to, kind = "SUPPLIES") => edges.push({ id: "l" + edges.length, from, to, kind })
  for (const [from, to, kind] of [
    ["hub", "a"],
    ["hub", "c"],
    ["a", "b"],
    ["a", "b", "MONITORS"],
    ["b", "a", "REPORTS_TO"],
    ["b", "c"],
    ["c", "a"],
    ["c", "c", "CONTROLS"],
    ["hub", "evil"],
  ])
    link(from, to, kind)
  for (let i = 0; i < 295; i++) {
    const id = "m" + String(i).padStart(3, "0")
    nodes.push({ id, name: "Meter " + i, kind: "METER" })
    link(["a", "b", "c"][i % 3], id)
    // Both ends of some of these links are in different pages.
    if (i % 10 === 9) link(id, "m" + String((i * 7) % 290).padStart(3, "0"), "MONITORS")
  }
  const result = await read(server, "ApplyGraph", {
    requestId: "drawing",
    graph: "ring",
    createIfMissing: true,
    expectedRevision: "ABSENT",
    mode: "NETWORK",
    root: "hub",
    edgeKind: "SUPPLIES",
    effectiveAt: day,
    nodes,
    edges,
  })
  assert.equal(result.state, "APPLIED", JSON.stringify(result.issues))
  return { nodes, edges }
}
// One node with more neighbors than the drawing takes, one whose neighbors are linked too
// densely for large pages, and one with more incoming links than a node lists.
async function seedWide(server) {
  const nodes = ["r", "wide", "x", "sink"].map((id) => ({ id, name: id, kind: "GROUP" }))
  const edges = []
  const link = (from, to) => edges.push({ id: "l" + edges.length, from, to, kind: "SUPPLIES" })
  const add = (from, prefix, count) => {
    for (let i = 0; i < count; i++) {
      nodes.push({ id: prefix + i, name: prefix + i, kind: "METER" })
      link(from, prefix + i)
    }
  }
  for (const id of ["wide", "x"]) link("r", id)
  add("r", "p", 20)
  for (let i = 0; i < 20; i++) link("p" + i, "sink")
  add("wide", "w", 1400)
  add("x", "d", 420)
  for (let i = 0; i < 420; i++) for (let j = 1; j <= 20; j++) link("d" + i, "d" + ((i + j * 7) % 420))
  let revision = "ABSENT"
  const send = async (body) => {
    const result = await read(server, "ApplyGraph", {
      requestId: "wide-" + revision,
      expectedRevision: revision,
      effectiveAt: day,
      ...body,
    })
    assert.equal(result.state, "APPLIED", JSON.stringify(result.issues))
    revision = result.graph.revision
  }
  await send({
    graph: "wide",
    createIfMissing: true,
    mode: "NETWORK",
    root: "r",
    edgeKind: "SUPPLIES",
    nodes,
  })
  for (let i = 0; i < edges.length; i += 2000)
    await send({ graphId: "wide", edges: edges.slice(i, i + 2000) })
  return edges
}
const transform = (text) => {
  const [x, y, k] = text.match(/-?[\d.]+(?:e-?\d+)?/g).map(Number)
  return { x, y, k }
}
const near = (a, b, by = 1.5) => Math.abs(a - b) <= by

export async function checkDrawing({ browser, page, server, watch, shot }) {
  const graph = await seed(server)
  const button = (name, base = page) => base.getByRole("button", { name, exact: true })
  const label = (name) => page.getByLabel(name, { exact: true })
  const canvas = page.locator(".graph-canvas")
  const details = page.locator(".graph-details")
  const node = (name, base = page) => base.locator(".graph-node").and(base.getByLabel(name, { exact: true }))
  const count = () => page.locator(".graph-node").count()
  const wires = () => page.locator(".graph-wire").count()
  const shown = () => page.locator(".graph-shown").innerText()
  const view = async (base = page) =>
    transform(await base.locator(".graph-scene[transform]").getAttribute("transform"))
  // An animation is over when the drawing stays where it is.
  const settled = async (base = page) => {
    let before
    for (;;) {
      const now = await view(base)
      if (before && now.x === before.x && now.y === before.y && now.k === before.k) return now
      before = now
      await base.waitForTimeout(70)
    }
  }
  const places = () =>
    page
      .locator(".graph-node")
      .evaluateAll((all) =>
        Object.fromEntries(all.map((e) => [e.getAttribute("aria-label"), e.getAttribute("transform")]))
      )
  const kept = (before, after, except) => {
    for (const [name, place] of Object.entries(before))
      if (name !== except) assert.equal(after[name], place, name + " moved")
  }
  const named = async () =>
    new Set(
      (
        await page.locator(".graph-node").evaluateAll((all) => all.map((e) => e.getAttribute("aria-label")))
      ).map((text) => text.replace(/, [^,]*$/, ""))
    )
  const open = async (params = {}, base = page) => {
    await base.goto("about:blank")
    await base.goto(
      server.admin + "/ui/#graphs?" + new URLSearchParams({ db: "lab", graph: "ring", asOf, ...params })
    )
    await base.locator(".graph-node").first().waitFor()
    return settled(base)
  }

  await open()
  assert.equal(await count(), 250)
  const first = await places()
  // A network, not columns.
  assert(new Set(Object.values(first).map((t) => transform(t + " 1").x)).size > 100)
  await open()
  assert.deepEqual(await places(), first, "the same graph must look the same")
  assert.match(await shown(), new RegExp("250 of 300 nodes · \\d+ of " + graph.edges.length + " links"))
  assert.match(await shown(), /50 more nodes match the filters/)
  await button("More").click()
  await page.waitForFunction(() => document.querySelectorAll(".graph-node").length === 300)
  kept(first, await places())
  assert.equal(await wires(), graph.edges.length, "links between two pages are missing")
  assert.equal(await button("More").count(), 0)
  await shot("drawing-network")

  // Zoom with the buttons, the keyboard and the wheel
  let before = await settled()
  await button("Zoom in").click()
  let now = await settled()
  assert(near(now.k / before.k, 1.4, 0.01))
  await button("Zoom out").click()
  assert(near((await settled()).k, before.k, 0.001))
  await canvas.focus()
  await page.keyboard.press("+")
  assert((await settled()).k > before.k)
  await page.keyboard.press("-")
  await page.keyboard.press("ArrowRight")
  now = await settled()
  assert(now.x < before.x - 20 && near(now.y, before.y))
  await page.keyboard.press("0")
  before = await settled()
  await page.evaluate(() => scrollTo(0, 0))
  const box = await canvas.boundingBox()
  const spot = [box.x + 200, box.y + 150]
  await page.mouse.move(...spot)
  const scroll = () => page.evaluate(() => scrollY)
  const top = await scroll()
  await page.mouse.wheel(0, 120)
  await page.waitForFunction((y) => scrollY > y, top)
  assert.deepEqual(await view(), before, "the wheel alone must scroll the page")
  await page.mouse.wheel(0, -500)
  await page.waitForFunction(() => scrollY === 0)
  await page.keyboard.down("Control")
  await page.mouse.wheel(0, -60)
  await page.keyboard.up("Control")
  now = await settled()
  assert(now.k > before.k * 1.2)
  const world = (v, i) => (spot[i] - [box.x, box.y][i] - [v.x, v.y][i]) / v.k
  assert(
    near(world(now, 0), world(before, 0)) && near(world(now, 1), world(before, 1)),
    "zoom at the pointer"
  )
  assert.equal(await scroll(), 0)
  await button("Fit").click()
  assert(near((await settled()).k, before.k, 0.001))

  // Selection keeps the view and the layout
  const all = await places()
  await node("Bus C, Bus").click()
  await details.getByRole("heading", { name: "Bus C", exact: true }).waitFor()
  assert(near((await settled()).k, before.k, 0.001))
  kept(all, await places())
  assert.equal(await node("Bus C, Bus").getAttribute("aria-pressed"), "true")
  const linked = graph.edges.filter((e) => e.from === "c" || e.to === "c")
  assert.equal(await page.locator(".graph-canvas.lit .graph-wire.on").count(), linked.length)
  assert.equal(
    await page.locator(".graph-node.on").count(),
    new Set(linked.flatMap((e) => [e.from, e.to])).size
  )
  await shot("drawing-selection")

  // Movement of the background and of one node
  before = await settled()
  const drag = async (from, dx, dy) => {
    await page.mouse.move(...from)
    await page.mouse.down()
    await page.mouse.move(from[0] + dx / 2, from[1] + dy / 2)
    await page.mouse.move(from[0] + dx, from[1] + dy)
    await page.mouse.up()
  }
  await drag([box.x + 20, box.y + box.height - 20], 60, -40)
  now = await settled()
  assert(near(now.x - before.x, 60) && near(now.y - before.y, -40) && now.k === before.k)
  const target = await node("Feeder A, Feeder").locator(".shape").boundingBox()
  await drag([target.x + target.width / 2, target.y + target.height / 2], 50, 70)
  await page.waitForTimeout(60)
  const dragged = await places()
  kept(all, dragged, "Feeder A, Feeder")
  assert.notEqual(dragged["Feeder A, Feeder"], all["Feeder A, Feeder"])
  assert.equal(await details.getByRole("heading").innerText(), "Bus C", "dragging must not select")
  // A button released outside of the drawing ends the movement.
  before = await settled()
  await page.mouse.move(box.x + 3, box.y + 200)
  await page.mouse.down()
  await page.mouse.move(box.x - 60, box.y + 200)
  await page.mouse.up()
  await page.mouse.move(box.x + 200, box.y + 200)
  await page.mouse.move(box.x + 300, box.y + 250)
  assert.deepEqual(await settled(), before, "the drawing follows a mouse without a button")
  // Another graph in between keeps the view and the place of each node.
  await label("Property graph").selectOption("home")
  await page.locator(".graph-entry").getByText("Living Room", { exact: true }).waitFor()
  await button("Network").click()
  await node("Living Room, Room").waitFor()
  await label("Property graph").selectOption("ring")
  await node("Feeder A, Feeder").waitFor()
  kept(await places(), dragged)
  assert.deepEqual(await settled(), before)
  await button("More").click()
  await page.waitForFunction(() => document.querySelectorAll(".graph-node").length === 300)
  assert.deepEqual(await places(), dragged)
  await node("Bus C, Bus").click()
  await details.getByRole("heading", { name: "Bus C", exact: true }).waitFor()
  now = before
  // The view survives other views of the graph.
  await button("List").click()
  await page.locator(".graph-flat").first().waitFor()
  assert.equal(await page.locator(".graph-canvas").count(), 0)
  await button("Network").click()
  await page.locator(".graph-node").first().waitFor()
  assert.equal(await count(), 300)
  assert.deepEqual(await places(), dragged)
  assert(near((await settled()).x, now.x))
  await button("Reset layout").click()
  await page.waitForFunction(
    (old) => document.querySelector('[aria-label="Feeder A, Feeder"]').getAttribute("transform") !== old,
    dragged["Feeder A, Feeder"]
  )
  const reset = await places()
  await button("Reset layout").click()
  await page.waitForTimeout(700)
  assert.deepEqual(await places(), reset)

  // Keyboard: one tab stop, arrows go to the next node, Enter selects.
  await settled()
  await canvas.focus()
  await page.keyboard.press("Tab")
  const focused = () => page.evaluate(() => document.activeElement.getAttribute("aria-label"))
  assert.equal(await focused(), "Bus C, Bus")
  assert.match(await page.locator(".graph-tip").innerText(), /Bus C/)
  await page.keyboard.press("ArrowLeft")
  const reached = await focused()
  assert.notEqual(reached, "Bus C, Bus")
  await page.keyboard.press("Enter")
  await details.getByRole("heading", { name: reached.split(",")[0], exact: true }).waitFor()
  assert.equal(await focused(), reached)
  assert.equal(await page.locator('.graph-node[tabindex="0"]').count(), 1)

  // The name follows a node that the focus brings into the view.
  await canvas.focus()
  for (let i = 0; i < 6; i++) await page.keyboard.press("+")
  await settled()
  await page.keyboard.press("Tab")
  await page.keyboard.press("ArrowDown")
  await settled()
  const beside = async () => {
    const at = await page.locator(".graph-node:focus .shape").boundingBox()
    const tip = await page.locator(".graph-tip").boundingBox()
    const gap = (a, b, size, extent) => Math.max(0, a - b - size, b - a - extent)
    return gap(tip.x, at.x, at.width, tip.width) < 40 && gap(tip.y, at.y, at.height, tip.height) < 40
  }
  assert(await beside(), "the name is away from the focused node")
  await page.keyboard.press("0")
  await settled()
  assert(await beside(), "the name stays behind after a zoom")
  // The wheel also zooms above the controls of the drawing.
  before = await settled()
  await label("Zoom out").hover()
  await page.keyboard.down("Control")
  await page.mouse.wheel(0, -60)
  await page.keyboard.up("Control")
  assert((await settled()).k > before.k * 1.2)

  // Names are text
  await label("Find nodes").fill("Pump")
  await page.locator(".graph-entry").first().click()
  await details.getByRole("heading", { name: evil, exact: true }).waitFor()
  await page.locator('.graph-node[aria-pressed="true"]').waitFor()
  await settled()
  await page.locator('.graph-node[aria-pressed="true"]').hover()
  assert.equal(await page.locator(".graph-tip span").first().textContent(), evil)
  assert.equal(await page.locator(".graph-view img, .graph-view b, .graph-view i").count(), 0)
  assert.equal(await label("Find nodes").inputValue(), "")

  // Layers
  await label("Layout").selectOption("layers")
  await page.waitForFunction(() => document.querySelector(".graph-canvas.lit, .graph-canvas"))
  await settled()
  const layered = await places()
  const column = (name) => transform(layered[name] + " 1").x
  assert(column("Substation, Site") < column("Feeder A, Feeder"))
  assert(column("Feeder A, Feeder") < column("Breaker B, Breaker"))
  assert.equal(column("Feeder A, Feeder"), column("Bus C, Bus"))
  await shot("drawing-layers")
  await label("Layout").selectOption("force")
  await page.waitForTimeout(200)
  assert.deepEqual(await places(), reset)
  // Another layout while the nodes are arranged
  await page.evaluate(() => {
    document.querySelector('[aria-label="Reset layout"]').click()
    const layout = document.querySelector('[aria-label="Layout"]')
    layout.value = "layers"
    layout.dispatchEvent(new Event("change"))
  })
  await settled()
  assert.equal(await page.locator(".graph-busy").isVisible(), false)
  await label("Layout").selectOption("force")
  await page.locator(".graph-busy").waitFor({ state: "hidden" })

  // Neighbors. With a depth of one only the two feeders and the pump are loaded.
  await button("Traversal filters").click()
  await label("Depth").fill("1")
  await button("Update").click()
  await page.waitForFunction(() => document.querySelectorAll(".graph-node").length === 4)
  await settled()
  const small = await places()
  await node("Feeder A, Feeder").dblclick()
  await node("Breaker B, Breaker").waitFor()
  kept(small, await places())
  assert((await count()) > 90)
  const links = graph.edges.filter((e) => ["a", "b"].includes(e.from) && ["a", "b"].includes(e.to))
  assert.equal(links.length, 3)
  const ends = await page.locator(".graph-node").count()
  await node("Bus C, Bus").click()
  await button("Load neighbors", details).click()
  await page.waitForFunction((n) => document.querySelectorAll(".graph-node").length > n, ends)
  const ids = new Map(graph.nodes.map((n) => [n.name, n.id]))
  const drawn = new Set([...(await named())].map((name) => ids.get(name)))
  assert.equal(
    await wires(),
    graph.edges.filter((e) => drawn.has(e.from) && drawn.has(e.to)).length,
    "every link between two drawn nodes"
  )
  await label("Edge kinds").fill("MONITORS")
  await button("Update").click()
  await page.waitForFunction(() => document.querySelectorAll(".graph-node").length === 1)
  console.info("PASS network layout, paging, zoom, movement, selection, keyboard, layers and neighbors")

  // Neighbors in several pages
  const edges = await seedWide(server)
  const linksDrawn = async () => {
    const drawn = await named()
    return edges.filter((e) => drawn.has(e.from) && drawn.has(e.to)).length
  }
  const shallow = async () => {
    await open({ graph: "wide" })
    await button("Traversal filters").click()
    await label("Depth").fill("1")
    await button("Update").click()
    await page.waitForFunction(() => document.querySelectorAll(".graph-node").length === 23)
    await settled()
  }
  await shallow()
  await node("p0, Meter").click()
  await button("Load neighbors", details).click()
  await node("sink, Group").waitFor()
  assert.equal(await wires(), await linksDrawn(), "incoming links beyond the first 16")
  await node("x, Group").dblclick()
  await page.waitForFunction(() => document.querySelectorAll(".graph-node").length === 444, null, {
    timeout: 30000,
  })
  await node("x, Group").dblclick()
  await page.getByText("All neighbors that match the filters are already shown.").waitFor()
  await shallow()
  await node("p0, Meter").dblclick()
  await node("sink, Group").waitFor()
  await node("wide, Group").dblclick()
  await page.waitForFunction(() => document.querySelectorAll(".graph-node").length === 1000)
  assert.match(await shown(), /Limit of 1,000 nodes reached/)
  assert.equal(await page.locator(".graph-stale *").count(), 0)
  assert.equal(await wires(), await linksDrawn())

  // Slow answers: a second expansion keeps the first, and new filters win.
  const slow = async (route) => {
    const { operationName } = route.request().postDataJSON()
    if (operationName === "Neighborhood") await new Promise((done) => setTimeout(done, 400))
    await route.continue()
  }
  await shallow()
  await page.route("**/graphql", slow)
  await node("p0, Meter").dblclick()
  await node("p1, Meter").dblclick()
  await node("sink, Group").waitFor()
  await page.waitForTimeout(1000)
  assert.equal(await wires(), await linksDrawn())
  assert.equal(await page.locator(".graph-stale *").count(), 0)
  await label("Direction").selectOption("IN")
  await button("Update").click()
  await node("x, Group").dblclick()
  await page.waitForFunction(() => document.querySelectorAll(".graph-node").length === 1)
  await page.waitForTimeout(1000)
  assert.equal(await count(), 1, "the drawing must follow the filters")
  await page.unroute("**/graphql", slow)

  // A filter must not cost one request for each node.
  await shallow()
  let asked = 0
  const counted = (request) => {
    if (request.url().endsWith("/graphql") && request.postDataJSON()?.operationName === "GraphLinks") asked++
  }
  await label("Edge kinds").fill("FEEDS")
  await button("Update").click()
  await page.waitForFunction(() => document.querySelectorAll(".graph-node").length === 1)
  page.on("request", counted)
  await label("Edge kinds").fill("SUPPLIES")
  await button("Update").click()
  await page.waitForFunction(() => document.querySelectorAll(".graph-node").length === 23)
  await node("p0, Meter").dblclick()
  await node("sink, Group").waitFor()
  page.off("request", counted)
  assert(asked <= 1, asked + " requests for links")
  console.info("PASS neighbors of large and densely linked nodes")

  // A change between two pages
  await page.reload()
  await open()
  const current = await read(server, "GraphNodes", { graphId: "ring", first: 1 })
  assert(current.totalCount)
  const { graph: info } = await server.data('{graph(databaseId:"db-lab",graphId:"ring"){revision}}')
  const added = await read(server, "ApplyGraph", {
    requestId: "drawing-change",
    graphId: "ring",
    expectedRevision: info.revision,
    effectiveAt: day,
    nodes: [{ id: "late", name: "Late", kind: "METER" }],
    edges: [{ id: "late", from: "hub", to: "late", kind: "SUPPLIES" }],
  })
  assert.equal(added.state, "APPLIED", JSON.stringify(added.issues))
  await button("More").click()
  await page.getByText("The graph changed since it was opened.").waitFor()
  assert.equal(await count(), 250)
  await button("Reload", page.locator(".graph-stale")).click()
  await node("Late, Meter").waitFor()
  console.info("PASS changed graph reports an expired page and reloads")

  // Full screen
  const old = await settled()
  const size = await canvas.boundingBox()
  await button("Full screen").click()
  await page.waitForFunction(() => document.fullscreenElement === document.documentElement)
  await page.waitForFunction((w) => document.querySelector(".graph-canvas").clientWidth > w, size.width)
  now = await settled()
  assert(near(now.k, old.k, 0.001))
  const wide = await canvas.boundingBox()
  assert(near(now.x - wide.width / 2, old.x - size.width / 2), "the center stays")
  for (const name of ["Find nodes", "Traversal filters"]) assert(await label(name).isVisible())
  await shot("drawing-full", false)
  await page.mouse.move(wide.x + 300, wide.y + 200)
  await page.mouse.wheel(0, -60)
  assert((await settled()).k > now.k)
  await button("Hide details").click()
  assert.equal(await details.isVisible(), false)
  await button("Show details").click()
  await button("Edit name", details).click()
  const modal = page.getByRole("dialog")
  await modal.waitFor()
  const over = (selector) =>
    page.evaluate((selector) => {
      const e = document.querySelector(selector)
      const r = e.getBoundingClientRect()
      const hit = document.elementFromPoint(r.left + r.width / 2, r.top + 12)
      return e.contains(hit)
    }, selector)
  assert(await over("#dialog"))
  await shot("drawing-full-dialog", false)
  await page.keyboard.press("Escape")
  await modal.waitFor({ state: "hidden" })
  assert(await page.evaluate(() => document.body.classList.contains("graph-full")))
  // Some browsers leave full screen on Escape even when a dialog is open.
  await button("Edit name", details).click()
  await modal.waitFor()
  await page.evaluate(() => document.exitFullscreen())
  await modal.waitFor({ state: "hidden" })
  assert(await page.evaluate(() => document.body.classList.contains("graph-full")))
  const edited = await places()
  await button("Edit name", details).click()
  await modal.getByLabel("Name", { exact: true }).fill("Main substation")
  await button("Preview changes", modal).click()
  await button("Apply changes", modal).click()
  const toast = page.locator("#toast")
  await toast.getByText(/Graph change saved/).waitFor()
  await node("Main substation, Site").waitFor()
  assert(
    await page.evaluate(() => getComputedStyle(document.querySelector("#toast")).visibility === "visible")
  )
  // Messages let the pointer through. Make this one solid to see what is on top.
  await page.evaluate(() => (document.querySelector("#toast").style.pointerEvents = "auto"))
  assert(await over("#toast"))
  await page.evaluate(() => (document.querySelector("#toast").style.pointerEvents = ""))
  await shot("drawing-full-toast", false)
  const after = await places()
  kept(edited, { ...after, "Substation, Site": after["Main substation, Site"] })
  await button("Add to query", details).click()
  await toast.getByText("Added to the query. Leave full screen to run it.").waitFor()
  // Lost connections are reported, and a page that fails to load has its navigation back.
  const fail = (route) => route.abort()
  await page.route("**/graphql", fail)
  const notice = page.locator("#notice .notice")
  await notice.waitFor({ timeout: 15000 })
  assert.equal(await notice.evaluate((e) => getComputedStyle(e).visibility), "visible")
  await shot("drawing-full-notice", false)
  await button("List").click()
  await page.getByText("Could not load this page").waitFor()
  assert(await page.evaluate(() => !document.body.classList.contains("graph-full")))
  assert(await page.getByRole("link", { name: "Overview", exact: true }).isVisible())
  await page.unroute("**/graphql", fail)
  await notice.waitFor({ state: "detached", timeout: 15000 })
  await button("Try again").click()
  await button("Network").click()
  await page.locator(".graph-node").first().waitFor()
  await button("Full screen").click()
  now = await settled()
  await page.keyboard.press("Escape")
  await page.waitForFunction(() => !document.body.classList.contains("graph-full"))
  assert(near((await settled()).k, now.k, 0.001))
  assert(await page.getByRole("link", { name: "Overview", exact: true }).isVisible())
  // Without permission for full screen the drawing fills the window.
  await page.evaluate(() => {
    document.documentElement.requestFullscreen = () => Promise.reject(new TypeError("refused"))
  })
  await button("Full screen").click()
  assert((await canvas.boundingBox()).width > size.width)
  await page.goBack()
  await page.waitForFunction(() => !document.body.classList.contains("graph-full"))
  console.info("PASS full screen with dialogs, messages, Escape, refused permission and Back")

  await page.emulateMedia({ reducedMotion: "reduce" })
  await open()
  before = await view()
  await button("Zoom in").click()
  await page.evaluate(() => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r))))
  assert(near((await view()).k / before.k, 1.4, 0.001), "no animation with reduced motion")
  await page.emulateMedia({ reducedMotion: null })

  // Narrow touch screen
  const phone = await browser.newPage({
    viewport: { width: 390, height: 844 },
    hasTouch: true,
    isMobile: true,
  })
  watch(phone)
  before = await open({}, phone)
  assert.equal(await phone.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true)
  const touch = await phone.context().newCDPSession(phone)
  await phone.locator(".graph-canvas").scrollIntoViewIfNeeded()
  const area = await phone.locator(".graph-canvas").boundingBox()
  const [cx, cy] = [area.x + area.width / 2, area.y + area.height / 2]
  const fingers = (type, ...points) =>
    touch.send("Input.dispatchTouchEvent", { type, touchPoints: points.map(([x, y], id) => ({ x, y, id })) })
  await fingers("touchStart", [cx - 40, cy], [cx + 40, cy])
  for (let i = 1; i <= 6; i++) await fingers("touchMove", [cx - 40 - i * 7, cy], [cx + 40 + i * 7, cy])
  await fingers("touchEnd")
  now = await settled(phone)
  assert(near(now.k / before.k, 82 / 40, 0.15), "pinch " + now.k / before.k)
  const [fx, fy] = await phone.evaluate(
    ([x, y]) => {
      // A finger is wide and would also catch a node next to it.
      const free = (x) =>
        [-18, -12, -6, 0, 6, 12, 18].every((dx) =>
          [-18, -12, -6, 0, 6, 12, 18].every((dy) =>
            document.elementFromPoint(x + dx, y + dy).classList.contains("graph-canvas")
          )
        )
      while (!free(x)) x -= 4
      return [x, y]
    },
    [cx, cy]
  )
  await fingers("touchStart", [fx, fy])
  for (let i = 1; i <= 5; i++) await fingers("touchMove", [fx + i * 8, fy + i * 4])
  await fingers("touchEnd")
  const panned = await settled(phone)
  assert(near(panned.x - now.x, 40, 9) && panned.k === now.k)
  await phone.locator(".graph-view-zoom").getByRole("button", { name: "Fit", exact: true }).tap()
  await settled(phone)
  await phone.screenshot({ path: shot.path("drawing-phone") })
  await phone.locator('.graph-node[aria-label="Bus C, Bus"] .shape').tap({ force: true })
  await phone.locator(".graph-details").getByRole("heading", { name: "Bus C", exact: true }).waitFor()
  await button("Full screen", phone).tap()
  await settled(phone)
  await phone.screenshot({ path: shot.path("drawing-phone-full") })
  assert.equal(await phone.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true)
  await phone.close()
  console.info("PASS reduced motion, pinch, one finger, tap and narrow screen")
}
