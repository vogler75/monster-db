// Measures the network drawing at its limit: layout, adding pages, zoom, movement and dragging.
// Run it on an idle machine. Set GRAPH_SHOTS to a directory to keep screenshots.
import assert from "node:assert/strict"
import { join } from "node:path"
import { launchGraphBrowser } from "./graph-browser.mjs"
import { Lab } from "./lab.mjs"
import { asOf, read } from "./graph-lab.mjs"

const lab = await Lab.create({ size: 1, controls: false })
// Without the limit of the display a frame takes as long as its work.
const browser = await launchGraphBrowser(["--disable-frame-rate-limit", "--disable-gpu-vsync"])
const percentile = (v, p) => [...v].sort((a, b) => a - b)[Math.ceil(p * v.length) - 1]
// A fixed sequence, so that each run draws the same graph.
let seed = 7
const random = (n) => {
  seed = Math.imul(seed ^ (seed >>> 15), 1597334677) + 12345
  return ((seed ^ (seed >>> 13)) >>> 0) % n
}
async function plant(n) {
  const nodes = [{ id: "plant", name: "Plant", kind: "PLANT" }]
  const edges = []
  const kinds = ["METER", "PUMP", "VALVE", "SENSOR", "MOTOR", "PLC"]
  const link = (from, to, kind) => edges.push({ id: "e" + edges.length, from, to, kind })
  for (let a = 0; a < 20; a++) {
    nodes.push({ id: "a" + a, name: "Area " + (a + 1), kind: "AREA" })
    link("plant", "a" + a, "CONTAINS")
    for (let l = 0; l < 4; l++) {
      const line = "a" + a + "-" + l
      nodes.push({ id: line, name: "Line " + (a + 1) + "." + (l + 1), kind: "FEEDER" })
      link("a" + a, line, "CONTAINS")
      for (let d = 0; d < 14; d++) {
        const kind = kinds[random(kinds.length)]
        const id = line + "-" + d
        nodes.push({ id, name: kind[0] + kind.slice(1).toLowerCase() + " " + id.slice(1), kind })
        link(line, id, "SUPPLIES")
        if (d) link(line + "-" + random(d), id, "FLOWS_TO")
      }
    }
  }
  while (edges.length < 2600) {
    const from = nodes[101 + random(nodes.length - 101)].id
    link(from, nodes[1 + random(nodes.length - 1)].id, "MONITORS")
  }
  let revision = "ABSENT"
  const send = async (body) => {
    const result = await read(n, "ApplyGraph", {
      requestId: "plant-" + revision,
      expectedRevision: revision,
      effectiveAt: "2026-01-01T00:00:00Z",
      ...body,
    })
    assert.equal(result.state, "APPLIED", JSON.stringify(result.issues))
    revision = result.graph.revision
  }
  await send({
    graph: "plant",
    createIfMissing: true,
    mode: "NETWORK",
    root: "plant",
    edgeKind: "CONTAINS",
    nodes: nodes.slice(0, 600),
  })
  for (let i = 600; i < nodes.length; i += 600)
    await send({ graphId: "plant", nodes: nodes.slice(i, i + 600) })
  for (let i = 0; i < edges.length; i += 600) await send({ graphId: "plant", edges: edges.slice(i, i + 600) })
  return { nodes: nodes.length, links: edges.length }
}
try {
  const server = await lab.start()
  console.info("Graph", JSON.stringify(await plant(server)))
  const page = await browser.newPage({ viewport: { width: 1600, height: 1000 } })
  page.setDefaultTimeout(30000)
  await page.addInitScript(() => {
    window.longest = 0
    new PerformanceObserver((list) => {
      for (const e of list.getEntries()) window.longest = Math.max(window.longest, e.duration)
    }).observe({ type: "longtask" })
  })
  const shot = (name) =>
    process.env.GRAPH_SHOTS && page.screenshot({ path: join(process.env.GRAPH_SHOTS, name + ".png") })
  const nodes = page.locator(".graph-node")
  const scene = () => page.locator(".graph-scene").getAttribute("transform")
  await page.goto(server.admin + "/ui/#graphs?" + new URLSearchParams({ db: "lab", graph: "plant", asOf }))
  await nodes.first().waitFor()
  await shot("view-first")
  const more = page.locator(".graph-foot").getByRole("button", { name: "More", exact: true })
  while (await more.count()) {
    const before = await nodes.count()
    const result = await page.evaluate(async (before) => {
      window.longest = 0
      const start = performance.now()
      const button = [...document.querySelectorAll(".graph-foot button")].find(
        (b) => b.textContent === "More"
      )
      button.click()
      while (document.querySelectorAll(".graph-node").length === before)
        await new Promise((r) => setTimeout(r, 5))
      const ms = performance.now() - start
      await new Promise((r) => setTimeout(r, 300))
      return { ms: Math.round(ms), longestTaskMs: Math.round(window.longest) }
    }, before)
    console.info("Page", before, "→", await nodes.count(), JSON.stringify(result))
  }
  assert.equal(await nodes.count(), 1000)
  assert.equal(await page.locator(".graph-wire").count(), 2000)
  const reset = await page.evaluate(async () => {
    window.longest = 0
    const old = document.querySelector(".graph-node:nth-child(9)").getAttribute("transform")
    const start = performance.now()
    document.querySelector('[aria-label="Reset layout"]').click()
    while (document.querySelector(".graph-node:nth-child(9)").getAttribute("transform") === old)
      await new Promise((r) => setTimeout(r, 5))
    const ms = performance.now() - start
    await new Promise((r) => setTimeout(r, 300))
    return { ms: Math.round(ms), longestTaskMs: Math.round(window.longest) }
  })
  console.info("Layout of everything", JSON.stringify(reset))
  console.info("Drawn", await page.locator(".graph-shown").innerText())
  await page.getByRole("button", { name: "Fit", exact: true }).click()
  await page.waitForTimeout(400)
  await shot("view-far")
  const box = await page.locator(".graph-canvas").boundingBox()
  const x = box.x + box.width / 2,
    y = box.y + box.height / 2
  async function frames(name, act) {
    await page.evaluate(() => {
      const log = (window.frames2 = [])
      let last
      window.recording = true
      requestAnimationFrame(function tick(now) {
        if (last) log.push(now - last)
        last = now
        if (window.recording) requestAnimationFrame(tick)
      })
    })
    const end = Date.now() + 2600
    for (let i = 0; Date.now() < end; i++) await act(i)
    const log = await page.evaluate(() => {
      window.recording = false
      return window.frames2
    })
    const result = {
      frames: log.length,
      medianMs: +percentile(log, 0.5).toFixed(1),
      p95Ms: +percentile(log, 0.95).toFixed(1),
      maxMs: +Math.max(...log).toFixed(1),
    }
    console.info(name, JSON.stringify(result))
    return result
  }
  const wheel = (delta) => async () => {
    await page.mouse.wheel(0, delta)
    await page.waitForTimeout(8)
  }
  const results = []
  const circle = (i) => page.mouse.move(x + 120 * Math.sin(i / 9), y + 90 * Math.cos(i / 9))
  async function pan(name) {
    await page.mouse.move(x, y)
    const start = await scene()
    // Grab a spot without a node.
    const spot = await page.evaluate(
      ([x, y]) => {
        for (let i = 0; i < 400; i++) {
          const at = [x + 11 * (i % 20) - 110, y + 11 * Math.floor(i / 20) - 110]
          if (document.elementFromPoint(...at)?.classList.contains("graph-canvas")) return at
        }
      },
      [x, y]
    )
    await page.mouse.move(...spot)
    await page.mouse.down()
    results.push(await frames(name, circle))
    await page.mouse.up()
    assert.notEqual(await scene(), start)
  }
  await pan("Move, all nodes visible")
  await page.mouse.move(x, y)
  await page.keyboard.down("Control")
  results.push(await frames("Zoom in and out", (i) => wheel(Math.floor(i / 40) % 2 ? 6 : -6)()))
  for (let i = 0; i < 6; i++) await wheel(-30)()
  await page.keyboard.up("Control")
  await page.waitForTimeout(300)
  await shot("view-near")
  await pan("Move, zoomed in")
  await page.getByRole("button", { name: "Fit", exact: true }).click()
  await page.waitForTimeout(400)
  const hub = await page.locator('.graph-node[aria-label^="Plant,"]').boundingBox()
  await page.mouse.move(hub.x + hub.width / 2, hub.y + hub.height / 2)
  await page.mouse.down()
  results.push(await frames("Drag a node with 20 links", circle))
  await page.mouse.up()
  await shot("view-dragged")
  assert(
    results.every((r) => r.p95Ms < 50),
    "the drawing is not smooth at its limit"
  )
} finally {
  await browser.close()
  await lab.close()
}
