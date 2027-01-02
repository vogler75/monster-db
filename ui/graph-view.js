// The network drawing: layout, zoom and movement. d3-force only computes positions.
import { $, div, span, svg, button, tool, select, icon, words } from "./core.js"
import { forceCollide, forceLink, forceManyBody, forceSimulation, forceX, forceY } from "./d3-force.js"

// Measured with api/graph-view.mjs. See docs/graph-validation.md.
export const limits = { nodes: 1000, links: 2000 }
const radius = 15
const zoomRange = [0.04, 3]
const clamp = (v, low, high) => Math.min(high, Math.max(low, v))
const compare = (a, b) => (a < b ? -1 : a > b ? 1 : 0)
const still = () => matchMedia("(prefers-reduced-motion: reduce)").matches

// The symbol follows from the text of the kind alone, so it is the same in every graph.
const glyphs = {
  home: "M3 11l9-8 9 8M6 9v11h12V9M10 20v-6h4v6",
  floor: "M12 3l9 5-9 5-9-5zM3 13l9 5 9-5",
  room: "M5 21V3h14v18M2 21h20M15 12v1",
  folder: "M3 6h6l2 3h10v11H3z",
  bolt: "M13 2 4 14h7l-1 8 10-13h-8z",
  gauge: "M3 18a9 9 0 1 1 18 0M12 18l4-7M3 18h18",
  toggle: "M3 17h5L17 8M16 17h5M6 17v.1M18 17v.1",
  drop: "M12 3c4 5 6 8 6 11a6 6 0 0 1-12 0c0-3 2-6 6-11",
  gear: "M12 8a4 4 0 1 0 0 8 4 4 0 1 0 0-8M12 2v4m0 12v4M2 12h4m12 0h4M5 5l3 3m8 8 3 3M19 5l-3 3m-8 8-3 3",
  chip: "M6 6h12v12H6zM9 2v4m6-4v4M9 18v4m6-4v4M2 9h4m-4 6h4m12-6h4m-4 6h4",
  radio: "M12 11v10M8 8a5 5 0 0 1 8 0M5 5a9 9 0 0 1 14 0",
  box: "M12 2l9 5v10l-9 5-9-5V7zM3 7l9 5 9-5M12 12v10",
  flag: "M5 22V3h14l-4 5 4 5H5",
  star: "M12 3l3 6 6 1-4.5 4 1 7-5.5-3.5-5.5 3.5 1-7L3 10l6-1z",
  target: "M12 3a9 9 0 1 0 0 18 9 9 0 1 0 0-18M12 8a4 4 0 1 0 0 8 4 4 0 1 0 0-8",
  pulse: "M2 12h5l3-9 4 18 3-9h5",
}
const known = [
  ["HOUSE|HOME|BUILDING|SITE|LOCATION|PLANT|FACTORY", "home"],
  ["FLOOR|LEVEL|AREA|ZONE", "floor"],
  ["ROOM|HALL|SPACE", "room"],
  ["GROUP|CLASS|FOLDER|CATEGORY", "folder"],
  ["METER|GAUGE|COUNTER", "gauge"],
  ["SWITCH|BREAKER|VALVE", "toggle"],
  ["PUMP|TANK|PIPE|WATER", "drop"],
  ["MOTOR|FAN|MACHINE|EQUIPMENT", "gear"],
  ["GATEWAY|ROUTER|PLC|CONTROL|SERVER", "chip"],
  ["DEVICE|SENSOR|INSTRUMENT", "radio"],
  ["TRANSFORMER|FEEDER|BUS|POWER|SUPPLY|LINE", "bolt"],
].map(([words, glyph]) => [RegExp(words), glyph])
const spare = ["box", "flag", "star", "target"]
// With this start value, common kinds with the same symbol have different colors.
function hash(text) {
  let h = 11720
  for (let i = 0; i < text.length; i++) h = Math.imul(h ^ text.charCodeAt(i), 16777619)
  return (h ^ (h >>> 15)) >>> 0
}
function looks(node) {
  if (node.signalId) return { glyph: "pulse", tone: "signal" }
  const kind = node.kind.toUpperCase()
  const h = hash(kind)
  return { glyph: known.find(([test]) => test.test(kind))?.[1] ?? spare[(h >>> 8) % 4], tone: h % 10 }
}
export function symbol(node) {
  const { glyph, tone } = looks(node)
  const image = icon("graph", 15)
  image.firstChild.setAttribute("d", glyphs[glyph])
  return span("graph-symbol graph-tone-" + tone, image)
}

// Full screen covers the page with CSS and asks the browser for the whole document. The
// dialog and the messages are part of the document and therefore stay visible.
let onFull = () => {}
let scrolled = 0
export const isFull = () => document.body.classList.contains("graph-full")
export async function setFull(on) {
  if (on === isFull()) return
  if (on) scrolled = scrollY
  document.body.classList.toggle("graph-full", on)
  if (!on) scrollTo(0, scrolled)
  onFull()
  try {
    if (!on) {
      navigator.keyboard?.unlock?.()
      if (document.fullscreenElement) await document.exitFullscreen()
      return
    }
    await document.documentElement.requestFullscreen()
    // Where the browser allows it, Escape reaches the page and can close a dialog first.
    await navigator.keyboard?.lock?.(["Escape"])
  } catch {
    // Without the browser's permission the drawing still fills the window.
  }
}
export const watchFull = (fn) => {
  onFull = fn
}
document.addEventListener("fullscreenchange", () => {
  if (document.fullscreenElement || !isFull()) return
  const open = $("#dialog[open]")
  if (open) open.close()
  else setFull(false)
})
document.addEventListener("keydown", (e) => {
  if (e.key === "Escape" && isFull() && !$("#dialog[open]")) setFull(false)
})
window.addEventListener("hashchange", () => {
  if (!/^#graphs(\?|$)/.test(location.hash)) setFull(false)
})

export const viewState = () => ({ layout: "force", places: { force: new Map(), layers: new Map() } })
// A new selection of nodes gets a new layout. Nodes placed by hand stay.
export function forget(state) {
  for (const places of Object.values(state.places))
    for (const [id, p] of places) if (!p.pinned) places.delete(id)
  state.k = state.selected = null
  state.lit = false
}

function adjacency(nodes, links) {
  const near = new Map(nodes.map((n) => [n.nodeId, []]))
  for (const l of links)
    if (l.from !== l.to) {
      near.get(l.from).push({ id: l.to, step: 1 })
      near.get(l.to).push({ id: l.from, step: -1 })
    }
  return near
}
// Start with each group as a radial tree. It depends only on IDs and links, and leaves
// little to untangle.
function radial(nodes, near) {
  const order = [...nodes].sort(
    (a, b) => near.get(b.nodeId).length - near.get(a.nodeId).length || compare(a.nodeId, b.nodeId)
  )
  const at = new Map()
  let groups = 0
  for (const { nodeId: top } of order) {
    if (at.has(top)) continue
    const children = new Map([[top, []]])
    const queue = [top]
    for (const id of queue)
      for (const { id: to } of near.get(id))
        if (!children.has(to)) {
          children.set(to, [])
          children.get(id).push(to)
          queue.push(to)
        }
    const weight = new Map()
    for (const id of [...queue].reverse())
      weight.set(
        id,
        Math.max(
          1,
          children.get(id).reduce((sum, c) => sum + weight.get(c), 0)
        )
      )
    const angle = groups * 2.4
    const away = groups++ && 90 * Math.sqrt(groups) + 200
    const spans = new Map([[top, [0, 2 * Math.PI, 0]]])
    for (const id of queue) {
      const [from, size, depth] = spans.get(id)
      const turn = from + size / 2
      at.set(id, {
        x: away * Math.cos(angle) + depth * 80 * Math.cos(turn),
        y: away * Math.sin(angle) + depth * 80 * Math.sin(turn),
      })
      let start = from
      for (const c of children.get(id)) {
        const part = (size * weight.get(c)) / weight.get(id)
        spans.set(c, [start, part, depth + 1])
        start += part
      }
    }
  }
  return at
}
// Yield without the delay that browsers add to timers.
function yieldToPage() {
  return new Promise((resolve) => {
    const channel = new MessageChannel()
    channel.port1.onmessage = () => {
      channel.port1.close()
      resolve()
    }
    channel.port2.postMessage(null)
  })
}
async function forceLayout(nodes, links, places, stopped) {
  // The order of arrival must not change the result.
  nodes = [...nodes].sort((a, b) => compare(a.nodeId, b.nodeId))
  links = [...links].sort((a, b) => compare(a.id, b.id))
  const near = adjacency(nodes, links)
  const placed = nodes.some((n) => places.has(n.nodeId))
  const start = placed ? beside(nodes, near, places) : radial(nodes, near)
  const points = nodes.map((n) => {
    const p = places.get(n.nodeId)
    return p ? { id: n.nodeId, fx: p.x, fy: p.y, x: p.x, y: p.y } : { id: n.nodeId, ...start.get(n.nodeId) }
  })
  const ticks = nodes.length > 300 ? 160 : 240
  const simulation = forceSimulation(points)
    .stop()
    .alphaDecay(1 - 0.001 ** (1 / ticks))
    .force(
      "links",
      forceLink(links.filter((l) => l.from !== l.to).map((l) => ({ source: l.from, target: l.to })))
        .id((p) => p.id)
        .distance(85)
    )
    .force("charge", forceManyBody().strength(-420).distanceMax(900))
    .force("space", forceCollide(32))
    .force("x", forceX().strength(0.035))
    .force("y", forceY().strength(0.045))
  let slice = performance.now()
  for (let i = 0; i < ticks; i++) {
    simulation.tick()
    if (performance.now() - slice < 12) continue
    await yieldToPage()
    if (stopped()) return
    slice = performance.now()
  }
  return new Map(points.map((p) => [p.id, { x: p.x, y: p.y }]))
}
// New nodes start next to a neighbor that already has its place.
function beside(nodes, near, places) {
  const at = new Map(places)
  const queue = nodes.map((n) => n.nodeId).filter((id) => at.has(id))
  const edge = Math.max(0, ...Array.from(places.values(), (p) => p.x)) + 150
  const grow = (from) => {
    for (const id of from)
      for (const { id: to } of near.get(id))
        if (!at.has(to)) {
          const p = at.get(id)
          const turn = (hash(to) % 6283) / 1000
          at.set(to, { x: p.x + 70 * Math.cos(turn), y: p.y + 70 * Math.sin(turn) })
          from.push(to)
        }
  }
  grow(queue)
  let row = 0
  for (const { nodeId: id } of nodes)
    if (!at.has(id)) {
      at.set(id, { x: edge, y: row++ * 80 })
      grow([id])
    }
  return at
}
// One layer per step from the focused node: what leads to it on the left, what follows on
// the right. The first and shortest way counts, so cycles end and each node appears once.
function layerLayout(nodes, links, places, focus, dir) {
  nodes = [...nodes].sort((a, b) => compare(a.name, b.name) || compare(a.nodeId, b.nodeId))
  const near = adjacency(nodes, links)
  const level = new Map()
  const walk = (queue, direction) => {
    for (const id of queue)
      for (const { id: to, step } of near.get(id))
        if (!level.has(to) && (direction === "BOTH" || step === (direction === "IN" ? -1 : 1))) {
          level.set(to, level.get(id) + step)
          queue.push(to)
        }
  }
  for (const id of [focus, ...nodes.map((n) => n.nodeId)]) {
    if (!near.has(id) || level.has(id)) continue
    level.set(id, 0)
    if (id === focus) walk([id], dir)
    walk([...level.keys()], "BOTH")
  }
  const layers = new Map()
  for (const n of nodes) {
    const l = level.get(n.nodeId)
    if (!layers.has(l)) layers.set(l, [])
    layers.get(l).push(n.nodeId)
  }
  const at = new Map()
  const rank = new Map()
  const index = (ids) => ids.forEach((id, i) => rank.set(id, (i + 0.5) / ids.length))
  layers.forEach(index)
  const keys = [...layers.keys()].sort((a, b) => Math.abs(a) - Math.abs(b) || b - a)
  // Nodes close to the average row of their neighbors cross fewer links.
  for (let sweep = 0; sweep < 6; sweep++)
    for (const key of sweep % 2 ? [...keys].reverse() : keys) {
      const ids = layers.get(key)
      const mean = new Map(
        ids.map((id) => {
          const others = near.get(id).filter((l) => level.get(l.id) !== key)
          return [
            id,
            others.length ? others.reduce((sum, l) => sum + rank.get(l.id), 0) / others.length : rank.get(id),
          ]
        })
      )
      ids.sort((a, b) => mean.get(a) - mean.get(b))
      index(ids)
    }
  const gap = { x: 88, y: 62, layer: 190 }
  const edges = new Map()
  for (const key of keys) {
    const ids = layers.get(key)
    const fresh = ids.filter((id) => !places.has(id))
    const old = ids.map((id) => places.get(id)).filter((p) => p && !p.pinned)
    const side = Math.sign(key) || 1
    const inner = edges.get(key - side) ?? edges.get(0) ?? 0
    // A large layer becomes a block of several columns.
    const rows = Math.max(12, Math.ceil(Math.sqrt(ids.length * 2)))
    const columns = old.length
      ? [...new Set(old.map((p) => p.x))]
      : Array.from(
          { length: Math.ceil(fresh.length / rows) },
          (_, i) => (key ? inner + side * gap.layer : 0) + side * i * gap.x
        )
    const count = Math.ceil(fresh.length / columns.length)
    const top = old.length ? Math.max(...old.map((p) => p.y)) + gap.y : (-(count - 1) * gap.y) / 2
    fresh.forEach((id, i) => at.set(id, { x: columns[Math.floor(i / count)], y: top + (i % count) * gap.y }))
    edges.set(key, side > 0 ? Math.max(...columns, inner) : Math.min(...columns, inner))
  }
  return at
}

// Parallel and opposite links between two nodes get a lane each. A link to the same node is a loop.
function lanes(links) {
  const pairs = new Map()
  for (const l of links) {
    const key = JSON.stringify([l.from, l.to].sort(compare))
    if (!pairs.has(key)) pairs.set(key, [])
    pairs.get(key).push(l)
  }
  const result = new Map()
  for (const group of pairs.values()) {
    group.sort((a, b) => compare(a.id, b.id))
    group.forEach((l, i) =>
      result.set(l.id, l.from === l.to ? i : (i - (group.length - 1) / 2) * 26 * (l.from < l.to ? 1 : -1))
    )
  }
  return result
}
// Every link is a cubic curve. The same points serve the path, its label and the pointer.
function curve(a, b, lane, loop) {
  if (loop) {
    const size = 34 + lane * 13
    return [
      [a.x - radius * 0.6, a.y - radius * 0.9],
      [a.x - size, a.y - radius - size],
      [a.x + size, a.y - radius - size],
      [a.x + radius * 0.6 + 1, a.y - radius * 0.9 - 2],
    ]
  }
  const dx = b.x - a.x,
    dy = b.y - a.y
  const length = Math.hypot(dx, dy) || 1
  const mid = [a.x + dx / 2 - (dy / length) * lane * 2, a.y + dy / 2 + (dx / length) * lane * 2]
  const trim = (p, far) => {
    const d = Math.hypot(mid[0] - p.x, mid[1] - p.y) || 1
    const by = Math.min(far, length / 2 - 1)
    return [p.x + ((mid[0] - p.x) / d) * by, p.y + ((mid[1] - p.y) / d) * by]
  }
  const p = trim(a, radius),
    q = trim(b, radius + 3)
  const pull = (end) => [end[0] + ((mid[0] - end[0]) * 2) / 3, end[1] + ((mid[1] - end[1]) * 2) / 3]
  return [p, pull(p), pull(q), q]
}
const at = (c, t) =>
  [0, 1].map(
    (i) =>
      (1 - t) ** 3 * c[0][i] +
      3 * (1 - t) ** 2 * t * c[1][i] +
      3 * (1 - t) * t * t * c[2][i] +
      t ** 3 * c[3][i]
  )
// The arrow is part of the path. Markers made large drawings slow.
function outline(c, straight) {
  const [, , from, end] = c
  const turn = Math.atan2(end[1] - from[1], end[0] - from[0])
  const wing = (side) =>
    (end[0] - 8 * Math.cos(turn + side)).toFixed(1) + " " + (end[1] - 8 * Math.sin(turn + side)).toFixed(1)
  const text = (p) => p[0].toFixed(1) + " " + p[1].toFixed(1)
  return (
    "M" +
    text(c[0]) +
    (straight ? "L" : "C" + text(c[1]) + " " + text(from) + " ") +
    text(end) +
    "M" +
    wing(0.45) +
    "L" +
    text(end) +
    "L" +
    wing(-0.45)
  )
}

const dot = "M0 -15A15 15 0 1 1 0 15A15 15 0 1 1 0 -15Z"
const diamond = "M-3 -16.5Q0 -19 3 -16.5L16.5 -3Q19 0 16.5 3L3 16.5Q0 19 -3 16.5L-16.5 3Q-19 0 -16.5 -3Z"
const short = 24
function nodeElement(n) {
  const { glyph, tone } = looks(n)
  return svg(
    "g",
    {
      class: "graph-node graph-tone-" + tone,
      role: "button",
      tabindex: -1,
      "aria-label": n.name + ", " + (n.signalId ? "signal" : words(n.kind)),
      "aria-pressed": "false",
    },
    svg("path", { class: "shape", d: n.signalId ? diamond : dot }),
    svg("path", { class: "glyph", d: glyphs[glyph], transform: "translate(-8 -8) scale(.667)" })
  )
}
function nameElement(n) {
  const name = Array.from(n.name)
  return svg(
    "text",
    { y: 18, dy: "1em" },
    name.length > short
      ? [
          name.slice(0, short - 1).join(""),
          svg("tspan", { class: "cut" }, "…"),
          svg("tspan", { class: "rest" }, name.slice(short - 1).join("")),
        ]
      : n.name
  )
}

// onSelect gets the ID of a node, onExpand too. Everything in state survives the element.
export function graphView({ state, onSelect, onExpand }) {
  let data = { nodes: [], links: [], focus: null, dir: "OUT" }
  let width = 0,
    height = 0
  let run = 0
  let active
  let drawn
  const nodes = new Map()
  const links = new Map()
  const places = () => state.places[state.layout]

  const linkLayer = svg("g", { class: "graph-links" })
  const nodeLayer = svg("g", {})
  const nameLayer = svg("g", { class: "graph-names", "aria-hidden": "true" })
  const kindLayer = svg("g", { class: "graph-kinds", "aria-hidden": "true" })
  const scene = svg("g", { class: "graph-scene" }, linkLayer, nodeLayer, nameLayer, kindLayer)
  const canvas = svg(
    "svg",
    {
      class: "graph-canvas",
      tabindex: 0,
      role: "group",
      "aria-label": "Network drawing",
      "aria-description":
        "Arrow keys move the view. Plus and minus zoom, zero fits everything. Tab enters the nodes, arrow keys go to the next node and Enter selects it.",
    },
    scene
  )
  const tip = div("graph-tip")
  tip.hidden = true
  const busy = span("graph-busy", "Arranging nodes…")
  busy.setAttribute("role", "status")
  busy.hidden = true
  const legend = div("graph-legend")
  const layout = select(
    [
      ["force", "Network"],
      ["layers", "Layers"],
    ],
    state.layout,
    {
      "aria-label": "Layout",
      onchange: () => {
        state.layout = layout.value
        state.k = null
        return arrange()
      },
    }
  )
  const out = tool("Zoom out", () => zoom(1 / 1.4, 0, 0, true), "add")
  $("path", out).setAttribute("d", "M5 12h14")
  const stage = div(
    "graph-stage",
    canvas,
    div("graph-view-tools", layout, busy),
    div(
      "graph-view-zoom",
      tool("Zoom in", () => zoom(1.4, 0, 0, true), "add"),
      out,
      button("Fit", () => fit(true), null, "small"),
      tool(
        "Reset layout",
        () => {
          places().clear()
          state.k = null
          return arrange()
        },
        "undo"
      )
    ),
    tip
  )
  const element = div("graph-view", stage, legend)

  // Movement. The position is the distance of the drawing from the center of the view, so a
  // change of size keeps the center where it is.
  let frame = 0,
    animation = 0,
    settling = 0,
    step,
    goal,
    named = false
  const queued = new Set()
  function paint(...ids) {
    ids.forEach((id) => queued.add(id))
    frame ||= requestAnimationFrame(() => {
      frame = 0
      queued.forEach(moveNode)
      queued.clear()
      if (state.k == null || !width) return
      scene.setAttribute(
        "transform",
        `translate(${width / 2 + state.x} ${height / 2 + state.y}) scale(${state.k})`
      )
      // Text and lines keep their size on the screen in steps. Changing them in each frame is slow.
      const next = Math.round(Math.log(state.k) / Math.log(1.25))
      if (next !== step) {
        step = next
        scene.style.fontSize = fontSize() + "px"
        scene.style.setProperty("--wire", Math.min(fontSize() / 9, 4.5) + "px")
        canvas.classList.toggle("far", state.k < 0.35)
      }
      canvas.classList.toggle("close", state.k >= 1.3)
      clearTimeout(settling)
      if (named) settling = setTimeout(labels, 90)
      else labels()
    })
  }
  // On the screen, names have between 12 and 16 pixels.
  const fontSize = () => (12 * clamp(1.25 ** step, 1, 1.35)) / 1.25 ** step
  // Where a running animation ends, so that the next step starts from there.
  const resting = () => goal ?? state
  function halt() {
    cancelAnimationFrame(animation)
    goal = null
  }
  function move(k, x, y, smooth) {
    halt()
    const from = { ...state }
    const begin = performance.now()
    const advance = (now) => {
      const t = smooth && !still() && from.k ? clamp((now - begin) / 180, 0, 1) : 1
      const eased = 1 - (1 - t) ** 3
      const mix = (a, b) => (t === 1 ? b : a + (b - a) * eased)
      Object.assign(state, { k: mix(from.k, k), x: mix(from.x, x), y: mix(from.y, y) })
      paint()
      goal = t < 1 ? { k, x, y } : null
      if (goal) animation = requestAnimationFrame(advance)
    }
    advance(begin)
  }
  function zoom(factor, px, py, smooth) {
    if (state.k == null) return
    const from = resting()
    const k = clamp(from.k * factor, ...zoomRange)
    const by = k / from.k
    move(k, px - (px - from.x) * by, py - (py - from.y) * by, smooth)
  }
  function fit(smooth) {
    const points = data.nodes.map((n) => places().get(n.nodeId)).filter(Boolean)
    if (!points.length || !width) return
    const range = (key, before, after) => [
      Math.min(...points.map((p) => p[key])) - before,
      Math.max(...points.map((p) => p[key])) + after,
    ]
    const [left, right] = range("x", 75, 75)
    const [top, bottom] = range("y", 40, 50)
    const k = clamp(Math.min(width / (right - left), (height - 60) / (bottom - top), 1.25), ...zoomRange)
    move(k, (-k * (left + right)) / 2, (-k * (top + bottom)) / 2, smooth)
  }
  const screen = (p, { k, x, y } = state) => [width / 2 + x + p.x * k, height / 2 + y + p.y * k]
  function reveal(id, center) {
    const p = places().get(id)
    if (!p || state.k == null) return
    const { k } = resting()
    const [x, y] = screen(p, resting())
    if (!center && x > 30 && y > 30 && x < width - 30 && y < height - 50) return
    move(k, -p.x * k, -p.y * k, true)
  }

  // Drawing
  function placeNode(id) {
    const item = nodes.get(id)
    const p = places().get(id)
    if (!item || !p) return
    const where = `translate(${p.x.toFixed(1)} ${p.y.toFixed(1)})`
    item.element.setAttribute("transform", where)
    item.name.setAttribute("transform", where)
  }
  function moveNode(id) {
    placeNode(id)
    nodes.get(id)?.links.forEach(placeLink)
  }
  function placeLink(l) {
    const a = places().get(l.link.from),
      b = places().get(l.link.to)
    if (!a || !b) return
    const loop = l.link.from === l.link.to
    l.curve = curve(a, b, l.lane, loop)
    l.element.setAttribute("d", outline(l.curve, !loop && !l.lane))
  }
  function build() {
    const focused = canvas.contains(document.activeElement) && document.activeElement !== canvas && active
    const ids = new Set(data.nodes.map((n) => n.nodeId))
    for (const [id, item] of nodes)
      if (!ids.has(id)) {
        item.element.remove()
        item.name.remove()
        nodes.delete(id)
      }
    const added = document.createDocumentFragment()
    const names = document.createDocumentFragment()
    for (const n of data.nodes) {
      const old = nodes.get(n.nodeId)
      if (old?.node === n) {
        old.links = []
        continue
      }
      old?.element.remove()
      old?.name.remove()
      const item = { node: n, element: nodeElement(n), name: nameElement(n), links: [] }
      nodes.set(n.nodeId, item)
      owners.set(item.element, n.nodeId)
      added.append(item.element)
      names.append(item.name)
    }
    nodeLayer.append(added)
    nameLayer.append(names)
    linkLayer.replaceChildren()
    links.clear()
    const lane = lanes(data.links)
    for (const link of data.links) {
      const item = { link, lane: lane.get(link.id), element: svg("path", { class: "graph-wire" }) }
      links.set(link.id, item)
      nodes.get(link.from).links.push(item)
      if (link.from !== link.to) nodes.get(link.to).links.push(item)
      placeLink(item)
      added.append(item.element)
    }
    linkLayer.append(added)
    for (const id of nodes.keys()) placeNode(id)
    setActive(nodes.has(active) ? active : nodes.has(state.selected) ? state.selected : data.nodes[0]?.nodeId)
    if (focused) nodes.get(active)?.element.focus({ preventScroll: true })
    describe()
    named = false
    highlight()
  }
  function describe() {
    const kinds = new Map()
    for (const n of data.nodes) {
      const name = n.signalId ? "Signal" : words(n.kind)
      if (!kinds.has(name)) kinds.set(name, { node: n, count: 0 })
      kinds.get(name).count++
    }
    const sorted = [...kinds].sort((a, b) => b[1].count - a[1].count || compare(a[0], b[0]))
    legend.replaceChildren(
      ...sorted.slice(0, 7).map(([name, { node }]) => span("", symbol(node), span("graph-caption", name))),
      sorted.length > 7 ? span("muted", "+" + (sorted.length - 7) + " kinds") : ""
    )
    canvas.setAttribute(
      "aria-label",
      "Network drawing with " + data.nodes.length + " nodes and " + data.links.length + " links"
    )
  }
  function highlight() {
    const chosen = nodes.get(state.selected)
    const on = new Set([state.selected])
    chosen?.links.forEach((l) => on.add(l.link.from).add(l.link.to))
    canvas.classList.toggle("lit", !!(state.lit && chosen))
    for (const [id, item] of nodes) {
      item.element.classList.toggle("on", on.has(id))
      item.name.classList.toggle("on", on.has(id))
      item.element.setAttribute("aria-pressed", String(id === state.selected))
    }
    for (const l of links.values())
      l.element.classList.toggle("on", l.link.from === state.selected || l.link.to === state.selected)
    paint()
  }
  // Names appear in the order of their importance as long as they do not cover each other.
  function labels() {
    if (!width || state.k == null) return
    named = true
    const size = fontSize() * state.k
    const far = state.k < 0.35
    const view = []
    const taken = new Map()
    const cell = 48
    // A well connected node keeps its name although its neighbors surround it.
    const free = (x1, y1, x2, y2, self, hub) => {
      for (let cx = Math.floor(x1 / cell); cx <= x2 / cell; cx++)
        for (let cy = Math.floor(y1 / cell); cy <= y2 / cell; cy++)
          for (const b of taken.get(cx + "/" + cy) ?? [])
            if (b[4] !== self && !(hub && b[5]) && b[0] < x2 && b[2] > x1 && b[1] < y2 && b[3] > y1)
              return false
      return true
    }
    const take = (...box) => {
      for (let cx = Math.floor(box[0] / cell); cx <= box[2] / cell; cx++)
        for (let cy = Math.floor(box[1] / cell); cy <= box[3] / cell; cy++) {
          const key = cx + "/" + cy
          if (!taken.has(key)) taken.set(key, [])
          taken.get(key).push(box)
        }
    }
    const show = new Set()
    for (const [id, item] of nodes) {
      const p = places().get(id)
      const [x, y] = p ? screen(p) : [NaN]
      if (!(x > -width / 2 && x < width * 1.5 && y > -height / 2 && y < height * 1.5)) continue
      view.push({ id, item, x, y })
      const r = 13 * state.k
      if (!far) take(x - r, y - r, x + r, y + r, id, true)
    }
    const weight = ({ id, item }) =>
      (id === state.selected ? 1e6 : 0) +
      (state.lit && item.element.classList.contains("on") ? 1e5 : 0) +
      (id === data.focus ? 1e4 : 0) +
      item.links.length
    view.sort((a, b) => weight(b) - weight(a) || compare(a.id, b.id))
    for (const v of view) {
      if (show.size >= (far ? Math.min(30, (width * height) / 12000) : 250)) break
      const length = Array.from(v.item.node.name).length
      const half = (Math.min(length, state.k >= 1.3 ? 80 : short) * size * 0.56) / 2 + 3
      const top = v.y + 18 * state.k
      const box = [v.x - half, top, v.x + half, top + size * 1.25, v.id]
      const hub = v.id === data.focus || v.item.links.length > 7
      if (v.id !== state.selected && !free(...box, hub)) continue
      take(...box)
      show.add(v.id)
    }
    for (const [id, item] of nodes) item.name.classList.toggle("named", show.has(id))
    kinds(free, take, size)
  }
  function kinds(free, take, size) {
    const list = []
    const selected = state.lit ? (nodes.get(state.selected)?.links ?? []) : []
    for (const l of state.k >= 1.3 ? [...selected, ...links.values()] : selected) {
      if (list.length >= 200 || !l.curve) break
      const [wx, wy] = at(l.curve, 0.5)
      const [x, y] = screen({ x: wx, y: wy })
      if (x < 0 || y < 0 || x > width || y > height) continue
      const half = l.link.kind.length * size * 0.28 + 3
      const box = [x - half, y - size * 0.7, x + half, y + size * 0.7, l.link.id]
      if (!free(...box)) continue
      take(...box)
      list.push(svg("text", { x: wx.toFixed(1), y: wy.toFixed(1), dy: "0.35em" }, l.link.kind))
    }
    kindLayer.replaceChildren(...list)
  }

  // Name of a node, or kind of a link, under the pointer or the focus
  let hot
  const owners = new WeakMap()
  const owner = (target) => owners.get(target.closest?.(".graph-node"))
  function hint(x, y, name, ...rest) {
    hot?.element.classList.remove("hot")
    hot = null
    tip.hidden = name == null
    if (tip.hidden) return
    tip.replaceChildren(span("", name), ...rest.map((t) => span("muted", t)))
    const left = clamp(x + 14, 6, Math.max(6, width - tip.offsetWidth - 6))
    const top = y + 18 + tip.offsetHeight > height ? y - tip.offsetHeight - 14 : y + 18
    tip.style.transform = `translate(${left}px, ${top}px)`
  }
  const hintNode = (id, x, y) => {
    const n = nodes.get(id).node
    hint(x, y, n.name, n.signalId ? "Signal" + (n.unit ? " · " + n.unit : "") : words(n.kind))
  }
  // The name belongs where the node is when the movement ends.
  function hintFocus(id) {
    const p = places().get(id)
    if (p && state.k != null) hintNode(id, ...screen(p, resting()))
  }
  function hintLink(x, y) {
    const wx = (x - width / 2 - state.x) / state.k
    const wy = (y - height / 2 - state.y) / state.k
    let best = 8 / state.k
    let found
    for (const l of links.values()) {
      const c = l.curve
      if (!c) continue
      let out = false
      for (const [i, v] of [wx, wy].entries()) {
        const all = c.map((p) => p[i])
        out ||= v < Math.min(...all) - best || v > Math.max(...all) + best
      }
      if (out) continue
      let before = c[0]
      for (let t = 1; t <= 10; t++) {
        const next = at(c, t / 10)
        const dx = next[0] - before[0],
          dy = next[1] - before[1]
        const part = clamp(((wx - before[0]) * dx + (wy - before[1]) * dy) / (dx * dx + dy * dy || 1), 0, 1)
        const away = Math.hypot(wx - before[0] - part * dx, wy - before[1] - part * dy)
        if (away < best) {
          best = away
          found = l
        }
        before = next
      }
    }
    if (!found) return hint()
    const { from, to, kind, validFrom, validTo } = found.link
    hint(
      x,
      y,
      kind,
      nodes.get(from).node.name + " → " + nodes.get(to).node.name,
      validFrom + " → " + (validTo ?? "open")
    )
    hot = found
    hot.element.classList.add("hot")
  }

  // Pointers. A short movement is still a click.
  const pointers = new Map()
  let gesture
  let hovering = 0
  const local = (e) => {
    const box = canvas.getBoundingClientRect()
    return [e.clientX - box.left, e.clientY - box.top]
  }
  canvas.addEventListener("pointerdown", (e) => {
    if (e.button || state.k == null) return
    halt()
    pointers.set(e.pointerId, [e.clientX, e.clientY])
    if (pointers.size === 1) gesture = { id: owner(e.target), from: [e.clientX, e.clientY], moved: false }
    else {
      gesture = { moved: true }
      for (const id of pointers.keys()) canvas.setPointerCapture(id)
    }
  })
  canvas.addEventListener("pointermove", (e) => {
    // The button can be released outside of the drawing, where nothing reports it.
    if (!e.buttons) release(e)
    const before = pointers.get(e.pointerId)
    if (!before) {
      cancelAnimationFrame(hovering)
      hovering = requestAnimationFrame(() => {
        if (state.k == null || pointers.size) return
        const [x, y] = local(e)
        const id = owner(e.target)
        if (id != null && nodes.has(id)) hintNode(id, x, y)
        else hintLink(x, y)
      })
      return
    }
    const now = [e.clientX, e.clientY]
    if (!gesture.moved) {
      if (
        Math.hypot(now[0] - gesture.from[0], now[1] - gesture.from[1]) < (e.pointerType === "mouse" ? 4 : 9)
      )
        return
      gesture.moved = true
      canvas.setPointerCapture(e.pointerId)
      canvas.classList.add("moving")
      hint()
    }
    const other = [...pointers].find(([id]) => id !== e.pointerId)?.[1]
    pointers.set(e.pointerId, now)
    const dx = now[0] - before[0],
      dy = now[1] - before[1]
    if (other) {
      const spread = (p) => Math.hypot(p[0] - other[0], p[1] - other[1]) || 1
      const box = canvas.getBoundingClientRect()
      state.x += dx / 2
      state.y += dy / 2
      zoom(
        spread(now) / spread(before),
        (now[0] + other[0]) / 2 - box.left - width / 2,
        (now[1] + other[1]) / 2 - box.top - height / 2
      )
    } else if (gesture.id != null) {
      const p = places().get(gesture.id)
      if (!p) return
      places().set(gesture.id, { x: p.x + dx / state.k, y: p.y + dy / state.k, pinned: true })
      paint(gesture.id)
    } else move(state.k, state.x + dx, state.y + dy)
  })
  const release = (e) => {
    pointers.delete(e.pointerId)
    if (!pointers.size) canvas.classList.remove("moving")
  }
  canvas.addEventListener("pointerup", release)
  canvas.addEventListener("pointercancel", release)
  canvas.addEventListener("pointerleave", () => {
    cancelAnimationFrame(hovering)
    hint()
  })
  const pick = (id) => {
    state.lit = true
    setActive(id)
    return onSelect(id)
  }
  // Clicks without a pointer come from assistive technology.
  const clicked = (e) => (e.detail && gesture?.moved ? null : owner(e.target))
  canvas.addEventListener("click", (e) => {
    const id = clicked(e)
    if (id != null) return pick(id)
    if (gesture?.moved) return
    state.lit = false
    highlight()
  })
  canvas.addEventListener("dblclick", (e) => {
    const id = clicked(e)
    if (id != null) onExpand(id)
  })
  stage.addEventListener(
    "wheel",
    (e) => {
      if (!e.ctrlKey && !isFull()) return
      e.preventDefault()
      const [x, y] = local(e)
      const delta = e.deltaY * (e.deltaMode ? 33 : 1)
      zoom(Math.exp(clamp(-delta * 0.01, -0.35, 0.35)), x - width / 2, y - height / 2)
    },
    { passive: false }
  )

  // Keyboard. One node at a time is part of the tab order.
  function setActive(id) {
    nodes.get(active)?.element.setAttribute("tabindex", -1)
    active = id
    nodes.get(id)?.element.setAttribute("tabindex", 0)
  }
  canvas.addEventListener("focusin", (e) => {
    const id = owner(e.target)
    if (id == null || !e.target.matches(":focus-visible")) return
    setActive(id)
    reveal(id)
    hintFocus(id)
  })
  canvas.addEventListener("focusout", () => hint())
  const arrows = { ArrowLeft: [-1, 0], ArrowRight: [1, 0], ArrowUp: [0, -1], ArrowDown: [0, 1] }
  canvas.addEventListener("keydown", (e) => {
    if (e.ctrlKey || e.metaKey || e.altKey || state.k == null) return
    const id = owner(e.target)
    const arrow = arrows[e.key]
    if (arrow && id == null) {
      const { k, x, y } = resting()
      move(k, x - arrow[0] * 60, y - arrow[1] * 60, true)
    } else if (arrow) {
      const p = places().get(id)
      let best = Infinity
      let next
      for (const other of nodes.keys()) {
        const q = places().get(other)
        const along = (q.x - p.x) * arrow[0] + (q.y - p.y) * arrow[1]
        const aside = Math.abs((q.x - p.x) * arrow[1]) + Math.abs((q.y - p.y) * arrow[0])
        if (other !== id && along > 0 && along >= aside / 2 && along + aside * 2 < best) {
          best = along + aside * 2
          next = other
        }
      }
      if (next != null) nodes.get(next).element.focus({ preventScroll: true })
    } else if ((e.key === "Enter" || e.key === " ") && id != null) pick(id)
    else if (e.key === "+" || e.key === "=") zoom(1.4, 0, 0, true)
    else if (e.key === "-") zoom(1 / 1.4, 0, 0, true)
    else if (e.key === "0") fit(true)
    else return
    e.preventDefault()
    if (id != null && !arrow) hintFocus(id)
  })

  new ResizeObserver(([entry]) => {
    width = entry.contentRect.width
    height = entry.contentRect.height
    if (!width) return
    if (state.k == null && nodes.size) fit()
    else paint()
  }).observe(canvas)

  async function arrange() {
    const token = ++run
    const stopped = () => token !== run || !element.isConnected
    const { nodes: items, links: lines } = data
    const target = places()
    if (items.some((n) => !target.has(n.nodeId))) {
      busy.hidden = items.length < 150
      const found =
        state.layout === "force"
          ? await forceLayout(items, lines, target, stopped)
          : layerLayout(items, lines, target, data.focus, data.dir)
      if (stopped() || !found) return
      for (const n of items)
        if (!target.has(n.nodeId)) {
          const p = found.get(n.nodeId)
          target.set(n.nodeId, { x: Math.round(p.x), y: Math.round(p.y) })
        }
    }
    busy.hidden = true
    build()
    if (state.k == null) fit()
  }
  return {
    element,
    // Draws new data. Nodes that already have a place keep it.
    show(next) {
      if (next.nodes !== data.nodes) {
        data = next
        drawn = arrange()
      }
      return drawn
    },
    select(id) {
      if (state.selected != null && state.selected !== id) state.lit = true
      state.selected = id
      highlight()
    },
    async center(id) {
      await drawn
      reveal(id, true)
    },
  }
}
