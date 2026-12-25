import { div, el, span, svg, number, empty } from "./core.js"

let nextChart = 0
const colors = ["#078872", "#536bdb", "#d68127", "#9964c8", "#ce4e68", "#137baa", "#588337", "#a96447"]
function pointLabel(stamp, spanMs) {
  const d = new Date(stamp).toISOString()
  if (spanMs > 2 * 86400000) return d.slice(5, 10) + " " + d.slice(11, 16)
  if (spanMs < 2000) return d.slice(11, 23)
  return d.slice(11, 19)
}
export function lineChart(
  series,
  { unit = "", format = number, zero = false, range, label = "Time series", legend = true } = {}
) {
  const all = series.flatMap((s) => s.points).filter((p) => Number.isFinite(p.x) && Number.isFinite(p.y))
  if (!all.length) return empty("No samples in this interval.")
  let min = Infinity,
    max = -Infinity,
    start = Infinity,
    end = -Infinity
  for (const s of series)
    for (const { x, y } of s.points) {
      if (Number.isFinite(y)) {
        min = Math.min(y, min)
        max = Math.max(y, max)
      }
      if (Number.isFinite(x)) {
        start = Math.min(x, start)
        end = Math.max(x, end)
      }
    }
  if (range) [start, end] = range
  if (end === start) {
    start -= 30000
    end += 30000
  }
  if (zero && min > 0) min = 0
  if (min === max) {
    const delta = Math.max(1, Math.abs(max) * 0.05)
    if (!zero || min < 0) min -= delta
    max += delta
  } else {
    const pad = (max - min) * 0.09
    if (min !== 0) min -= pad
    if (max !== 0) max += pad
  }
  const id = "g" + nextChart++
  const focus = div("chart-readout")
  const keys = series.map((s, i) =>
    span(
      "legend-key",
      svg(
        "svg",
        { width: 11, height: 11 },
        svg("circle", { cx: 5.5, cy: 5.5, r: 4.5, fill: colors[i % colors.length] })
      ),
      s.name
    )
  )
  const plot = div("plot")
  const chart = div("chart", plot, legend && div("legend", keys), focus)
  let current = all.length - 1
  const sorted = [...all].sort((a, b) => a.x - b.x)
  function draw() {
    const w = plot.clientWidth
    if (!w) return
    const h = plot.clientHeight,
      left = Math.min(90, Math.max(46, 8 + Math.max(format(min).length, format(max).length) * 7)),
      right = 18,
      top = 13,
      bottom = h - 29
    const X = (x) => left + ((x - start) / (end - start)) * (w - left - right)
    const Y = (y) => bottom - ((y - min) / (max - min)) * (bottom - top)
    const ticks = [],
      points = []
    for (let i = 0; i < 5; i++) {
      const n = min + ((max - min) * i) / 4,
        y = Y(n)
      ticks.push(
        svg("path", { d: "M" + left + " " + y + " H" + (w - right), class: "gridline" }),
        svg("text", { x: left - 10, y: y + 4, "text-anchor": "end" }, format(n))
      )
    }
    const count = Math.max(1, Math.floor((w - left - right) / (end - start > 2 * 86400000 ? 108 : 88)))
    for (let i = 0; i <= count; i++) {
      const x = start + ((end - start) * i) / count
      ticks.push(
        svg(
          "text",
          { x: X(x), y: h - 5, "text-anchor": i === 0 ? "start" : i === count ? "end" : "middle" },
          pointLabel(x, end - start)
        )
      )
    }
    const defs = svg(
      "defs",
      {},
      svg(
        "linearGradient",
        { id, x1: "0", x2: "0", y1: "0", y2: "1" },
        svg("stop", { offset: "0%", "stop-color": colors[0], "stop-opacity": 0.18 }),
        svg("stop", { offset: "100%", "stop-color": colors[0], "stop-opacity": 0.012 })
      )
    )
    series.forEach((s, i) => {
      const color = colors[i % colors.length]
      let line = []
      function flush() {
        if (!line.length) return
        const d = "M" + line.map((p) => X(p.x) + " " + Y(p.y)).join(" L")
        if (series.length === 1 && line.length > 1) {
          points.push(
            svg("path", { d: d + " V" + bottom + " H" + X(line[0].x) + " Z", fill: "url(#" + id + ")" })
          )
        }
        points.push(
          svg("path", { d, stroke: color, fill: "none", "stroke-width": 2.25, "stroke-linejoin": "round" })
        )
        if (line.length <= 24)
          for (const p of line)
            points.push(
              svg("circle", {
                cx: X(p.x),
                cy: Y(p.y),
                r: 3.6,
                fill: color,
                stroke: "#fff",
                "stroke-width": 1.5,
              })
            )
        line = []
      }
      for (const p of s.points) {
        if (!Number.isFinite(p.y) || !Number.isFinite(p.x)) flush()
        else line.push(p)
      }
      flush()
    })
    const guide = svg("g", {})
    const graph = svg(
      "svg",
      {
        width: w,
        height: h,
        tabindex: 0,
        role: "img",
        "aria-label": label + ". Use arrow keys to inspect values.",
      },
      defs,
      ticks,
      points,
      guide
    )
    function place() {
      const x = sorted[current].x
      guide.replaceChildren(svg("path", { d: "M" + X(x) + " " + top + " V" + bottom, class: "guide" }))
      const readout = [span("muted", pointLabel(x, end - start) + " UTC")]
      series.forEach((s, i) => {
        const point = s.points.find((p) => p.x === x)
        if (!point || !Number.isFinite(point.y)) return
        guide.append(
          svg("circle", {
            cx: X(x),
            cy: Y(point.y),
            r: 4.5,
            fill: colors[i % colors.length],
            stroke: "white",
            "stroke-width": 1.5,
          })
        )
        readout.push(span("", s.name + " ", el("strong", null, point.raw ?? format(point.y), unit)))
      })
      focus.replaceChildren(...readout)
    }
    graph.addEventListener("pointermove", (e) => {
      const at =
        start + ((e.clientX - graph.getBoundingClientRect().left - left) / (w - left - right)) * (end - start)
      let best = Infinity
      sorted.forEach((p, i) => {
        const d = Math.abs(p.x - at)
        if (d < best) {
          best = d
          current = i
        }
      })
      place()
    })
    graph.addEventListener("keydown", (e) => {
      if (!["ArrowLeft", "ArrowRight"].includes(e.key)) return
      e.preventDefault()
      const delta = e.key === "ArrowLeft" ? -1 : 1,
        prev = sorted[current].x
      while (sorted[current + delta] && sorted[current].x === prev) current += delta
      place()
    })
    plot.replaceChildren(graph)
    place()
  }
  const observer = new ResizeObserver(() => {
    if (!plot.isConnected) observer.disconnect()
    else draw()
  })
  observer.observe(plot)
  return chart
}
