// A readable EXPLAIN result. The server prints one step per line, indented by its depth.
import { el, div, span, note, table, duration } from "./core.js"

const names = {
  AggregateExec: "Group and aggregate",
  AnalyzeExec: "Analyze",
  BoundedWindowAggExec: "Window function",
  CoalesceBatchesExec: "Collect rows",
  CoalescePartitionsExec: "Merge workers",
  CooperativeExec: "Yield to other work",
  CrossJoinExec: "Cross join",
  DataSourceExec: "Read values",
  EmptyExec: "No rows",
  FilterExec: "Filter",
  GlobalLimitExec: "Limit",
  HashJoinExec: "Join",
  InterleaveExec: "Union",
  LocalLimitExec: "Limit",
  NestedLoopJoinExec: "Join",
  PlaceholderRowExec: "One row",
  ProjectionExec: "Compute columns",
  RepartitionExec: "Split among workers",
  SortExec: "Sort",
  SortMergeJoinExec: "Join",
  SortPreservingMergeExec: "Merge sorted rows",
  StreamingTableExec: "Read",
  UnionExec: "Union",
  WindowAggExec: "Window function",
}
const units = { ns: 1e-6, µs: 1e-3, ms: 1, s: 1000, m: 60000, h: 3600000 }

function milliseconds(text) {
  if (!text) return null
  let total = 0
  for (const [, value, unit] of text.matchAll(/([\d.]+)(ns|µs|ms|s|m|h)/g)) total += value * units[unit]
  return total
}

export function planText(page) {
  if (page.columns.map((c) => c.name).join() !== "plan_type,plan") return null
  const row = page.rows.find(([kind]) => ["Plan with Metrics", "physical_plan"].includes(kind))
  return row ? row[1] : null
}

export function planSteps(text) {
  return text
    .split("\n")
    .filter((line) => line.trim())
    .map((line) => {
      const [, indent, kind, rest] = line.match(/^(\s*)(\w*)[:,]?\s*(.*)$/)
      const split = rest.lastIndexOf("metrics=[")
      const metrics = split < 0 ? "" : rest.slice(split)
      const metric = (name) => metrics.match(new RegExp("\\b" + name + "=([^,\\]]+)"))?.[1]
      const source = rest.match(/\btable=([^,]+)/)?.[1]
      return {
        depth: indent.length / 2,
        name: (names[kind] || kind) + (source ? " " + source : ""),
        kind,
        ms: milliseconds(metric("read_time") ?? metric("elapsed_compute")),
        rows: metric("output_rows"),
        selected: rest.match(/\bselected_by=\[([^\]]+)\]/)?.[1],
        details: (split < 0 ? rest : rest.slice(0, split)).replace(/,\s*$/, ""),
      }
    })
}

export function planView(text) {
  const steps = planSteps(text)
  const measured = steps.some((s) => s.ms != null)
  const total = steps.reduce((sum, s) => sum + (s.ms || 0), 0)
  const slowest = Math.max(...steps.map((s) => s.ms || 0))
  const rows = steps.map((s) => {
    const name = div("plan-step", el(s.ms && s.ms === slowest ? "strong" : "span", null, s.name))
    name.style.paddingLeft = Math.min(s.depth, 24) * 14 + "px"
    const details = span(
      "plan-details",
      s.selected && el("strong", null, "Selected by " + s.selected + " · "),
      s.kind + (s.details ? ": " + s.details : "")
    )
    details.title = s.details
    if (!measured) return [name, details]
    const share = total ? Math.round(((s.ms || 0) / total) * 100) : 0
    return [
      name,
      s.ms == null ? "—" : duration(s.ms),
      div(
        "plan-share",
        el("progress", { max: 100, value: share, "aria-label": "Share of " + s.name }),
        share + "%"
      ),
      s.rows || "—",
      details,
    ]
  })
  return [
    div(
      "plan-note",
      note(
        measured
          ? "Data flows from the bottom to the top. Times add up the work of all parallel workers, so they can exceed the run time of the query."
          : "Data flows from the bottom to the top. Use Explain to measure the time of each step."
      )
    ),
    table(measured ? ["Step", "Time", "Share", "Rows", "Details"] : ["Step", "Details"], rows, "plan"),
  ]
}
