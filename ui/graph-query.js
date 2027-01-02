import {
  api,
  dialog,
  button,
  div,
  el,
  span,
  field,
  input,
  select,
  tool,
  table,
  empty,
  note,
  mono,
  pill,
  icon,
  words,
  requestId,
  toast,
  state,
  visit,
  pause,
} from "./core.js"
import { lineChart } from "./charts.js"
import { isFull } from "./graph-view.js"

export async function execute(db, t, keep = () => true, onJob = () => {}, maxRows = 1000) {
  const timeoutMs = Math.min(30000, state.status.capabilities.maxTimeoutMs)
  const spec = {
    databaseId: db.id,
    language: t.language || "SQL",
    influxDatabase: t.influxDatabase,
    statement: t.statement,
    parameters: t.parameters || [],
    requestId: requestId(),
    maxRows: Math.min(maxRows, state.status.capabilities.maxRows),
    timeoutMs,
  }
  let job = (await api("Execute", { input: spec })).startQuery
  const id = job.id
  onJob(id)
  while (["RUNNING", "QUEUED"].includes(job.state)) {
    if (!keep()) {
      await api("Cancel", { id }).catch(() => {})
      return
    }
    await pause(100)
    job = (await api("Poll", { id })).queryJob
  }
  if (!keep()) return
  if (job.state !== "SUCCEEDED") throw Error(job.issue?.message || words(job.state))
  const result = async (after) => (await api("Results", { id, after })).queryPage
  const page = await result()
  return { job, page, result }
}

export function openSql(db, t) {
  state.draft = { language: "SQL", statement: t.statement, parameters: t.parameters }
  visit("query", { db: db.name })
}

async function copy(t) {
  if (navigator.clipboard) {
    await navigator.clipboard.writeText(t.statement)
  } else {
    const area = el("textarea", { class: "graph-clipboard", value: t.statement })
    document.body.append(area)
    area.select()
    const ok = document.execCommand("copy")
    area.remove()
    if (!ok) throw Error("Select the statement to copy it.")
  }
  toast("SQL copied. Parameter values are shown below the statement.")
}

const label = (v, count) => count + " " + v + (count === 1 ? "" : "s")
const value = (v) => (v == null ? "NULL" : String(v))
const unique = (items) => Array.from(new Set(items))
const buckets = [
  "1 second",
  "10 seconds",
  "30 seconds",
  "1 minute",
  "5 minutes",
  "15 minutes",
  "30 minutes",
  "1 hour",
  "1 day",
]
function typeName(field) {
  const match = /^signal_samples_decimal_(\d+)_(\d+)$/.exec(field.sampleRelation)
  return match ? "DECIMAL(" + match[1] + ", " + match[2] + ")" : field.valueType
}

function resultPanel(host, { page, job, result }, t, items, selected, current) {
  const samples = t.kind === "SAMPLES"
  const numeric = samples && (!["TEXT", "BOOLEAN"].includes(t.valueType) || t.aggregate === "COUNT")
  let unsafe = false
  let mode = numeric ? "Chart" : "Table"
  const names = new Map(items.map((item) => [item.id, item]))
  const duration = Date.parse(job.finishedAt) - Date.parse(job.startedAt)
  const rows = []
  const group = new Map()
  const signals = new Set()
  const devices = new Set()
  const all = div("graph-results")
  const bar = div("graph-tools")
  const contents = div("graph-plot")
  const availability = div("graph-availability")
  const more = button(
    "More results",
    async () => {
      more.disabled = true
      try {
        const data = await result(page.pageInfo.endCursor)
        if (!current()) return
        page = data
        add()
        render()
      } finally {
        more.disabled = false
      }
    },
    "down",
    "small"
  )
  const cols = page.columns.map((c) => c.name)
  const index = (name) => cols.indexOf(name)
  function add() {
    rows.push(...page.rows)
    for (const row of page.rows) {
      const signal = row[index("signal_id")],
        unit = row[index("unit")],
        key = row[index("series_key")]
      const owner = row[index("device_id")]
      signals.add(signal)
      if (owner) devices.add(owner)
      if (!samples) continue
      const id = JSON.stringify([signal, key, unit])
      let series = group.get(id)
      if (!series) {
        series = {
          unit,
          name: names.get(signal)?.name || signal,
          points: [],
          key,
          quantity: names.get(signal)?.quantity,
        }
        group.set(id, series)
      }
      if (numeric) {
        const raw = row[index("value")]
        const y = Number(raw)
        const significant = String(raw)
          .replace(/^[-+]?0*\.?0*/, "")
          .replace(".", "")
          .replace(/0+$/, "")
        if (
          !Number.isFinite(y) ||
          (["INT64", "UINT64", "DECIMAL"].includes(t.valueType) &&
            (Math.abs(y) > Number.MAX_SAFE_INTEGER || significant.length > 15))
        ) {
          unsafe = true
          mode = "Table"
        }
        series.points.push({ x: Date.parse(row[index("time")]), y })
      }
    }
    more.hidden = !page.pageInfo.hasNextPage
  }
  function render() {
    bar.replaceChildren(
      div(
        "actions",
        pill(label("row", Number(job.rowsProduced)), "green"),
        samples && pill(group.size + " series"),
        pill(label("signal", signals.size)),
        devices.size > 0 ? pill(label("device", devices.size)) : span("muted", ""),
        span("muted", duration + " ms · snapshot " + job.readIndex)
      ),
      div(
        "actions",
        div(
          "segments",
          ["Chart", "Table"].map((name) =>
            button(
              name,
              () => {
                mode = name
                render()
              },
              null,
              "segment",
              {
                "aria-pressed": String(mode === name),
                disabled: name === "Chart" && (!numeric || unsafe),
              }
            )
          )
        ),
        more
      )
    )
    let body
    if (!rows.length)
      body = empty(
        samples
          ? "No samples matched the time range, bindings and membership."
          : "No signals matched this inventory."
      )
    else if (mode === "Table")
      body = table(
        cols,
        rows.map((row) => row.map((v) => mono(value(v))))
      )
    else if (group.size > 40) body = empty("Choose up to 40 series for a chart, or view the table.")
    else {
      const charts = new Map()
      for (const series of group.values()) {
        const dim = JSON.stringify([series.unit, series.quantity])
        if (!charts.has(dim)) charts.set(dim, [])
        if (Array.from(group.values()).filter((s) => s.name === series.name).length > 1)
          series.name += " · " + String(series.key).slice(-18)
        charts.get(dim).push(series)
      }
      body = div(
        "stack",
        Array.from(charts.values(), (series) =>
          div(
            "graph-series",
            div(
              "actions",
              icon("pulse"),
              el("strong", null, series[0].quantity || "Signal"),
              pill(t.aggregate === "COUNT" ? "points" : series[0].unit || "unitless", "blue")
            ),
            lineChart(series, {
              unit: t.aggregate === "COUNT" ? "" : series[0].unit,
              label: "Graph " + t.aggregate.toLowerCase() + " values",
            })
          )
        )
      )
    }
    contents.replaceChildren(body)
    availability.replaceChildren()
    // A series on a later page is not silent. Only report absence for
    // requested, loaded inventory rows once the sample job is complete.
    if (unsafe)
      availability.append(note("The chart would round these values. The table shows their full precision."))
    if (samples && !page.pageInfo.hasNextPage && !job.truncated) {
      const silent = items.filter(
        (item) =>
          item.status === "BOUND" &&
          item.sampleRelation === t.sampleRelation &&
          (!selected.size || selected.has(item.id)) &&
          !signals.has(item.id)
      )
      if (silent.length)
        availability.append(
          el(
            "details",
            { class: "graph-matches" },
            el(
              "summary",
              null,
              "No data in this window · " +
                silent.length +
                " loaded " +
                (silent.length === 1 ? "signal" : "signals")
            ),
            table(
              ["Signal", "ID", "Status"],
              silent.map((item) => [item.name, mono(item.id), pill("NO_DATA", "amber")])
            )
          )
        )
    }
  }
  add()
  render()
  all.append(
    bar,
    contents,
    availability,
    note(
      "Counts and charts use loaded rows. The table retains full precision." +
        (job.truncated ? " Result limit reached. Narrow the window or use the editor." : "")
    )
  )
  host.replaceChildren(all)
}

export function graphQueries(ctx) {
  const { db, prefs, query } = ctx
  let host,
    runId = 0,
    jobId
  const now = Date.now()
  prefs.start ??= new Date(now - 3600000).toISOString()
  prefs.end ??= new Date(now).toISOString()
  prefs.bucket ??= "1 minute"
  prefs.aggregate ??= "AUTO"
  prefs.freeze ??= false
  let request = null
  function mount(el) {
    host = el
    render()
  }
  function add(n) {
    const same = prefs.roots.some((r) => r.nodeId === n.nodeId && r.graphId === n.graphId)
    if (!same) {
      if (prefs.roots.length >= 16) throw Error("A selection supports 16 roots.")
      prefs.roots.push({ ...ctx.selector(n), name: n.name, definitionId: ctx.g.id })
      render()
      if (isFull()) toast("Added to the query. Leave full screen to run it.")
    } else {
      const current = prefs.roots.find((r) => r.nodeId === n.nodeId && r.graphId === n.graphId)
      configure(current)
    }
    host.scrollIntoView({ block: "nearest" })
  }
  function configure(root) {
    const dir = select(
      [
        ["OUT", "Outgoing"],
        ["IN", "Incoming"],
        ["BOTH", "Both directions"],
      ],
      root.direction || "OUT",
      { "aria-label": "Query direction" }
    )
    const kinds = input({
      value: root.edgeKinds.join(", "),
      placeholder: "All edge kinds",
      "aria-label": "Query edge kinds",
    })
    const depth = input({
      type: "number",
      min: 1,
      max: 32,
      value: root.maxDepth || "",
      placeholder: "All up to 32",
      "aria-label": "Query depth",
    })
    dialog(
      "Query from " + root.name,
      [
        note("These settings apply to this group in the selection."),
        field("Direction", dir),
        field("Maximum hops", depth, "Leave blank to require all reachable signals within 32 hops."),
        field("Edge kinds", kinds, "Separate multiple kinds with commas."),
      ],
      {
        ok: "Update group",
        submit: () => {
          const edgeKinds = unique(
            kinds.value
              .split(",")
              .map((k) => k.trim())
              .filter(Boolean)
          )
          if (edgeKinds.length > 16) throw Error("Choose up to 16 edge kinds.")
          Object.assign(root, {
            edgeKinds,
            direction: dir.value,
            maxDepth: depth.value ? +depth.value : undefined,
          })
          render()
        },
      }
    )
  }
  function cancel() {
    runId++
    if (jobId) api("Cancel", { id: jobId }).catch(() => {})
    jobId = undefined
  }
  function render() {
    cancel()
    const roots = prefs.roots
    if (!roots.length) {
      host.replaceChildren(
        div(
          "graph-empty-query",
          icon("chart", 22),
          div(
            "",
            el("strong", null, "Query across graphs"),
            note("Add a room or sensor group. Switch graphs to combine it with another selection.")
          )
        )
      )
      return
    }
    const combine = select(
      [
        ["ALL", "All groups · intersection"],
        ["ANY", "Any group · union"],
      ],
      prefs.combine,
      {
        "aria-label": "Combine groups",
        onchange: () => {
          prefs.combine = combine.value
          render()
        },
      }
    )
    const chips = div(
      "actions",
      roots.map((r, i) =>
        span(
          "graph-chip",
          button(r.graphId + " / " + r.name, () => ctx.go(r.graphId, r.nodeId), "graph", "bare small"),
          (r.direction !== "OUT" || r.maxDepth || r.edgeKinds.length > 0) &&
            note(
              [r.direction, r.maxDepth && r.maxDepth + " hops", ...r.edgeKinds].filter(Boolean).join(" · ")
            ),
          tool("Configure " + r.name, () => configure(r), "filter", "bare"),
          tool(
            "Remove " + r.name,
            () => {
              roots.splice(i, 1)
              render()
            },
            "close",
            "bare"
          )
        )
      )
    )
    const start = input({ value: prefs.start, "aria-label": "Window start UTC" })
    const end = input({ value: prefs.end, "aria-label": "Window end UTC" })
    const freeze = select(
      [
        ["sample", "At sample time"],
        ["frozen", "Freeze at browse time"],
      ],
      prefs.freeze ? "frozen" : "sample",
      { "aria-label": "Membership" }
    )
    const bucket = select(buckets, prefs.bucket, { "aria-label": "Time bucket" })
    const agg = select(
      [
        ["AUTO", "Auto"],
        ["AVG", "Mean"],
        ["RAW", "Raw samples"],
        ["LATEST", "Last seen"],
        ["COUNT", "Count"],
        ["MIN", "Minimum"],
        ["MAX", "Maximum"],
        ["SUM", "Sum"],
      ],
      prefs.aggregate,
      { "aria-label": "Aggregate" }
    )
    const report = div("graph-report")
    const output = div("graph-output")
    const work = div("graph-progress")
    const meta = div("graph-query-meta")
    const filters = div("actions graph-fields")
    const outputControls = div("actions")
    const ddl = el("details", { class: "graph-sql" })
    let template,
      selection,
      inventory = [],
      selected = new Set()
    function invalidate() {
      cancel()
      request = null
      template = null
      report.replaceChildren()
      meta.replaceChildren()
      work.replaceChildren()
      output.replaceChildren()
      outputControls.replaceChildren()
      filters.replaceChildren()
      ddl.hidden = true
      selection = null
    }
    for (const control of [start, end, freeze, bucket, agg])
      control.addEventListener("input", () => {
        Object.assign(prefs, {
          start: start.value,
          end: end.value,
          bucket: bucket.value,
          aggregate: agg.value,
          freeze: freeze.value === "frozen",
        })
        selected.clear()
        invalidate()
      })
    function parameters() {
      if (!start.value.trim() || !end.value.trim()) throw Error("Specify both UTC bounds.")
      const a = {
        selectors: roots.map(({ graphId, nodeId, direction, edgeKinds, maxDepth }) => ({
          graphId,
          nodeId,
          direction,
          edgeKinds,
          maxDepth,
        })),
        combine: combine.value,
        start: start.value.trim(),
        end: end.value.trim(),
        bucket: bucket.value,
      }
      if (freeze.value === "frozen") a.freezeAt = prefs.asOf || ctx.at
      if (agg.value !== "AUTO") a.aggregate = agg.value
      if (selected.size) a.signalIds = [...selected]
      return a
    }
    function showSql(t) {
      template = t
      output.replaceChildren()
      ddl.hidden = false
      ddl.replaceChildren(
        el("summary", null, "SQL / PGQ · " + t.parameters.length + " parameters"),
        el("pre", { class: "graph-code" }, t.statement),
        table(
          ["Parameter", "Type", "Value"],
          t.parameters.map((p) => [p.name, p.dataType, mono(value(p.value))])
        )
      )
    }
    function rowsOf(data) {
      inventory.push(...data.items)
      report.replaceChildren(
        div(
          "graph-tools",
          div(
            "graph-totals",
            span("", el("strong", null, data.signalCount), data.signalCount === 1 ? " signal" : " signals"),
            span("", el("strong", null, data.deviceCount), data.deviceCount === 1 ? " device" : " devices"),
            data.unmappedCount ? pill(data.unmappedCount + " unmapped", "amber") : span("", "")
          ),
          span("muted", data.start + " → " + data.end)
        ),
        ...data.warnings.map((x) => note(x))
      )
      if (!data.signalCount) {
        report.append(empty("No signals belonged to this selection during the interval."))
        return
      }
      const content = el(
        "details",
        { class: "graph-matches" },
        el("summary", null, "Matched signals and paths · " + inventory.length + " loaded")
      )
      const rows = inventory.map((item) => {
        const pick = input({
          type: "checkbox",
          checked: selected.has(item.id),
          "aria-label": "Include " + item.name,
          onchange: () => {
            if (pick.checked) selected.add(item.id)
            else selected.delete(item.id)
            cancel()
            output.replaceChildren()
            ddl.hidden = true
            outputControls.replaceChildren(button("Update selection", resolveSelection, "undo", "small"))
          },
        })
        return [
          pick,
          div("", item.name, note(item.id + " · " + typeName(item))),
          item.unit || "—",
          item.deviceIds.join(", ") || "—",
          item.status,
          div(
            "",
            item.paths.map((p) =>
              note(
                p.graphId +
                  " / " +
                  p.pathNames.join(" / ") +
                  " · " +
                  p.validFrom +
                  " → " +
                  (p.validTo || "open")
              )
            ),
            item.intervals.map((w) => note("Selected " + w.validFrom + " → " + (w.validTo || "open")))
          ),
        ]
      })
      content.append(
        note(
          "Check individual channels to restrict the chart. With none checked, it uses the full selection across all pages."
        ),
        table(["Use", "Signal", "Unit", "Device", "Status", "Effective paths"], rows)
      )
      if (data.pageInfo.hasNextPage)
        content.append(
          button(
            "More matches",
            async () => {
              const serial = runId
              const next = await query("ResolveGraph", { ...request, after: data.pageInfo.endCursor })
              if (serial !== runId) return
              rowsOf(next)
              report.querySelector("details").open = true
            },
            "down",
            "small"
          )
        )
      report.append(content)
    }
    async function resolveSelection() {
      invalidate()
      const serial = runId
      request = parameters()
      work.replaceChildren(note("Checking signals and memberships…"))
      try {
        const data = await query("ResolveGraph", request)
        if (serial !== runId || !ctx.fresh()) return
        selection = data
        inventory = []
        rowsOf(data)
        meta.replaceChildren(
          note(
            data.freezeAt
              ? "Membership frozen at " + data.freezeAt + " UTC. Binding dates follow samples."
              : "Each reading uses membership and source bindings at its own timestamp."
          )
        )
        if (!data.templates.length) return
        const options = data.templates.map((t, i) => [
          String(i),
          t.kind === "INVENTORY" ? "Inventory" : typeName(t) + " · " + t.aggregate,
        ])
        const type = select(options, data.templates.length > 1 ? "1" : "0", {
          "aria-label": "Query output",
          onchange: () => {
            cancel()
            work.replaceChildren()
            showSql(data.templates[Number(type.value)])
          },
        })
        showSql(data.templates[Number(type.value)])
        const chart = button("Run query", run, "start", "primary small")
        outputControls.replaceChildren(
          type,
          chart,
          button("Open SQL", () => openSql(db, template), "console", "small"),
          button(
            "Explain",
            () => openSql(db, { ...template, statement: "EXPLAIN " + template.statement }),
            "code",
            "small"
          ),
          tool("Copy SQL", () => copy(template), "copy", "bare")
        )
        if (!data.templates.some((t) => t.kind === "SAMPLES") && data.signalCount)
          meta.append(note("There are no bound channels for this selection."))
      } finally {
        if (runId === serial) work.replaceChildren()
      }
    }
    async function run() {
      if (!template) return
      cancel()
      const t = template,
        serial = runId
      const current = () => runId === serial && host.isConnected
      output.replaceChildren()
      work.replaceChildren(
        note("Running SQL…"),
        button(
          "Cancel query",
          () => {
            cancel()
            work.replaceChildren(note("Cancelled."))
          },
          "stop",
          "small"
        )
      )
      try {
        const data = await execute(db, t, current, (id) => {
          if (current()) jobId = id
        })
        if (!current() || !data) return
        const check = await query("ResolveGraph", { ...request, first: 1 })
        if (!current()) return
        if (selection.revision !== check.revision) {
          invalidate()
          work.replaceChildren(note("The graph changed. Resolve again to get the current selection."))
          return
        }
        resultPanel(output, data, t, inventory, new Set(selected), current)
      } finally {
        if (current()) {
          jobId = null
          work.replaceChildren()
        }
      }
    }
    ddl.hidden = true
    const presets = select(
      [
        ["", "Custom"],
        ["60", "Last hour"],
        ["1440", "Last day"],
      ],
      "",
      {
        "aria-label": "Quick range",
        onchange: () => {
          if (!presets.value) return
          const end = Date.now()
          prefs.start = new Date(end - Number(presets.value) * 60000).toISOString()
          prefs.end = new Date(end).toISOString()
          render()
        },
      }
    )
    host.replaceChildren(
      div(
        "card graph-composer",
        div(
          "graph-tools",
          div("actions", icon("chart"), el("h2", null, "Query signals")),
          div(
            "actions",
            combine,
            button(
              "Clear",
              () => {
                prefs.roots = []
                render()
              },
              null,
              "bare small"
            )
          )
        ),
        chips,
        div(
          "graph-period",
          field("From · UTC", start),
          field("Until · exclusive", end),
          field("Range", presets)
        ),
        div(
          "graph-combine",
          field("Membership", freeze),
          field("Bucket", bucket),
          field("Aggregate", agg),
          button("Resolve", resolveSelection, "search", "primary")
        ),
        work,
        report,
        meta,
        filters,
        outputControls,
        ddl,
        output
      )
    )
  }
  return { mount, add }
}
