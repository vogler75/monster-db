import {
  el,
  div,
  span,
  pill,
  mono,
  icon,
  tool,
  button,
  input,
  field,
  select,
  note,
  title,
  table,
  toast,
  dialog,
  empty,
  words,
  number,
  duration,
  types,
  api,
  can,
  change,
  pages,
  databases,
  databaseNotFound,
  notFound,
  explore,
  address,
  setAddress,
  state,
  quote,
  requestId,
  pause,
  wait,
} from "./core.js"
import { lineChart } from "./charts.js"
import { planText, planView } from "./plan.js"

const numeric = new Set(["INT32", "INT64", "UINT64", "FLOAT32", "FLOAT64", "DECIMAL"])
const languages = { SQL: "SQL", INFLUXQL: "InfluxQL", PROMQL: "PromQL" }
function download(content, filename) {
  const blob = new Blob([content], { type: "application/json;charset=utf-8" })
  const url = URL.createObjectURL(blob)
  const link = el("a", { href: url, download: filename })
  link.click()
  setTimeout(() => URL.revokeObjectURL(url), 2000)
}

// Never pass JSON numbers through Number. Keep source slices (including
// duplicate keys) and only construct the expanded tree nodes.
function documentTree(text) {
  const token =
    /\s*("(?:\\.|[^"\\])*"|-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?|true|false|null|[{}[\],:])/gy
  const next = () => {
    const m = token.exec(text)
    if (!m) throw Error("Invalid JSON token")
    return m[1]
  }
  function read(first, depth = 0) {
    if (depth > 128) throw Error("Document too deeply nested")
    if (first !== "{" && first !== "[") return first
    const entries = [],
      object = first === "{"
    const end = object ? "}" : "]"
    let t = next()
    if (t !== end)
      while (true) {
        let key = "[" + entries.length + "]"
        if (object) {
          key = t
          if (next() !== ":") throw Error("Invalid JSON object")
          t = next()
        }
        entries.push([key, read(t, depth + 1)])
        const sep = next()
        if (sep === end) break
        if (sep !== ",") throw Error("Invalid JSON separator")
        t = next()
      }
    return { entries, kind: object ? "Object" : "Array" }
  }
  function branch(label, doc, depth = 0) {
    const key = span("json-key", label)
    if (typeof doc === "string")
      return div("json-entry", key, span(doc.startsWith('"') ? "json-string" : "json-token", doc))
    const body = div("branches")
    const details = el(
      "details",
      { open: depth < 2 },
      el("summary", null, key, span("muted", doc.kind + " · " + number(doc.entries.length))),
      body
    )
    let offset = 0
    function more() {
      const entries = doc.entries.slice(offset, offset + 50)
      offset += entries.length
      body.append(...entries.map(([key, val]) => branch(key, val, depth + 1)))
      if (offset < doc.entries.length)
        body.append(
          button(
            "Show more",
            (e) => {
              e.currentTarget.remove()
              more()
            },
            "down",
            "small"
          )
        )
    }
    if (details.open) more()
    details.addEventListener("toggle", () => {
      if (details.open && !offset) more()
    })
    return details
  }
  return branch("$", read(next()))
}

function documentModal(column, raw) {
  const body = div("document")
  const rawTab = button("Raw", () => show(false), "code", "segment")
  const treeTab = button("Tree", () => show(true), "network", "segment")
  const show = (tree) => {
    rawTab.setAttribute("aria-pressed", String(!tree))
    treeTab.setAttribute("aria-pressed", String(tree))
    body.replaceChildren(tree ? documentTree(raw) : el("pre", null, raw))
  }
  show(false)
  dialog(
    column.name + " · " + column.dataType,
    [
      div(
        "results-tools",
        div("segments", rawTab, treeTab),
        div(
          "actions",
          button(
            "Copy",
            async () => {
              await navigator.clipboard.writeText(raw)
              toast("Document copied")
            },
            "copy",
            "small"
          ),
          button("Download JSON", () => download(raw, "document.json"), "download", "small")
        )
      ),
      body,
    ],
    { wide: true }
  )
}

function cells(page) {
  const head = page.columns.map((c) =>
    div("column-heading", el("strong", null, c.name), el("small", null, c.dataType))
  )
  const rows = page.rows.map((row) =>
    page.columns.map((c, i) => {
      const val = row[i]
      if (val == null) return span("sql-null", "NULL")
      if (c.dataType === "JSON" || c.dataType === "JSONB") {
        const preview = val.length > 135 ? val.slice(0, 132) + "…" : val
        return button(preview, () => documentModal(c, val), "code", "inline document-cell", {
          title: "Inspect " + c.name,
        })
      }
      return span(numeric.has(c.dataType) ? "numeric" : "text-cell", String(val))
    })
  )
  return [table(head, rows, "data"), !rows.length && empty("The query returned no rows.")]
}
function chartControl(page) {
  const cols = page.columns
  const timeCols = [],
    values = [],
    grouping = []
  cols.forEach((c, i) => {
    if (c.dataType === "TIMESTAMP_NS") timeCols.push([i, c.name])
    if (numeric.has(c.dataType)) values.push([i, c.name])
    if (c.dataType === "TEXT") grouping.push([i, c.name])
  })
  if (!timeCols.length || !values.length)
    return empty("A time chart requires a timestamp column and a numeric column.")
  const clock = select(timeCols, timeCols[0][0], { "aria-label": "Time column", onchange: draw })
  const value = select(values, values[0][0], { "aria-label": "Value column", onchange: draw })
  const tag = select([["", "No grouping"], ...grouping], grouping[0]?.[0] ?? "", {
    "aria-label": "Group by",
    onchange: draw,
  })
  const plot = div("chart-pane")
  function draw() {
    const groups = new Map()
    for (const row of page.rows) {
      const key = tag.value === "" ? cols[value.value].name : (row[tag.value] ?? "NULL")
      if (!groups.has(key)) groups.set(key, [])
      const raw = row[value.value],
        at = row[clock.value]
      const x = Date.parse(at)
      if (!Number.isNaN(x)) groups.get(key).push({ x, y: raw === null ? null : Number(raw), raw })
    }
    const series = Array.from(groups, ([name, points]) => ({
      name,
      points: points.sort((a, b) => a.x - b.x),
    }))
    plot.replaceChildren(
      series.length > 16
        ? empty("Filter the query to 16 series or fewer, or change the grouping.")
        : lineChart(series, { label: "Results on this page" })
    )
  }
  draw()
  return div(
    "chart-view",
    div("actions", field("Time", clock), field("Value", value), field("Group by", tag)),
    plot,
    note(
      "Chart of this page. The plot uses millisecond positions and approximate numeric coordinates. The table and export retain original cell values."
    )
  )
}

// Time on the server, without the way to the browser.
const elapsed = (job) =>
  job.startedAt && job.finishedAt ? Date.parse(job.finishedAt) - Date.parse(job.startedAt) : null
const took = (ms) => ms != null && pill(ms < 1 ? "< 1 ms" : duration(ms), "blue")

function showPage(target, job, page, trail, load) {
  const plan = planText(page)
  const body = div("page-data")
  const mode = target.dataset.mode || "table"
  const grid = button("Table", () => show("table"), "table", "segment")
  const graph = button("Chart", () => show("chart"), "chart", "segment")
  const steps = button("Plan", () => showPlan(true), "network", "segment")
  const text = button("Text", () => showPlan(false), "code", "segment")
  function showPlan(readable) {
    steps.setAttribute("aria-pressed", String(readable))
    text.setAttribute("aria-pressed", String(!readable))
    body.replaceChildren(
      ...(readable ? planView(plan) : [el("pre", { class: "plan-text", tabindex: 0 }, plan)])
    )
  }
  function show(next) {
    target.dataset.mode = next
    grid.setAttribute("aria-pressed", String(next === "table"))
    graph.setAttribute("aria-pressed", String(next === "chart"))
    body.replaceChildren(...(next === "table" ? cells(page).filter(Boolean) : [chartControl(page)]))
  }
  if (plan) showPlan(true)
  else show(mode)
  const prev = button(
    "Previous",
    (e) => wait(e.currentTarget, () => load(trail.slice(0, -1))),
    "back",
    "small",
    { disabled: trail.length < 2 }
  )
  const next = button(
    "Next",
    (e) => wait(e.currentTarget, () => load(trail.concat(page.pageInfo.endCursor))),
    "next",
    "small",
    { disabled: !page.pageInfo.hasNextPage }
  )
  const save = tool(
    "Export page",
    () =>
      download(
        JSON.stringify({ columns: page.columns, rows: page.rows }, null, 2),
        "monsterdb-results-" + trail.length + ".json"
      ),
    "download"
  )
  target.replaceChildren(
    div(
      "results-tools",
      div(
        "actions",
        el("h2", null, plan ? "Query plan" : "Results"),
        !plan && pill(number(job.rowsProduced) + " rows", "green"),
        took(elapsed(job)),
        job.truncated && pill("Result limit reached", "amber")
      ),
      div("actions", div("segments", plan ? [steps, text] : [grid, graph]), save)
    ),
    body,
    div(
      "page-controls",
      span("muted", "Snapshot " + job.readIndex + " · Node " + job.ownerNodeId),
      div("actions", prev, span("muted", "Page " + trail.length), next)
    )
  )
}

function parameters() {
  const values = []
  const list = div("params")
  function add(initial) {
    const name = mono("$" + (values.length + 1))
    const type = select(types, "TEXT", { "aria-label": "Parameter type" })
    const val = input({ placeholder: "Value", "aria-label": "Parameter value" })
    const missing = input({
      type: "checkbox",
      onchange: (e) => {
        val.disabled = e.target.checked
      },
    })
    const remove = () => {
      row.remove()
      values.splice(
        values.findIndex((p) => p.name === name),
        1
      )
      values.forEach((v, i) => {
        v.name.textContent = "$" + (i + 1)
      })
    }
    const row = div(
      "parameter",
      name,
      type,
      val,
      el("label", { class: "check" }, missing, "NULL"),
      tool("Remove parameter", remove, "close", "bare")
    )
    list.append(row)
    values.push({ name, type, val, missing })
    if (initial?.dataType) {
      type.value = initial.dataType
      val.value = initial.value ?? ""
      missing.checked = val.disabled = initial.value == null
    } else val.focus()
  }
  return {
    list,
    add,
    get: () =>
      values.map((p, i) => ({
        name: String(i + 1),
        dataType: p.type.value,
        value: p.missing.checked ? null : p.val.value,
      })),
  }
}

async function activeQueries() {
  const rows = await pages("RunningQueries", "activeQueries")
  dialog("Active queries", [
    rows.length
      ? table(
          ["Language", "Node", "Snapshot", "State", ""],
          rows.map((job) => [
            languages[job.language],
            job.ownerNodeId,
            job.readIndex,
            words(job.state),
            button(
              "Cancel",
              async () => {
                const r = await api("Cancel", { id: job.id })
                toast(words(r.cancelQuery.state))
                await activeQueries()
              },
              "stop",
              "small"
            ),
          ])
        )
      : empty("No queries currently running."),
    button("Refresh", activeQueries, "undo"),
  ])
}

const uncommented = (statement) => statement.replace(/--.*|\/\*[\s\S]*?\*\//g, " ").trim()
// Comments do not count. This only selects the wording, the server parses the statement.
function impact(statement) {
  const sql = uncommented(statement)
  const verb = sql.match(/^\w+/)?.[0].toUpperCase()
  if (verb === "DROP")
    return {
      danger: true,
      text: "This removes the object and any data it owns. External Parquet files are kept.",
    }
  if (["UPDATE", "DELETE"].includes(verb) && !/\bwhere\b/i.test(sql))
    return { danger: true, text: "There is no WHERE clause. This affects every row in the table." }
  if (verb === "DELETE")
    return { danger: true, text: "The matching rows are deleted. This cannot be undone." }
  return { danger: false, text: "This changes the database immediately." }
}

/** Statements to start with, for the requested table or the first one. */
async function loadExamples(requested) {
  const { tables, views } = state.missing ? { tables: [], views: [] } : await explore(state.db.id)
  const wanted = tables.find((t) => t.name === requested) || tables.find((t) => t.id === requested)
  const table = wanted || tables[0]
  const view = views.find((v) => v.tableId === table?.id) || views[0]
  const examples = {
    SQL: table
      ? "SELECT *\nFROM " + quote(table.name) + "\nLIMIT 100"
      : "SELECT current_database() AS database_name",
    INFLUXQL: view ? "SELECT * FROM " + quote(view.measurement) + " LIMIT 100" : "SHOW MEASUREMENTS",
    PROMQL: view?.fields[0] ? view.measurement + "_" + view.fields[0].alias : "readings_temperature",
  }
  return { examples, found: !requested || !!wanted }
}

/** Returns what to do when the address changes: the page stays and only the database follows. */
export async function editor(root, reload) {
  if (!state.databases.length) {
    root.replaceChildren(title("Query editor"), empty("Create a database to run queries."))
    return
  }
  // A statement handed over by the query log or a graph.
  const draft = state.draft
  const writable = can("DATA_WRITE")
  const requested = address().params.get("table")
  let { examples, found } = await loadExamples(requested)
  if (!root.isConnected) return
  let examplesOf = state.missing ? null : state.db.id
  state.draft = null
  const texts = { ...examples }
  let mode = draft?.language || "SQL",
    job,
    running = false,
    generation = 0
  if (draft) texts[mode] = draft.statement
  const lang = select(
    state.status.capabilities.languages.map((l) => [l, languages[l]]),
    mode,
    { "aria-label": "Query language", onchange: () => switchLanguage(lang.value) }
  )
  const text = el(
    "textarea",
    {
      class: "code-editor",
      "aria-label": "Statement",
      spellcheck: "false",
      autocorrect: "off",
      autocapitalize: "off",
      onkeydown: (e) => {
        if (e.key === "Enter" && (e.ctrlKey || e.metaKey)) {
          e.preventDefault()
          return run()
        }
      },
    },
    texts[mode]
  )
  const origin = div("result-origin")
  const results = div("", empty("Run a query to see results here."))
  // The database of the shown result, which stays when another one is selected.
  let source = null
  function showOrigin() {
    const selected = !state.missing && state.db.id === source?.id
    origin.replaceChildren(
      ...(source
        ? [
            icon("db", 15),
            span("", "Database ", el("strong", null, source.name)),
            ...(selected ? [] : [pill("Not the selected database", "amber")]),
          ]
        : [])
    )
  }
  const notice = div("editor-notice")
  const params = parameters()
  for (const p of draft?.parameters || []) params.add(p)
  const add = button("Parameter", params.add, "add", "bare")
  const limits = state.status.capabilities
  const at = input({
    placeholder: "Now or UTC time",
    title: "PromQL evaluation time in UTC, for example 2025-01-01T00:01:00Z",
    "aria-label": "Evaluation time",
    hidden: true,
  })
  const rows = input({
    type: "number",
    min: 1,
    max: limits.maxRows,
    value: Math.min(1000, limits.maxRows),
    required: true,
    "aria-label": "Maximum rows",
  })
  const timeout = input({
    type: "number",
    min: 1,
    max: limits.maxTimeoutMs,
    value: Math.min(10000, limits.maxTimeoutMs),
    required: true,
    "aria-label": "Timeout in milliseconds",
  })
  const runButton = button("Run query", () => run(), "start", "primary", { title: "Ctrl + Enter" })
  const explainButton = button("Explain", () => run(true), "network", "", {
    title: "Run the query and show the time of each step",
  })
  const cancel = button(
    "Cancel query",
    async () => {
      if (!job) return
      const response = await api("Cancel", { id: job.id })
      if (response.cancelQuery.state === "CANCELLED") toast("Query cancelled")
    },
    "stop",
    "destructive",
    { hidden: true }
  )
  const bar = div(
    "editor-tools",
    div("actions", lang, !writable && pill("Read only")),
    div("actions", button("Active queries", activeQueries, "pulse", "bare"))
  )
  const footer = div(
    "editor-tools footer",
    div("actions", add, at, el("label", null, "Rows ", rows), el("label", null, "Timeout (ms) ", timeout)),
    div("actions", span("hint", "Ctrl ↵"), cancel, explainButton, runButton)
  )
  const editorCard = div("card editor-card", bar, text, params.list, footer)
  root.replaceChildren(
    title(
      "Query editor",
      writable
        ? "Query with SQL, InfluxQL or PromQL. SQL can also change data."
        : "Read a consistent snapshot using SQL, InfluxQL or PromQL."
    ),
    notice,
    editorCard,
    div("card results", origin, results)
  )
  function showDatabase() {
    notice.replaceChildren(...(state.missing ? [databaseNotFound()] : []))
    // A table in the address is used once, also if the database is missing.
    setAddress({ db: state.missing ?? state.db.name })
    showOrigin()
    showOptions()
  }
  async function follow() {
    showDatabase()
    const db = state.db
    if (state.missing || db.id === examplesOf) return
    const { examples: next } = await loadExamples()
    if (state.missing || state.db.id !== db.id || !root.isConnected) return
    // Only an example that nobody edited changes with the database.
    texts[mode] = text.value
    for (const key of Object.keys(next)) if (texts[key] === examples[key]) texts[key] = next[key]
    if (text.value !== texts[mode]) text.value = texts[mode]
    examples = next
    examplesOf = db.id
  }
  function switchLanguage(next) {
    texts[mode] = text.value
    mode = next
    text.value = texts[mode]
    showOptions()
    text.focus()
  }
  function showOptions() {
    params.list.hidden = add.hidden = mode !== "SQL"
    at.hidden = mode !== "PROMQL"
    explainButton.hidden = mode !== "SQL" || running
    runButton.disabled = running || !!state.missing
    explainButton.disabled = !!state.missing
  }
  showDatabase()
  if (!found && !state.missing)
    notice.replaceChildren(
      notFound("Table", requested, "Open another table under Databases, or write a statement.")
    )
  let explained = false
  function failed(e) {
    results.replaceChildren(
      div(
        "query-failure",
        icon("alert", 21),
        div("", el("strong", null, e.code || "Query failed"), note(e.message)),
        job && took(elapsed(job)),
        button("Run again", () => run(explained), "undo")
      )
    )
  }
  function confirmChange({ databaseId, statement, parameters, timeoutMs }, db) {
    results.replaceChildren(empty("This statement changes the database. It has not run yet."))
    const { danger, text: effect } = impact(statement)
    dialog(
      "Run this change?",
      [note(effect), el("pre", { class: "statement" }, statement.trim()), note("Database " + db.name)],
      {
        ok: "Run change",
        danger,
        submit: async () => {
          const body = { databaseId, statement, parameters, timeoutMs }
          const begun = performance.now()
          const receipt = await change("RunStatement", body, { reload: false })
          const ms = performance.now() - begun
          const tag = receipt.commandTag
          results.replaceChildren(
            div(
              "results-tools",
              div("actions", el("h2", null, "Change applied"), tag && pill(tag, "green"), took(ms)),
              receipt.commitIndex && span("muted", "Commit " + receipt.commitIndex)
            )
          )
          toast("Change applied")
          // Offer new databases and leave a dropped one.
          const list = await databases()
          if (!state.missing && !list.some((d) => d.name === state.db.name)) setAddress({})
          await reload()
        },
      }
    )
  }
  async function run(explain = false) {
    if (running || state.missing) return
    if (!text.value.trim()) {
      text.focus()
      return
    }
    if (!rows.reportValidity() || !timeout.reportValidity()) return
    explained = explain
    const measure = explain && !/^explain\b/i.test(uncommented(text.value))
    const db = state.db
    const spec = {
      requestId: requestId(),
      databaseId: db.id,
      language: mode,
      statement: (measure ? "EXPLAIN ANALYZE " : "") + text.value,
      maxRows: Number(rows.value),
      timeoutMs: Number(timeout.value),
    }
    if (mode === "SQL") spec.parameters = params.get()
    if (mode === "PROMQL" && at.value.trim()) spec.evaluationTime = at.value.trim()
    const seq = ++generation
    running = true
    job = null
    source = db
    lang.disabled = true
    showOptions()
    showOrigin()
    results.replaceChildren(empty("Starting query…"))
    try {
      job = (await api("Execute", { input: spec })).startQuery
      runButton.hidden = true
      cancel.hidden = false
      const begun = performance.now()
      const progress = note()
      const tick = () => {
        progress.textContent =
          "Running on node " +
          job.ownerNodeId +
          " · Snapshot " +
          job.readIndex +
          " · " +
          Math.floor((performance.now() - begun) / 1000) +
          " s"
      }
      tick()
      results.replaceChildren(div("empty", progress))
      let delay = 50
      while (["RUNNING", "QUEUED"].includes(job.state)) {
        await pause(delay)
        if (!root.isConnected) return
        delay = Math.min(750, delay * 1.6)
        job = (await api("Poll", { id: job.id })).queryJob
        if (job) tick()
        if (!job) throw Error("Query no longer available. Run it again.")
      }
      if (job.state === "CANCELLED") {
        results.replaceChildren(empty("Query cancelled."))
        return
      }
      if (job.issue?.code === "25006" && can("DATA_WRITE")) {
        confirmChange(spec, db)
        return
      }
      if (job.state !== "SUCCEEDED") {
        failed(
          job.issue ||
            Error(job.state === "EXPIRED" ? "Result expired. Run the query again." : words(job.state))
        )
        return
      }
      const completed = job
      async function load(trail) {
        try {
          const { queryPage } = await api("Results", { id: completed.id, after: trail.at(-1) })
          if (generation === seq) showPage(results, completed, queryPage, trail, load)
        } catch (e) {
          if (generation === seq) failed(e)
        }
      }
      await load([null])
    } catch (e) {
      failed(e)
    } finally {
      running = false
      runButton.hidden = lang.disabled = false
      cancel.hidden = true
      showOptions()
    }
  }
  return follow
}
