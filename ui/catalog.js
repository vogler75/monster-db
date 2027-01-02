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
  section,
  table,
  toast,
  dialog,
  empty,
  bytes,
  words,
  number,
  quote,
  types,
  api,
  change,
  databaseNotFound,
  notFound,
  explore,
  address,
  setAddress,
  visit,
  state,
  can,
} from "./core.js"
import { automaticMerges } from "./compaction.js"
import { exportRange, parquetFiles, rowsOverTime } from "./storage.js"

let shown,
  current,
  // The tab that the user has opened last, also for the next table.
  view = null,
  search = "",
  shownKind = "ALL"
const targets = { DATABASE: "Whole database", TABLE: "One table", QUERY: "Read-only query" }
const editable = () => {
  const p = state.status.activeActive
  return can("CATALOG_WRITE") && (!p || (p.nodeId === p.catalogOwnerId && p.connected))
}
const droppable = (external = false) => {
  const p = state.status.activeActive
  return can("CATALOG_DROP") && (!p || (external && p.nodeId === p.catalogOwnerId && p.connected))
}
const identifier = (placeholder, value = "") =>
  input({ placeholder, value, required: true, maxlength: 128, spellcheck: false })

/** Shows one of several groups of sections. A group is built when it first opens, and then stays. */
function tabbed(list, active, onPick) {
  const built = new Map()
  const panels = div("")
  const bar = div("tabs")
  bar.setAttribute("role", "tablist")
  bar.setAttribute("aria-label", "Table details")
  function show(id) {
    if (!built.has(id)) {
      const panel = div(
        "stack",
        ...list
          .find((t) => t.id === id)
          .build()
          .filter(Boolean)
      )
      panel.id = "tab-panel-" + id
      panel.setAttribute("role", "tabpanel")
      panel.setAttribute("aria-labelledby", "tab-" + id)
      built.set(id, panel)
      panels.append(panel)
    }
    for (const [key, panel] of built) panel.hidden = key !== id
    for (const tab of bar.children) {
      const selected = tab.id === "tab-" + id
      tab.setAttribute("aria-selected", String(selected))
      tab.tabIndex = selected ? 0 : -1
      // Only an open panel exists for certain.
      if (selected) tab.setAttribute("aria-controls", "tab-panel-" + id)
      else tab.removeAttribute("aria-controls")
    }
  }
  function pick(id) {
    show(id)
    onPick(id)
  }
  bar.append(
    ...list.map(({ id, name, count }) =>
      button([name, count > 0 && span("tab-count", number(count))], () => pick(id), null, "tab", {
        id: "tab-" + id,
        role: "tab",
      })
    )
  )
  bar.addEventListener("keydown", (e) => {
    // Such as Alt and an arrow for Back.
    if (e.altKey || e.ctrlKey || e.metaKey) return
    const at = list.findIndex((t) => "tab-" + t.id === document.activeElement?.id)
    const to = {
      ArrowRight: (at + 1) % list.length,
      ArrowLeft: (at + list.length - 1) % list.length,
      Home: 0,
      End: list.length - 1,
    }[e.key]
    if (at < 0 || to === undefined) return
    e.preventDefault()
    pick(list[to].id)
    bar.children[to].focus()
  })
  show(active)
  return [bar, panels]
}

/** Settings of a time series. They apply from now on and start no merge. */
function tableSettings(db, t, { mergePeriod: period, mergeAfterDays: after }, reload, merged) {
  const choices = { DAY: "One file per day", MONTH: "Shared files per month" }
  const age = (days) => (days === 0 ? "as soon as a day is finished" : "after " + plural(days, "day"))
  const plural = (n, word) => n + " " + word + (n === 1 ? "" : "s")
  function edit() {
    const choice = select(Object.entries(choices), period)
    const days = input({ type: "number", min: 0, max: 3650, step: 1, required: true, value: after })
    const effect = note()
    const statement = el("pre", { class: "statement" })
    const describe = () => {
      effect.textContent =
        choice.value === "MONTH"
          ? "Each finished day joins an ordinary Parquet file of up to 128 MiB for its month. This includes days that already exist."
          : "Each finished day gets a file of its own. Files that already contain a month stay as they are."
      statement.textContent =
        "ALTER TABLE " +
        quote(t.name) +
        " SET (merge_period = '" +
        choice.value.toLowerCase() +
        "', merge_after = '" +
        plural(Number(days.value), "day") +
        "')"
    }
    choice.addEventListener("change", describe)
    days.addEventListener("input", describe)
    describe()
    dialog(
      "Automatic merging",
      [
        field("Live data of finished days", choice),
        field(
          "Wait this many days",
          days,
          "0 merges a day about an hour after it ends. Choose more if values of past days often arrive late."
        ),
        effect,
        note(
          "Version 0.7.0 and older cannot open the database once you use files per month or a waiting time. Make a backup first."
        ),
        statement,
      ],
      {
        ok: "Save setting",
        submit: async () => {
          if (choice.value === period && Number(days.value) === after) return
          const body = {
            databaseId: db.id,
            statement: statement.textContent,
            parameters: [],
            timeoutMs: 10000,
          }
          await change("RunStatement", body, { reload: false })
          toast("Setting saved")
          await reload()
        },
      }
    )
  }
  return section(
    "Table settings",
    div(
      "table-setting",
      div(
        "",
        el("strong", null, "Automatic merging"),
        note(
          "How the server stores live data once a day is finished. Bulk uploads are not affected. To merge existing files yourself, open Parquet files below."
        )
      ),
      div("setting-value", el("strong", null, choices[period]), note(age(after))),
      editable() && button("Change", edit, null, "small", { "aria-label": "Change automatic merging" }),
      automaticMerges(t.id, merged)
    )
  )
}

function createDb() {
  const name = identifier("production")
  dialog("Create database", [field("Database name", name)], {
    ok: "Create database",
    submit: async () => {
      await change("NewDatabase", { name: name.value.trim() })
      shownKind = "ALL"
      visit("databases", { db: name.value.trim() })
      toast("Created " + name.value)
    },
  })
}

const policies = [
  ["NULL_VALUE", "SQL NULL"],
  ["ERROR", "Reject write"],
]
function columnControl(series, initial, remove, adding) {
  const name = identifier("e.g. pressure", initial.name)
  const type = select(types, initial.dataType || "TEXT")
  const role = select(
    series
      ? adding
        ? [["FIELD", "Field"]]
        : [
            ["TIME", "Time"],
            ["TAG", "Tag"],
            ["FIELD", "Field"],
          ]
      : adding
        ? [["ATTRIBUTE", "Attribute"]]
        : [
            ["ATTRIBUTE", "Attribute"],
            ["PRIMARY", "Primary key"],
          ],
    initial.role || (series ? "FIELD" : "ATTRIBUTE")
  )
  const allow = input({ type: "checkbox", checked: initial.nullable !== false })
  const generated = input({ type: "checkbox", checked: !!initial.generatedJson })
  const source = input({ placeholder: "payload", value: initial.generatedJson?.sourceColumn || "" })
  const path = input({ placeholder: "$.data.temperature", value: initial.generatedJson?.path || "" })
  const onEmpty = select(policies, "NULL_VALUE")
  const onError = select(policies, "NULL_VALUE")
  const expression = div(
    "projection",
    field("Source column", source),
    field("JSON path", path),
    field("Missing value", onEmpty),
    field("Invalid value", onError)
  )
  function update() {
    const fixed = ["TIME", "TAG"].includes(role.value)
    if (fixed) type.value = role.value === "TIME" ? "TIMESTAMP_NS" : "TEXT"
    type.disabled = fixed
    allow.disabled = ["TIME", "PRIMARY"].includes(role.value)
    if (allow.disabled) allow.checked = false
    generated.disabled = fixed || role.value === "PRIMARY" || ["JSON", "JSONB"].includes(type.value)
    if (generated.disabled) generated.checked = false
    expression.hidden = !generated.checked
    source.required = path.required = generated.checked
  }
  for (const n of [role, type, generated]) n.addEventListener("change", update)
  update()
  const check = (name, box) => el("label", { class: "check" }, box, name)
  const wrapper = div(
    "column-control",
    div(
      "column-fields",
      field("Column name", name),
      field("Data type", type),
      field("Role", role),
      div("column-checks", check("Nullable", allow), check("From JSON", generated)),
      remove && tool("Remove column", () => remove(wrapper), "close", "bare")
    ),
    expression
  )
  return {
    wrapper,
    name,
    value: () => {
      const column = {
        name: name.value.trim(),
        dataType: type.value,
        role: role.value === "PRIMARY" ? "ATTRIBUTE" : role.value,
        nullable: allow.checked,
      }
      if (generated.checked)
        column.generatedJson = {
          sourceColumn: source.value.trim(),
          path: path.value.trim(),
          onEmpty: onEmpty.value,
          onError: onError.value,
        }
      return { primary: role.value === "PRIMARY", column }
    },
  }
}
function graphLink(source) {
  return button("Used in graphs", () => visit("graphs", { db: state.db.name, source }), "graph", "small")
}
function defineTable(db, source, reload) {
  const adding = !!source
  const name = identifier("e.g. telemetry")
  const kind = select(
    [
      ["RELATIONAL", "Relational"],
      ["TIME_SERIES", "Time series"],
    ],
    source?.kind || "RELATIONAL"
  )
  const columns = div("column-list")
  let rows = []
  function remove(wrapper) {
    if (rows.length === 1) throw Error("Keep at least one column.")
    rows = rows.filter((c) => c.wrapper !== wrapper)
    wrapper.remove()
  }
  function add(data = {}, focus = true) {
    const row = columnControl(kind.value === "TIME_SERIES", data, adding ? null : remove, adding)
    rows.push(row)
    columns.append(row.wrapper)
    if (focus) row.name.focus()
  }
  function setup() {
    rows = []
    columns.replaceChildren()
    const preset = adding
      ? [{}]
      : kind.value === "RELATIONAL"
        ? [{ name: "id", role: "PRIMARY", dataType: "TEXT" }]
        : [
            { name: "time", role: "TIME" },
            { name: "machine", role: "TAG", nullable: false },
            { name: "value", role: "FIELD", dataType: "FLOAT64" },
          ]
    preset.forEach((spec) => add(spec, false))
  }
  setup()
  kind.addEventListener("change", setup)
  dialog(
    adding ? "Add column to " + source.name : "Create table",
    [
      adding
        ? note("Existing rows receive SQL NULL or the value of the JSON projection.")
        : div(
            "pair",
            field("Table name", name),
            field("Table kind", kind, "Changing the table kind resets this form’s columns.")
          ),
      state.status.activeActive &&
        note(
          "Ordinary tables and time series accept writes on both nodes. The newest row or measurement value wins."
        ),
      columns,
      !adding && button("Add column", () => add(), "add"),
    ],
    {
      ok: adding ? "Add column" : "Create table",
      wide: true,
      submit: async () => {
        const fields = rows.map((r) => r.value())
        const body = adding
          ? { tableId: source.id, expectedTableRevision: source.revision, column: fields[0].column }
          : {
              databaseId: db.id,
              expectedCatalogRevision: db.catalogRevision,
              name: name.value.trim(),
              kind: kind.value,
              columns: fields.map((r) => r.column),
              primaryKey: fields.filter((r) => r.primary).map((r) => r.column.name),
            }
        await change(adding ? "ExtendTable" : "NewTable", body)
        search = ""
        shownKind = "ALL"
        toast(adding ? "Column added" : "Table created")
        if (adding) await reload()
        else visit("databases", { db: db.name, table: body.name })
      },
    }
  )
}

// Tags of a time series always stay, so only its fields and the lookup are a choice.
function lookupControl(t, tables) {
  const choices = tables.filter((x) => x.kind === "RELATIONAL" && x.id !== t.id)
  const series = t.kind === "TIME_SERIES"
  if (!choices.length) {
    if (series) throw Error("Create a relational lookup table first.")
    return { value: () => null }
  }
  const picker = select(
    [...(series ? [] : [["", "None"]]), ...choices.map((x) => [x.id, x.name])],
    series ? choices[0].id : ""
  )
  const unmatched = select(
    [
      ["KEEP", "Show without lookup tags"],
      ["DROP", "Hide"],
    ],
    "KEEP"
  )
  const details = div("lookup")
  let chosen = null
  async function load() {
    const id = picker.value
    chosen = null
    details.replaceChildren()
    if (!id) return
    const { table: other } = await api("InspectTable", { id })
    if (picker.value !== id || !other) return
    other.id = id
    const keys = other.primaryKey.map((key) => {
      const c = other.columns.find((x) => x.id === key)
      const same = t.columns.filter((x) => x.dataType === c.dataType)
      const from = select(
        same.map((x) => [x.id, x.name]),
        (same.find((x) => x.name === c.name) || same.find((x) => x.role === "TAG") || same[0])?.id
      )
      from.required = true
      return { c, from }
    })
    const tags = other.columns
      .filter((c) => c.dataType === "TEXT" && !other.primaryKey.includes(c.id))
      .map((c) => {
        const alias = identifier("Alias", c.name)
        const use = input({
          type: "checkbox",
          checked: true,
          "aria-label": "Use " + c.name,
          onchange: () => {
            alias.disabled = !use.checked
          },
        })
        alias.setAttribute("aria-label", "Alias for " + other.name + "." + c.name)
        return { c, use, alias }
      })
    details.replaceChildren(
      ...keys.map(({ c, from }) => field(t.name + " column for " + other.name + "." + c.name, from)),
      field("Points without a lookup row", unmatched),
      tags.length
        ? table(
            ["Lookup column", "Use as tag", "Measurement name"],
            tags.map(({ c, use, alias }) => [mono(c.name), use, alias])
          )
        : note(other.name + " has no text columns outside its primary key.")
    )
    chosen = { other, keys, tags }
  }
  const failed = (e) => details.replaceChildren(note(e.message))
  picker.addEventListener("change", () => load().catch(failed))
  load().catch(failed)
  return {
    control: div("lookup", field("Lookup table", picker), details),
    value: () => {
      if (!picker.value) return null
      if (!chosen) throw Error("The lookup table is still loading.")
      return {
        tableId: chosen.other.id,
        expectedTableRevision: chosen.other.revision,
        keepUnmatched: unmatched.value === "KEEP",
        keys: chosen.keys.map(({ c, from }) => ({ columnId: from.value, lookupColumnId: c.id })),
        tags: chosen.tags
          .filter((x) => x.use.checked)
          .map((x) => ({ columnId: x.c.id, alias: x.alias.value.trim() })),
      }
    },
  }
}
function publish(t, tables, reload) {
  const series = t.kind === "TIME_SERIES"
  const lookup = lookupControl(t, tables)
  const name = identifier("e.g. readings", series ? "" : t.name)
  const timeCols = t.columns.filter((c) => c.dataType === "TIMESTAMP_NS" && !c.nullable)
  if (!timeCols.length) throw Error("A measurement needs a non-null timestamp column.")
  const times = select(
    timeCols.map((c) => [c.id, c.name]),
    timeCols[0].id
  )
  const mapping = t.columns
    .filter((c) => !["TIMESTAMP_NS", "JSON", "JSONB"].includes(c.dataType))
    .map((c) => {
      const alias = identifier("Alias", c.name)
      const roles = [
        ["HIDDEN", "Ignore"],
        ["FIELD", "Field"],
      ]
      const tag = series ? c.role === "TAG" : c.dataType === "TEXT" && !c.nullable
      if (series && tag) roles.splice(0)
      if (tag) roles.push(["TAG", "Tag"])
      const key = series ? tag : t.primaryKey.includes(c.id) && c.dataType === "TEXT"
      const role = select(roles, key ? "TAG" : "FIELD", {
        "aria-label": "Map " + c.name,
        onchange: (e) => {
          alias.disabled = e.target.value === "HIDDEN"
        },
      })
      alias.setAttribute("aria-label", "Alias for " + c.name)
      return { c, role, alias }
    })
  const values = (role) =>
    mapping
      .filter((m) => m.role.value === role)
      .map((m) => ({ columnId: m.c.id, alias: m.alias.value.trim() }))
  dialog(
    "Publish measurement",
    [
      note(
        series
          ? "Add tags from a lookup table to the points of " +
              t.name +
              ". All points show the current lookup values."
          : "Expose " +
              t.name +
              " as a measurement through a read-only view. Include each primary key column in the timestamp or tags."
      ),
      div("pair", field("Measurement name", name), field("Timestamp", times)),
      table(
        ["Source column", "Role", "Measurement name"],
        mapping.map(({ c, role, alias }) => [mono(c.name), role, alias])
      ),
      note(
        series
          ? "The tags of the time series always stay part of the measurement."
          : "Tags require non-null text. For document fields, add typed projections first."
      ),
      lookup.control,
    ],
    {
      ok: "Publish measurement",
      submit: async () => {
        await change("PublishMeasurement", {
          tableId: t.id,
          expectedTableRevision: t.revision,
          measurement: name.value.trim(),
          timeColumnId: times.value,
          tags: values("TAG"),
          fields: values("FIELD"),
          lookup: lookup.value(),
        })
        toast("Measurement published")
        await reload()
      },
    }
  )
}

function drop(item, reload) {
  const view = !!item.measurement,
    name = item.measurement || item.name
  const confirmName = input({ required: true, spellcheck: false })
  dialog(
    view ? "Remove measurement" : "Drop table",
    [
      note(
        view
          ? "The SQL table and its data will remain available."
          : item.kind === "EXTERNAL"
            ? "Only the external table definition will be removed. The Parquet file will be kept."
            : "All rows in this table will be deleted. This cannot be undone."
      ),
      note("Revision " + item.revision),
      field("Type " + name + " to confirm", confirmName),
    ],
    {
      ok: view ? "Remove measurement" : "Drop table",
      danger: true,
      submit: async () => {
        if (confirmName.value !== name) throw Error("The confirmation must exactly match " + name + ".")
        await change(view ? "RemoveMeasurement" : "RemoveTable", {
          id: item.id,
          expectedRevision: item.revision,
          confirmName: name,
        })
        toast(view ? "Measurement removed" : "Table dropped")
        if (!view) {
          current = null
          setAddress({ db: state.db.name })
        }
        await reload()
      },
    }
  )
}

// What an Influx database name reaches.
function inspectInflux(target, db, n, tables, open) {
  const source = tables.find((t) => t.id === n.tableId)
  const link = (name) => {
    const t = tables.find((x) => x.name === name)
    return t ? button(name, () => open(t), t.kind === "TIME_SERIES" ? "chart" : "table", "small") : mono(name)
  }
  const meaning = {
    DATABASE: "Reaches all of " + db.name + ". Each table is a measurement.",
    TABLE: "Reaches the table " + source?.name + ". Each value of its column measurement is a measurement.",
    QUERY: "Reaches the result of a query. Each value of its column measurement is a measurement.",
  }
  target.replaceChildren(
    ...[
      div(
        "detail-head",
        div(
          "",
          div("object-name", icon("link", 22), el("h2", null, n.name), pill(targets[n.target])),
          note(
            "Influx database · " + (n.readOnly ? "Read only" : "Read and write") + " · Owned by " + db.name
          )
        )
      ),
      note(meaning[n.target]),
      n.name === db.name &&
        n.target !== "DATABASE" &&
        note(
          "This name equals its MonsterDB database. Influx clients that use " +
            db.name +
            " reach this target instead of one measurement per table."
        ),
      n.relations.length > 0 &&
        section(
          n.target === "TABLE" ? "Table" : "Reads from",
          div("influx-relations", ...n.relations.map(link))
        ),
      n.statement && section("Query", el("pre", { class: "statement" }, n.statement)),
      n.columns.length > 0 &&
        section(
          "Result columns",
          table(
            ["Name", "Type", "Role"],
            n.columns.map((c) => [mono(c.name), mono(c.dataType), words(c.role)])
          )
        ),
    ].filter(Boolean)
  )
}

// Probe only the selected file. A slow mount must not hold up the catalog.
function externalFile(t) {
  const status = div("actions")
  async function check() {
    status.replaceChildren(note("Checking file on this node…"))
    try {
      const { externalFile: file } = await api("ExternalFileStatus", { id: t.id })
      const labels = {
        AVAILABLE: "Available",
        MISSING: "Missing or inaccessible",
        MISMATCH: "Different file",
        NOT_CONFIGURED: "External directory not configured",
      }
      status.replaceChildren(
        note("Node " + file.nodeId),
        pill(labels[file.state], file.state === "AVAILABLE" ? "green" : "amber")
      )
    } catch (e) {
      status.replaceChildren(note(e.message))
    }
    status.append(button("Check again", check, "undo", "small"))
  }
  check()
  return section("Read-only Parquet file", mono(t.externalLocation), status)
}

async function inspect(target, db, summary, { views, tables, influx }, reload, open, tab) {
  const { table: t } = await api("InspectTable", { id: summary.id })
  if (!t) throw Error("This table changed. Refresh the catalog and try again.")
  Object.assign(t, { id: summary.id, kind: summary.kind })
  const external = t.kind === "EXTERNAL"
  const name = (id) => t.columns.find((c) => c.id === id)?.name ?? "Unknown"
  const rows = t.columns.map((c) => {
    const g = c.generatedJson
    return [
      span("object-name", t.primaryKey.includes(c.id) && icon("key", 14), mono(c.name)),
      mono(c.dataType),
      words(c.role),
      c.nullable ? "Yes" : "No",
      g
        ? div(
            "projection-desc",
            mono(name(g.sourceColumnId) + " → " + g.path),
            el("small", null, "Missing · " + words(g.onEmpty) + " / Invalid · " + words(g.onError))
          )
        : "—",
    ]
  })
  const indexes = t.indexes.map((i) => [
    mono(i.name),
    words(i.kind),
    i.columnIds.map(name).join(", "),
    pill(words(i.state), i.state === "READY" ? "green" : ""),
  ])
  const mapped = views.filter((v) => v.tableId === t.id || v.lookup?.tableId === t.id)
  // A query can also read this table through a joined measurement.
  const names = influx.filter(
    (n) =>
      n.tableId === t.id ||
      n.relations.some((r) => r === t.name || mapped.some((v) => v.lookup && v.measurement === r))
  )
  const tableName = (id) => tables.find((x) => x.id === id)?.name ?? "Unknown"
  const mapping = (list) =>
    list
      .map((x) => (name(x.columnId) === x.alias ? x.alias : name(x.columnId) + " → " + x.alias))
      .join(", ") || "—"
  // Column names of the other table are not loaded here, so only show aliases.
  const aliases = (list) => list.map((x) => x.alias).join(", ") || "—"
  const viewRows = mapped.map((v) => [
    div(
      "",
      mono(v.measurement),
      note(v.readOnly ? "Read-only · " + v.retentionPolicy : "Native · " + v.retentionPolicy),
      v.lookup &&
        note(
          v.tableId === t.id
            ? "Joined with " + tableName(v.lookup.tableId)
            : "Lookup for " + tableName(v.tableId)
        )
    ),
    v.tableId === t.id ? name(v.timeColumnId) : "—",
    v.tableId === t.id
      ? [mapping(v.tags), v.lookup && aliases(v.lookup.tags)].filter(Boolean).join(", ")
      : mapping(v.lookup.tags),
    v.tableId === t.id ? mapping(v.fields) : "—",
    div(
      "actions",
      can("DATA_READ") && graphLink(v.measurement),
      v.readOnly &&
        droppable() &&
        tool("Remove measurement", () => drop(v, reload), "trash", "bare destructive")
    ),
  ])
  const actions = div(
    "actions",
    button("Query", () => visit("query", { db: db.name, table: t.name }), "console"),
    can("DATA_EXPORT") &&
      t.columns.some((c) => c.dataType === "TIMESTAMP_NS") &&
      button("Export", () => exportRange(t), "download"),
    !external && can("DATA_READ") && graphLink(t.name),
    droppable(external) && tool("Drop table", () => drop(t, reload), "trash", "destructive")
  )
  const columns = () =>
    section(
      "Columns",
      table(["Name", "Type", "Role", "Nullable", "Generated from"], rows),
      !external &&
        !state.status.activeActive &&
        editable() &&
        button("Add column", () => defineTable(db, t, reload), "add", "small")
    )
  const influxNames = () =>
    names.length > 0 &&
    section(
      "Influx databases",
      table(
        ["Name", "Target", "Access"],
        names.map((n) => [
          button(n.name, () => open(n), "link", "small"),
          targets[n.target],
          n.readOnly ? "Read only" : "Read and write",
        ])
      )
    )
  function storage() {
    const series = t.kind === "TIME_SERIES"
    // An ordinary table has nothing else in this tab.
    const files = parquetFiles(t.id, !series)
    return [
      series && rowsOverTime(t, files.show),
      summary.mergePeriod && tableSettings(db, t, summary, reload, () => files.reload()),
      files.panel,
    ]
  }
  const structure = () => [
    columns(),
    section("Indexes", table(["Name", "Kind", "Columns", "Status"], indexes)),
  ]
  const measurements = () => [
    section(
      "Measurements",
      mapped.length
        ? table(["Measurement", "Time", "Tags", "Fields", ""], viewRows, "measurements")
        : empty("No measurements published."),
      !state.status.activeActive &&
        editable() &&
        button(
          t.kind === "TIME_SERIES" ? "Join with lookup table" : "Publish measurement",
          () => publish(t, tables, reload),
          "link",
          "small"
        )
    ),
    influxNames(),
  ]
  const sections = [
    div(
      "detail-head",
      div(
        "",
        div(
          "object-name",
          icon(t.kind === "TIME_SERIES" ? "chart" : "table", 22),
          el("h2", null, t.name),
          pill(words(t.kind))
        ),
        note(
          number(summary.estimatedRows) +
            " rows · " +
            bytes(summary.parquetBytes) +
            " Parquet · Revision " +
            t.revision
        )
      ),
      actions
    ),
    summary.sharedWrites != null &&
      note(
        summary.mergePolicy === "LAST_WRITE_WINS"
          ? "Both nodes accept SQL writes. The newest whole row or delete wins per primary key."
          : "Both nodes accept timestamped observations. The newest value wins per field."
      ),
    // An external file has little to show.
    ...(external
      ? [externalFile(t), columns(), influxNames()]
      : tabbed(
          [
            { id: "storage", name: "Storage", build: storage },
            { id: "structure", name: "Structure", build: structure },
            { id: "measurements", name: "Measurements", count: mapped.length, build: measurements },
          ],
          tab.active,
          tab.pick
        )),
  ]
  target.replaceChildren(...sections.filter(Boolean))
}
export async function catalog(root, reload) {
  if (!state.databases.length) {
    root.replaceChildren(
      title("Databases"),
      empty("No databases available.", editable() && button("Create database", createDb, "add", "primary"))
    )
    return
  }
  if (state.missing) {
    root.replaceChildren(title("Databases"), databaseNotFound())
    return
  }
  const db = state.db
  if (shown !== db.id) {
    shown = db.id
    current = null
    search = ""
  }
  const { tables, views, influx } = await explore(db.id)
  if (!root.isConnected) return
  const detail = div("table-detail")
  const tableList = div("table-list")
  const influxList = div("influx-list")
  const find = input({
    type: "search",
    value: search,
    placeholder: "Find tables",
    "aria-label": "Find tables",
    oninput: (e) => {
      search = e.target.value
      showTables()
    },
  })
  const kinds = [
    ["ALL", "All"],
    ["TIME_SERIES", "Time series"],
    ["RELATIONAL", "Relational"],
    ...(tables.some((t) => t.kind === "EXTERNAL") ? [["EXTERNAL", "External"]] : []),
  ].map(([kind, name]) => {
    const choose = () => {
      shownKind = kind
      showTables()
    }
    return [kind, button(name, choose, null, "segment")]
  })
  if (!kinds.some(([kind]) => kind === shownKind)) shownKind = "ALL"
  const kindFilter = div("segments kind-filter", ...kinds.map(([, tab]) => tab))
  kindFilter.setAttribute("role", "group")
  kindFilter.setAttribute("aria-label", "Table kind")
  const count = pill("")
  const create = () => defineTable(db, null, reload)
  const newTable = () => editable() && button("Create table", create, "add", "primary")
  const header = title(
    "Databases",
    "Browse schemas, storage and measurements.",
    can("DATA_READ") && button("Graphs", () => visit("graphs", { db: db.name }), "graph"),
    editable() && button("Create database", createDb, "add"),
    newTable()
  )
  const side = div(
    "card explorer",

    influx.length > 0 && div("section-head", el("h2", null, "Influx databases"), pill(number(influx.length))),
    influx.length > 0 && influxList,
    div("section-head", el("h2", null, "Tables"), count),
    kindFilter,
    div("find", icon("search"), find),
    tableList
  )
  root.replaceChildren(header, div("explorer-grid", div("explorer-side", side), detail))
  // Choosing a table adds a history entry. Showing the one of the address does not.
  const choose = (t) => pick(t, true)
  async function pick(t, push = false) {
    current = t.id
    const usual = t.kind === "TIME_SERIES" ? "storage" : "structure"
    const tabs = t.target || t.kind === "EXTERNAL" ? [] : ["storage", "structure", "measurements"]
    // A link names the tab, unless it is the usual one. Elsewhere the last choice stays.
    const asked = push || !kind ? view : params.get("tab")
    if (tabs.includes(asked)) view = asked
    const active = tabs.includes(asked) ? asked : usual
    const place = (tab, push) =>
      setAddress(
        {
          db: db.name,
          [t.target ? "influx" : "table"]: t.name,
          tab: tabs.length && tab !== usual ? tab : null,
        },
        push
      )
    place(active, push)
    showInflux()
    showTables()
    const next = div("stack")
    detail.replaceChildren(next)
    if (t.target) inspectInflux(next, db, t, tables, choose)
    else
      await inspect(next, db, t, { views, tables, influx }, reload, choose, {
        active,
        pick(tab) {
          view = tab
          place(tab)
        },
      })
  }
  function showInflux() {
    influxList.replaceChildren(
      ...influx.map((n) =>
        button(
          span("table-label", span("", n.name), el("small", null, targets[n.target])),
          () => choose(n),
          "link",
          "navrow" + (current === n.id ? " selected" : ""),
          { title: n.name + " · " + targets[n.target], "aria-label": n.name }
        )
      )
    )
  }
  function showTables() {
    const text = search.trim().toLowerCase()
    const visible = tables.filter(
      (t) => (shownKind === "ALL" || t.kind === shownKind) && t.name.toLowerCase().includes(text)
    )
    for (const [kind, tab] of kinds) tab.setAttribute("aria-pressed", String(kind === shownKind))
    count.textContent =
      (visible.length < tables.length ? number(visible.length) + " of " : "") + number(tables.length)
    tableList.replaceChildren(
      ...visible.map((t) =>
        button(
          span("table-label", span("", t.name), el("small", null, bytes(t.parquetBytes))),
          () => choose(t),
          t.kind === "TIME_SERIES" ? "chart" : "table",
          "navrow" + (current === t.id ? " selected" : ""),
          { title: t.name + " · " + number(t.parquetBytes) + " Parquet bytes", "aria-label": t.name }
        )
      )
    )
    if (!visible.length) tableList.append(empty(tables.length ? "No matching tables." : "No tables yet."))
  }
  const { params } = address()
  const kind = ["table", "influx"].find((key) => params.has(key))
  const wanted = params.get(kind)
  const chosen = kind
    ? (kind === "table" ? tables : influx).find((x) => x.name === wanted)
    : [...tables, ...influx].find((x) => x.id === current) || tables[0]
  if (chosen) return pick(chosen)
  current = null
  showInflux()
  showTables()
  if (kind)
    detail.append(
      notFound(kind === "table" ? "Table" : "Influx database", wanted, "Select an entry from the list.")
    )
  else {
    setAddress({ db: db.name })
    detail.append(
      section(db.name, empty("Create a relational or time-series table to get started.", newTable()))
    )
  }
}
