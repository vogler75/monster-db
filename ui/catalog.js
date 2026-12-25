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
  types,
  api,
  change,
  databases,
  explore,
  state,
  can,
} from "./core.js"

let current,
  search = ""
const editable = () => can("CATALOG_WRITE")
const droppable = () => can("CATALOG_DROP")
const identifier = (placeholder, value = "") =>
  input({ placeholder, value, required: true, maxlength: 128, spellcheck: false })

function createDb(reload) {
  const name = identifier("production")
  dialog("Create database", [field("Database name", name)], {
    ok: "Create database",
    submit: async () => {
      const receipt = await change("NewDatabase", { name: name.value.trim() })
      state.db = { id: receipt.resourceId }
      current = null
      search = ""
      toast("Created " + name.value)
      await reload()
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
        const receipt = await change(adding ? "ExtendTable" : "NewTable", body)
        current = adding ? source.id : receipt.resourceId
        search = ""
        toast(adding ? "Column added" : "Table created")
        await reload()
      },
    }
  )
}

function publish(t, reload) {
  const name = identifier("e.g. readings", t.name)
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
      if (c.dataType === "TEXT" && !c.nullable) roles.push(["TAG", "Tag"])
      const role = select(roles, t.primaryKey.includes(c.id) && c.dataType === "TEXT" ? "TAG" : "FIELD", {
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
    "Publish Influx measurement",
    [
      note(
        "Expose " +
          t.name +
          " to Grafana through a read-only view. Include each primary key column in the timestamp or tags."
      ),
      div("pair", field("Measurement name", name), field("Timestamp", times)),
      table(
        ["Source column", "Role", "Influx name"],
        mapping.map(({ c, role, alias }) => [mono(c.name), role, alias])
      ),
      note("Tags require non-null text. For document fields, add typed projections first."),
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
        await reload()
      },
    }
  )
}

function parquetFiles(id) {
  const body = div("", note("Loading files…"))
  const summary = span("muted")
  const history = [null]
  async function load(after) {
    body.querySelectorAll("button").forEach((control) => (control.disabled = true))
    try {
      const { segments } = await api("TableSegments", { id, after })
      const { items, totalCount, totalBytes, pageInfo } = segments
      summary.textContent =
        number(totalCount) + (totalCount === "1" ? " file · " : " files · ") + bytes(totalBytes)
      if (!items.length) {
        body.replaceChildren(empty("No Parquet files yet. Pending writes appear after checkpoint."))
        return
      }
      const rows = items.map((file) => [
        mono(file.fileName),
        words(file.source),
        number(file.rowCount),
        el("span", { title: number(file.sizeBytes) + " bytes" }, bytes(file.sizeBytes)),
        file.minTime ?? "—",
        file.maxTime ?? "—",
      ])
      const page = history.length
      body.replaceChildren(
        table(
          ["File", "Source", "Stored rows", "Size", "Earliest (UTC)", "Latest (UTC)"],
          rows,
          "parquet-files"
        ),
        div(
          "segment-pages",
          button(
            "Previous",
            () => {
              history.pop()
              return load(history.at(-1))
            },
            null,
            "small",
            { disabled: page === 1 }
          ),
          note("Page " + page),
          button(
            "Next",
            () => {
              history.push(pageInfo.endCursor)
              return load(pageInfo.endCursor)
            },
            null,
            "small",
            { disabled: !pageInfo.hasNextPage }
          )
        )
      )
    } catch (error) {
      summary.textContent = ""
      body.replaceChildren(empty(error.message, button("Reload files", refresh, null, "small")))
    }
  }
  function refresh() {
    history.length = 1
    return load(null)
  }
  refresh()
  return section("Parquet files", body, summary)
}

async function inspect(target, db, summary, views, reload) {
  const { table: t } = await api("InspectTable", { id: summary.id })
  if (!t) throw Error("This table changed. Refresh the catalog and try again.")
  Object.assign(t, { id: summary.id, kind: summary.kind })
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
  const mapped = views.filter((v) => v.tableId === t.id)
  const mapping = (list) =>
    list
      .map((x) => (name(x.columnId) === x.alias ? x.alias : name(x.columnId) + " → " + x.alias))
      .join(", ") || "—"
  const viewRows = mapped.map((v) => [
    div(
      "",
      mono(v.measurement),
      note(v.readOnly ? "Read-only · " + v.retentionPolicy : "Native · " + v.retentionPolicy)
    ),
    name(v.timeColumnId),
    mapping(v.tags),
    mapping(v.fields),
    v.readOnly &&
      droppable() &&
      tool("Remove measurement", () => drop(v, reload), "trash", "bare destructive"),
  ])
  const actions = div(
    "actions",
    button(
      "Query",
      () => {
        location.hash = "query?table=" + encodeURIComponent(t.id)
      },
      "console"
    ),
    droppable() && tool("Drop table", () => drop(t, reload), "trash", "destructive")
  )
  target.replaceChildren(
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
    section(
      "Columns",
      table(["Name", "Type", "Role", "Nullable", "Generated from"], rows),
      editable() && button("Add column", () => defineTable(db, t, reload), "add", "small")
    ),
    section("Indexes", table(["Name", "Kind", "Columns", "Status"], indexes)),
    parquetFiles(t.id),
    section(
      "Grafana measurements",
      mapped.length
        ? table(["Measurement", "Time", "Tags", "Fields", ""], viewRows)
        : empty("No Influx views published."),
      editable() &&
        t.kind === "RELATIONAL" &&
        button("Publish measurement", () => publish(t, reload), "link", "small")
    )
  )
}
export async function catalog(root, reload) {
  const list = await databases()
  if (!list.length) {
    root.replaceChildren(
      title("Databases"),
      empty(
        "No databases available.",
        editable() && button("Create database", () => createDb(reload), "add", "primary")
      )
    )
    return
  }
  const db = state.db
  const picker = select(
    list.map((d) => [d.id, d.name]),
    db.id,
    {
      "aria-label": "Database",
      onchange: (e) => {
        state.db = list.find((d) => d.id === e.target.value)
        current = null
        search = ""
        return reload()
      },
    }
  )
  const { tables, views } = await explore(db.id)
  const detail = div("table-detail")
  const tableList = div("table-list")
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
  const create = () => defineTable(db, null, reload)
  const newTable = () => editable() && button("Create table", create, "add", "primary")
  const header = title(
    "Databases",
    "Browse schemas, indexes and Grafana mappings.",
    editable() && button("Create database", () => createDb(reload), "add"),
    newTable()
  )
  const side = div(
    "card explorer",
    div("db-select", icon("db", 19), picker),
    div("section-head", el("h2", null, "Tables"), pill(number(tables.length))),
    div("find", icon("search"), find),
    tableList
  )
  root.replaceChildren(header, div("explorer-grid", side, detail))
  async function pick(t) {
    current = t.id
    showTables()
    const next = div("stack")
    detail.replaceChildren(next)
    await inspect(next, db, t, views, reload)
  }
  function showTables() {
    const visible = tables.filter((t) => t.name.toLowerCase().includes(search.trim().toLowerCase()))
    tableList.replaceChildren(
      ...visible.map((t) =>
        button(
          span("table-label", span("", t.name), el("small", null, bytes(t.parquetBytes))),
          () => pick(t),
          t.kind === "TIME_SERIES" ? "chart" : "table",
          "navrow" + (current === t.id ? " selected" : ""),
          { title: t.name + " · " + number(t.parquetBytes) + " Parquet bytes", "aria-label": t.name }
        )
      )
    )
    if (!visible.length) tableList.append(empty(tables.length ? "No matching tables." : "No tables yet."))
  }
  if (tables.length) await pick(tables.find((t) => t.id === current) || tables[0])
  else {
    showTables()
    detail.append(
      section(db.name, empty("Create a relational or time-series table to get started.", newTable()))
    )
  }
}
