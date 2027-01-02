// All graph edits, including multi-channel moves, are previewed and then
// submitted as a single batch. Only the server supplies the executable DDL.
import {
  $,
  el,
  div,
  span,
  icon,
  mono,
  button,
  tool,
  pill,
  note,
  field,
  select,
  input,
  empty,
  dialog,
  table,
  api,
  state,
  can,
  change,
  issues,
  toast,
  quote,
  explore,
  words,
  requestId,
  listen,
  setAddress,
} from "./core.js"
import { execute } from "./graph-query.js"

const csv = (raw) =>
  raw
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean)
const slug = (name) =>
  name
    .trim()
    .toLowerCase()
    .replace(/[^\p{L}\p{N}]+/gu, "-")
    .replace(/^-|-$/g, "")
const utc = () => new Date().toISOString()
const mark = (label, node) => el("label", { class: "check" }, node, label)
const text = (name, value = "", attrs = {}) => input({ "aria-label": name, value, ...attrs })
const required = (name, value = "") => text(name, value, { required: true })
const period = (b) => b.validFrom + " → " + (b.validTo || "open")
function timestamp(prefs) {
  return required("Effective at UTC", prefs.asOf || utc())
}
function toggle(node, off) {
  node.hidden = off
  for (const field of node.querySelectorAll("input,select,textarea")) field.disabled = off
}
function editPreview(r, body, g) {
  const next = r.graph
  const head = next.created
    ? "Create " + next.graphId
    : next.ddl.startsWith("DROP PROPERTY GRAPH")
      ? "Drop " + next.graphId
      : "Change " + next.graphId
  const changes = []
  if (next.effectiveAt) changes.push(["Effective at", next.effectiveAt])
  if (next.counts) {
    changes.push(["Links", (next.created ? 0 : g.linkCount) + " → " + next.counts.links])
    changes.push(["Containers", String(next.counts.nodes)])
  }
  for (const x of body.nodes || []) changes.push(["Add " + (x.kind || "group"), x.name + " · " + x.id])
  for (const x of body.edges || []) changes.push([x.kind || "Link", x.from + " → " + x.to])
  for (const x of body.measurements || [])
    changes.push(["Attach", x.parent + " → " + (x.signalId || x.newSignal.name)])
  for (const x of body.moves || []) changes.push(["Move", x.linkId + " → " + x.newParent])
  for (const x of body.renames || []) changes.push(["Rename", x.id + " → " + x.name])
  for (const x of body.renameSignals || []) changes.push(["Shared rename", x.id + " → " + x.name])
  for (const x of body.rebind || [])
    changes.push([
      "Shared binding",
      x.signalId + " → " + (x.binding ? x.binding.source + " / " + x.binding.field : "unbound"),
    ])
  for (const id of body.retire || []) changes.push(["Retire", id])
  for (const id of body.unlinks || []) changes.push(["Unlink", id])
  if (next.affectedGraphs?.length) changes.push(["Also used in", next.affectedGraphs.join(", ")])
  return div(
    "graph-review",
    div("actions", icon("check"), el("strong", null, head), pill("Validated", "green")),
    changes.length ? table(["Operation", "Proposed change"], changes) : null,
    (next.warnings || []).map((s) => note(s)),
    (next.created || next.ddl.startsWith("DROP PROPERTY GRAPH")) &&
      el("pre", { class: "graph-code" }, next.ddl),
    note("The server will recheck this change before saving. Existing samples are preserved.")
  )
}

export function graphEditor(ctx) {
  const { db, g, prefs, query, go } = ctx
  function form(name, parts, build, { operation = "ApplyGraph", danger = false, after } = {}) {
    let approved,
      preview,
      serial = 0
    const box = div("graph-confirm")
    const dlg = dialog(name, [...parts, box], {
      wide: true,
      ok: "Preview changes",
      danger,
      submit: async () => {
        if (!approved) {
          const id = ++serial
          const update = await build()
          const body = {
            databaseId: db.id,
            ...(operation === "ApplyGraph" && !update.createIfMissing
              ? { graphId: g.graphId, definitionId: g.id, expectedRevision: g.revision }
              : {}),
            ...update,
          }
          const op = operation === "ApplyGraph" ? "PreviewGraph" : operation
          const result = await query(op, {
            ...body,
            requestId: requestId(),
            ...(operation === "ApplyGraph" ? {} : { dryRun: true }),
          })
          if (id !== serial) return false
          if (result.state !== "PREVIEW") {
            if (result.issues.some((e) => e.code === "REVISION_CONFLICT"))
              box.replaceChildren(
                button(
                  "Reload graph",
                  () => {
                    dlg.close()
                    return ctx.reload()
                  },
                  "undo"
                )
              )
            throw Error(issues(result.issues))
          }
          approved = body
          preview = result.graph
          box.replaceChildren(editPreview(result, body, g))
          action.textContent = danger ? "Confirm change" : "Apply changes"
          action.focus()
          box.scrollIntoView({ block: "nearest" })
          return false
        }
        const saved = await change(operation, approved, { reload: false }).catch((error) => {
          if (error.message.includes("REVISION_CONFLICT")) {
            reset()
            box.append(
              button(
                "Reload graph",
                () => {
                  dlg.close()
                  return ctx.reload()
                },
                "undo"
              )
            )
          }
          throw error
        })
        dlg.close()
        toast("Graph change saved · commit " + saved.commitIndex)
        if (after) await after(approved, saved.graph || preview)
        else await ctx.reload()
        return false
      },
    })
    const action = $("button[type=submit]", dlg)
    function reset() {
      serial++
      approved = null
      action.textContent = "Preview changes"
      box.replaceChildren()
    }
    $("form", dlg).addEventListener("input", reset)
    return { dlg, reset }
  }
  function definition() {
    const projection = (p) =>
      div(
        "graph-projection",
        div("actions", pill(p.label, "blue"), mono(p.table), note("Key " + p.key)),
        note(p.properties.map((k) => k.name + " " + k.valueType).join(" · "))
      )
    const d = dialog(
      "Graph definition",
      [
        div(
          "actions",
          el("h3", null, g.name),
          pill(words(g.mode)),
          pill(g.dated ? "Dated" : "Always active")
        ),
        note(
          g.managed
            ? "Edit managed data through the graph tools. The DDL below describes the logical projection."
            : "Edit the underlying SQL tables to change this projection."
        ),
        g.description && note(g.description),
        note("Graph revision ", mono(g.revision)),
        note("Signal registry ", mono(g.registryRevision)),
        projection(g.vertex),
        projection(g.edge),
        note(g.scope + " · up to " + g.maxDepth + " hops"),
        el("pre", { class: "graph-code" }, g.definition),
        ctx.ddl &&
          can("CATALOG_DROP") &&
          button(
            "Drop graph",
            () => {
              d.close()
              form(
                "Drop graph",
                [
                  note(
                    "Remove " +
                      g.name +
                      " and its memberships. Shared signal definitions, other graphs and source rows will remain."
                  ),
                ],
                () => ({ graphId: g.graphId, definitionId: g.id, expectedRevision: g.revision }),
                {
                  danger: true,
                  operation: "DropGraph",
                  after: () => {
                    prefs.graphId = null
                    setAddress({ db: db.name })
                    return ctx.reload()
                  },
                }
              )
            },
            "trash",
            "destructive"
          ),
      ],
      { wide: true }
    )
  }
  async function create() {
    const name = required("Graph name")
    const kind = select(
      [
        ["TREE", "Managed tree"],
        ["NETWORK", "Managed network"],
        ["MAPPED", "Existing SQL tables"],
      ],
      "TREE",
      { "aria-label": "Graph model" }
    )
    const template = select(
      [
        ["blank", "Blank"],
        ["locations", "Locations"],
        ["groups", "Sensor groups"],
        ["plant", "Equipment dependencies"],
      ],
      "blank",
      { "aria-label": "Template" }
    )
    const label = required("Edge label", "placement")
    const relation = required("Membership kind", "CONTAINS")
    const aliases = text("Graph aliases")
    const root = required("Root name", "House")
    const groups = text("First level")
    const rootId = required("Root ID", "house")
    const at = timestamp(prefs)
    const description = text("Description")
    const managed = div(
      "stack",
      div("pair", field("Template", template), field("Graph aliases", aliases, "Comma separated")),
      div("pair", field("Root name", root), field("Root ID", rootId)),
      field("First level", groups, "Optional names, separated by commas"),
      div("pair", field("Membership kind", relation), field("Edge label", label, "Static SQL/PGQ label")),
      field("Description", description),
      field("Effective at UTC", at)
    )
    const mapped = div("stack")
    mapped.hidden = true
    const ddl = el("textarea", {
      class: "code-editor graph-mapped",
      "aria-label": "Property graph SQL",
      rows: 9,
    })
    const vertex = select([], null, { "aria-label": "Vertex table" })
    const edge = select([], null, { "aria-label": "Edge table" })
    const src = select([], null, { "aria-label": "Source key" })
    const dst = select([], null, { "aria-label": "Destination key" })
    const vertexLabel = required("Vertex label", "asset")
    const edgeLabel = required("Mapped edge label", "plant_link")
    let v, e
    function compose() {
      if (!v || !e) return
      const pk = (t) => quote(t.columns.find((c) => c.id === t.primaryKey[0]).name)
      const table = (t) => quote(t.name) + " (" + pk(t) + ")"
      const properties = (t) => t.columns.map((c) => quote(c.name)).join(", ")
      ddl.value =
        "CREATE PROPERTY GRAPH " +
        quote(name.value) +
        "\nVERTEX TABLES (" +
        quote(v.name) +
        " KEY (" +
        pk(v) +
        ")\n  LABEL " +
        quote(vertexLabel.value) +
        " PROPERTIES (" +
        properties(v) +
        "))\nEDGE TABLES (" +
        quote(e.name) +
        " KEY (" +
        pk(e) +
        ")\n  SOURCE KEY (" +
        quote(src.value) +
        ") REFERENCES " +
        table(v) +
        "\n  DESTINATION KEY (" +
        quote(dst.value) +
        ") REFERENCES " +
        table(v) +
        "\n  LABEL " +
        quote(edgeLabel.value) +
        " PROPERTIES (" +
        properties(e) +
        "))"
    }
    async function columns() {
      const get = async (control) => (await api("InspectTable", { id: control.value })).table
      ;[v, e] = await Promise.all([get(vertex), get(edge)])
      for (const t of [v, e]) {
        if (
          !t ||
          t.primaryKey.length !== 1 ||
          !t.columns.some((c) => c.dataType === "TEXT" && c.id === t.primaryKey[0])
        ) {
          ddl.value = ""
          throw Error("Choose tables with single TEXT primary keys.")
        }
      }
      const textKeys = e.columns.filter((c) => c.dataType === "TEXT" && !e.primaryKey.includes(c.id))
      for (const control of [src, dst])
        control.replaceChildren(...textKeys.map((c) => el("option", { value: c.name }, c.name)))
      if (textKeys.length < 2) {
        ddl.value = ""
        throw Error("The edge table needs two TEXT endpoint columns.")
      }
      dst.selectedIndex = 1
      compose()
    }
    async function update() {
      const useTables = kind.value === "MAPPED"
      toggle(managed, useTables)
      toggle(mapped, !useTables)
      if (!useTables) {
        if (template.value === "blank") {
          relation.value = kind.value === "TREE" ? "CONTAINS" : "CONNECTS"
          label.value = kind.value === "TREE" ? "placement" : "connection"
        }
        return
      }
      const tables = (await explore(db.id)).tables.filter((t) => t.kind === "RELATIONAL")
      if (!tables.length) {
        mapped.replaceChildren(note("First create vertex and edge tables with TEXT primary keys."))
        return
      }
      for (const c of [vertex, edge])
        c.replaceChildren(...tables.map((t) => el("option", { value: t.id }, t.name)))
      edge.selectedIndex = Math.min(1, tables.length - 1)
      mapped.replaceChildren(
        note(
          "Rows stay in the original SQL tables. Change projected columns in the generated statement as needed."
        ),
        div("pair", field("Vertex table", vertex), field("Edge table", edge)),
        div("pair", field("Vertex label", vertexLabel), field("Edge label", edgeLabel)),
        div("pair", field("Source key", src), field("Destination key", dst)),
        field("Property graph SQL", ddl, "Expose valid_from and valid_to together for dated relationships.")
      )
      toggle(mapped, false)
      await columns()
    }
    kind.addEventListener("change", listen(update))
    for (const c of [vertex, edge]) c.addEventListener("change", listen(columns))
    for (const c of [name, src, dst, vertexLabel, edgeLabel]) c.addEventListener("input", compose)
    template.addEventListener("change", () => {
      const preset = {
        locations: ["home", "House", "house", "Living Room, Kitchen, Bedroom", "CONTAINS", "placement"],
        groups: [
          "functions",
          "Sensor groups",
          "groups",
          "Temperature-Sensors, Humidity-Sensors, Power-Meters",
          "GROUPS",
          "classification",
        ],
        plant: ["plant", "Transformer", "T1", "Bus A, Bus B", "SUPPLIES", "connection"],
      }[template.value]
      if (!preset) return
      ;[name.value, root.value, rootId.value, groups.value, relation.value, label.value] = preset
      kind.value = template.value === "plant" ? "NETWORK" : "TREE"
    })
    let open
    function launch() {
      const mode = kind.value === "MAPPED" ? "NewMappedGraph" : "ApplyGraph"
      open = form(
        "New graph",
        [div("pair", field("Graph name", name), field("Graph model", kind)), managed, mapped],
        () => {
          if (kind.value === "MAPPED") {
            if (!ddl.value) throw Error("Select valid source tables.")
            return { expectedRevision: "ABSENT", statement: ddl.value }
          }
          const id = rootId.value.trim()
          const children = csv(groups.value).map((n) => ({
            id: slug(n),
            name: n,
            aliases:
              template.value === "groups" && n === "Temperature-Sensors"
                ? ["temp sensors", "temperature sensors"]
                : [],
            kind: template.value === "locations" ? "ROOM" : "GROUP",
          }))
          return {
            graph: name.value.trim(),
            expectedRevision: "ABSENT",
            createIfMissing: true,
            mode: kind.value,
            root: id,
            description: description.value,
            aliases: csv(aliases.value),
            edgeKind: relation.value,
            edgeLabel: label.value,
            effectiveAt: at.value,
            nodes: [{ id, name: root.value }, ...children],
            edges: children.map((n) => ({ from: id, to: n.id })),
          }
        },
        {
          operation: mode,
          after: (body, r) => {
            prefs.asOf = body.effectiveAt || ""
            go(r.graphId)
          },
        }
      )
    }
    launch()
    kind.addEventListener("change", () => {
      open.dlg.close()
      launch()
    })
  }
  function basics(node) {
    const name = required("Name", node?.name)
    const aliases = text("Aliases", node?.aliases?.join(", "))
    const kind = required("Node kind", "GROUP")
    const id = required("Node ID")
    const at = timestamp(prefs)
    return { name, aliases, kind, id, at }
  }
  function add(parent) {
    const { name, aliases, kind, id, at } = basics()
    let manual = false
    id.addEventListener("input", () => (manual = true))
    name.addEventListener("input", () => {
      if (!manual) id.value = slug(name.value)
    })
    const metadata = text("Node properties", "", { placeholder: '{"floor":2}' })
    const selected = parent && !parent.signalId ? parent.nodeId : g.root
    const parentId = text("Parent ID", selected || "")
    form(
      "Add node",
      [
        div("pair", field("Name", name), field("Node ID", id)),
        div("pair", field("Node kind", kind), field("Aliases", aliases, "Comma separated")),
        field("Node properties", metadata, "Optional JSON object"),
        div(
          "pair",
          field("Parent ID", parentId, "Leave blank to create a detached node."),
          field("Effective at UTC", at)
        ),
      ],
      () => ({
        nodes: [
          {
            id: id.value,
            name: name.value,
            aliases: csv(aliases.value),
            kind: kind.value,
            properties: metadata.value.trim() || undefined,
          },
        ],
        effectiveAt: at.value,
        edges: parentId.value ? [{ from: parentId.value, to: id.value }] : [],
      }),
      {
        after: async (body) => {
          prefs.open.add(parentId.value)
          prefs.nodeId = id.value
          prefs.asOf = body.effectiveAt
          await ctx.reload()
        },
      }
    )
  }
  function rename(n) {
    const { name, aliases } = basics(n)
    const metadata = text("Node properties", n.properties || "")
    form(
      "Edit name",
      n.signalId
        ? [note("Rename this shared signal in every graph."), field("Name", name)]
        : [
            field("Name", name),
            field("Aliases", aliases, "Comma separated"),
            field("Node properties", metadata, "Optional JSON object"),
          ],
      () =>
        n.signalId
          ? {
              renameSignals: [{ id: n.signalId, name: name.value }],
              expectedRegistryRevision: g.registryRevision,
            }
          : {
              renames: [
                {
                  id: n.nodeId,
                  name: name.value,
                  aliases: csv(aliases.value),
                  properties: metadata.value.trim() || (n.properties ? "{}" : undefined),
                },
              ],
            }
    )
  }
  async function connect(n) {
    const dest = required("Destination node ID")
    const metadata = text("Link properties")
    const kind = required("Edge kind", g.edgeKind)
    const at = timestamp(prefs)
    const end = text("Valid until UTC")
    const candidates = await query("GraphNodes", { graphId: g.graphId, asOf: ctx.at, first: 100 })
    const choices = el(
      "datalist",
      { id: "node-targets" },
      candidates.items.map((x) => el("option", { value: x.nodeId }, x.name))
    )
    dest.setAttribute("list", "node-targets")
    form(
      "Link nodes",
      [
        note("From ", mono(n.nodeId), " · " + n.name),
        div("pair", field("Destination node ID", dest), field("Edge kind", kind)),
        choices,
        field("Link properties", metadata, "Optional JSON object"),
        div("pair", field("Effective at UTC", at), field("Valid until UTC", end)),
      ],
      () => ({
        effectiveAt: at.value,
        edges: [
          {
            from: n.nodeId,
            to: dest.value,
            kind: kind.value,
            properties: metadata.value.trim() || undefined,
            validTo: end.value || undefined,
          },
        ],
      })
    )
  }
  async function move(node) {
    const at = timestamp(prefs)
    const current = select(
      node.parents.map((l) => [l.id, l.from + " · " + l.kind]),
      node.parents[0].id,
      { "aria-label": "Source link" }
    )
    const choices = await query("GraphNodes", { graphId: g.graphId, asOf: ctx.at, first: 250 })
    const candidates = choices.items.filter((n) => !n.signalId && n.nodeId !== node.nodeId)
    const parent = required("New parent ID")
    const targets = el(
      "datalist",
      { id: "move-targets" },
      candidates.map((n) => el("option", { value: n.nodeId }, n.name))
    )
    parent.setAttribute("list", "move-targets")
    const helpers = div(
      "actions",
      candidates
        .filter((n) => n.nodeId !== node.parents[0].from)
        .slice(0, 8)
        .map((n) =>
          button(
            n.name,
            () => {
              parent.value = n.nodeId
              parent.dispatchEvent(new Event("input", { bubbles: true }))
            },
            "network",
            "bare small"
          )
        )
    )
    const siblings = div("stack")
    let extras = []
    let epoch = 0
    async function lookup() {
      const currentLookup = ++epoch
      extras = []
      siblings.replaceChildren()
      if (!node.deviceId) return
      const origin = node.parents.find((l) => l.id === current.value)
      async function page(after) {
        const data = await query("GraphNodes", {
          graphId: g.graphId,
          deviceId: node.deviceId,
          asOf: ctx.at,
          first: 100,
          after,
        })
        if (currentLookup !== epoch) return
        siblings.querySelector("button")?.remove()
        for (const other of data.items) {
          if (other.signalId === node.signalId) continue
          if (other.parentCount > other.parents.length) {
            siblings.append(
              note(
                other.name + " has " + other.parentCount + " incoming links. Move it separately from Links."
              )
            )
            continue
          }
          for (const edge of other.parents) {
            if (edge.from !== origin.from || edge.kind !== origin.kind) continue
            if (!extras.length)
              siblings.append(
                note(
                  "Other channels on " +
                    node.deviceId +
                    " under this parent at " +
                    ctx.at +
                    ". Select the ones to move together."
                )
              )
            const check = input({ type: "checkbox" })
            extras.push({ id: edge.id, check })
            siblings.append(
              mark(
                other.name +
                  (other.unit ? " · " + other.unit : "") +
                  (g.mode === "NETWORK" ? " · " + edge.id : ""),
                check
              )
            )
          }
        }
        if (data.pageInfo.hasNextPage)
          siblings.append(
            button("More device channels", () => page(data.pageInfo.endCursor), "next", "small")
          )
      }
      await page()
    }
    await lookup()
    current.addEventListener("change", listen(lookup))
    form(
      "Move " + node.name,
      [
        note("A move closes the old link and opens its replacement at one UTC instant."),
        field("Source link", current),
        field("New parent ID", parent),
        targets,
        helpers,
        siblings,
        field("Effective at UTC", at, "Use a future instant to schedule the move."),
      ],
      () => {
        if (parent.value === node.parents.find((l) => l.id === current.value).from)
          throw Error("Choose a different parent.")
        return {
          effectiveAt: at.value,
          moves: [current.value, ...extras.filter((i) => i.check.checked).map((i) => i.id)].map((linkId) => ({
            linkId,
            newParent: parent.value,
          })),
        }
      },
      {
        after: async (body) => {
          prefs.asOf = body.effectiveAt
          prefs.open.add(parent.value)
          await ctx.reload()
        },
      }
    )
  }
  function unlink(node) {
    const links = select(
      node.parents.map((l) => [l.id, l.from + " · " + l.kind + " · " + period(l)]),
      node.parents[0].id
    )
    const at = timestamp(prefs)
    form(
      "Unlink " + node.name,
      [
        field("Link", links),
        field("Effective at UTC", at),
        note("Only this membership will end. Other graphs and source data will remain."),
      ],
      () => ({ unlinks: [links.value], effectiveAt: at.value }),
      {
        danger: true,
        after: async (body) => {
          prefs.asOf = body.effectiveAt
          prefs.nodeId = node.parents.find((l) => l.id === links.value).from
          await ctx.reload()
        },
      }
    )
  }
  function retire(node) {
    const at = timestamp(prefs)
    form(
      "Retire " + node.name,
      [
        field("Effective at UTC", at),
        note(
          "Close the node and all its links in " + g.name + ". Earlier memberships remain visible in history."
        ),
      ],
      () => ({ retire: [node.nodeId], effectiveAt: at.value }),
      {
        danger: true,
        after: async (body) => {
          prefs.asOf = body.effectiveAt
          prefs.nodeId = g.root
          await ctx.reload()
        },
      }
    )
  }
  async function used(source) {
    const body = div("stack")
    const d = dialog("Used in graphs", [mono(source), body], { wide: true })
    async function load(after) {
      const data = await query("GraphSources", { registered: true, source, after, first: 12 })
      const mapped = ctx.defs.filter((g) => !g.managed && [g.vertex.table, g.edge.table].includes(source))
      body.replaceChildren(
        ...mapped.map((t) =>
          button(
            t.name + " · mapped",
            () => {
              d.close()
              go(t.graphId)
            },
            "graph"
          )
        )
      )
      if (!data.totalCount && !mapped.length)
        body.append(empty("No signal bindings or projections reference this source."))
      for (const s of data.items) {
        const links = div("stack")
        const loadMemberships = async (after) => {
          const page = await query("Memberships", { signalId: s.id, asOf: ctx.at, after, first: 25 })
          if (!links.isConnected) return
          links.replaceChildren(
            ...page.items.map((n) =>
              button(
                n.graphId + " / " + n.pathNames.join(" / "),
                () => {
                  d.close()
                  go(n.graphId, n.nodeId)
                },
                "graph",
                "bare"
              )
            )
          )
          if (!page.totalCount) links.append(note("No current memberships."))
          if (after) links.append(button("First", () => loadMemberships(), "back", "small"))
          if (page.pageInfo.hasNextPage)
            links.append(
              button("More memberships", () => loadMemberships(page.pageInfo.endCursor), "next", "small")
            )
        }
        body.append(div("stack", el("h3", null, s.name + " · " + s.id), links))
        await loadMemberships()
      }
      if (data.pageInfo.hasNextPage) body.append(button("More", () => load(data.pageInfo.endCursor), "next"))
    }
    await load()
  }
  async function attach(node, rebind = false) {
    const at = timestamp(prefs)
    const bindings = rebind
      ? (await query("GraphSources", { registered: true, signalId: node.signalId })).items[0]?.bindings || []
      : []
    const closeBinding = select(
      [
        ["", "Current at effective time"],
        ...bindings.map((b) => [
          b.id,
          [b.deviceId, b.source, b.field, period(b), b.id].filter(Boolean).join(" · "),
        ]),
      ],
      "",
      { "aria-label": "Binding to close" }
    )
    const tab = select(
      rebind
        ? [
            ["sources", "New source"],
            ["unbind", "End current binding"],
          ]
        : [
            ["signals", "Existing signals"],
            ["sources", "Measurement fields"],
            ["unbound", "Unbound signal"],
          ],
      rebind ? "sources" : "signals",
      { "aria-label": "Attach from" }
    )
    const find = text("Search sources", "", {
      type: "search",
      placeholder: "Source, field, tag, device or name",
    })
    const results = div("graph-options")
    const details = div("stack")
    const summary = div("graph-cart")
    const diagnostics = div("graph-validation")
    const picked = new Map()
    const fieldRows = new Map()
    const extraName = required("New signal name")
    const extraId = required("New signal ID")
    const extraType = select(["FLOAT64", "FLOAT32", "INT64", "UINT64", "INT32", "TEXT", "BOOLEAN"], "FLOAT64")
    const extraUnit = text("New signal unit")
    const unbound = div(
      "stack",
      div("pair", field("New signal ID", extraId), field("New signal name", extraName)),
      div("pair", field("Type", extraType), field("Unit", extraUnit))
    )
    const search = div("stack", field("Search", find), results, details)
    let selected,
      tagRows = [],
      device,
      fan,
      spec,
      serial = 0
    const refresh = () => {
      diagnostics.replaceChildren()
      spec?.reset()
      summary.replaceChildren()
      if (tab.value === "signals") {
        for (const [id, s] of picked) summary.append(pill(s.name + " · " + id, "green"))
      }
    }
    function addSignal(s) {
      const choice = input({
        type: "checkbox",
        checked: picked.has(s.id),
        "aria-label": s.name,
        onchange: () => {
          if (choice.checked) picked.set(s.id, s)
          else picked.delete(s.id)
          refresh()
        },
      })
      const b = s.bindings.length === 1 ? s.bindings[0] : null
      const summary = b
        ? [b.deviceId, b.source, b.field, period(b)]
        : [s.bindings.length ? s.bindings.length + " binding periods" : "Unbound"]
      results.append(
        el(
          "label",
          { class: "graph-option" },
          choice,
          div("", el("strong", null, s.name), note([s.id, ...summary].filter(Boolean).join(" · "))),
          pill(s.unit || s.valueType, "blue")
        )
      )
    }
    function binding(field) {
      const tags = tagRows.map((r) => ({
        name: r.name,
        mode: r.mode.value,
        value: r.mode.value === "EXACT" ? r.val.value : undefined,
      }))
      const applied = {
        source: selected.name,
        sourceKind: selected.sourceKind,
        sourceId: selected.id,
        field,
        deviceId: device.value.trim() || undefined,
        tags,
        allowFanout: fan.checked,
        validFrom: at.value,
      }
      if (selected.sourceKind === "INFLUX_DATABASE") {
        const measurement = tags.find((t) => t.name === "measurement")
        if (!measurement || measurement.mode !== "EXACT" || !measurement.value)
          throw Error("Choose an exact measurement for this Influx mapping.")
        applied.measurement = measurement.value
        applied.tags = tags.filter((t) => t !== measurement)
      }
      return applied
    }
    async function checkBinding(sample = false) {
      const rows = Array.from(fieldRows).filter(([, r]) => r.check.checked)
      if (!rows.length) throw Error("Select at least one field.")
      diagnostics.replaceChildren()
      for (const [field] of rows) {
        const def = binding(field)
        const b = await query("PreviewBinding", { binding: def })
        diagnostics.append(
          div(
            "graph-link",
            el("strong", null, b.source + " · " + b.field + " · " + b.valueType),
            note("Matching series " + (b.seriesCount ?? "unknown") + " · " + b.aggregations.join(", ")),
            note(b.tags.map((t) => t.name + " = " + (t.value ?? t.mode)).join(" · ")),
            b.overlaps.length
              ? pill("Overlaps " + b.overlaps.join(", ") + ". Reuse an existing signal.", "amber")
              : null
          )
        )
        if (sample) {
          if (!b.preview) {
            diagnostics.append(note("Sample preview unavailable for this mapping."))
            continue
          }
          const [lo, hi] = b.preview.parameters
          diagnostics.append(
            note(
              "Source preview · " + lo.value + " to " + hi.value + " (exclusive) · up to 10 latest samples"
            )
          )
          const result = await execute(
            db,
            b.preview,
            () => diagnostics.isConnected,
            () => {},
            10
          )
          if (!result) continue
          diagnostics.append(
            result.page.rows.length
              ? table(
                  result.page.columns.map((c) => c.name),
                  result.page.rows.map((row) => row.map((v) => mono(v ?? "NULL")))
                )
              : note("No data in the preview interval.")
          )
        }
      }
    }
    function configure(s) {
      selected = s
      refresh()
      fieldRows.clear()
      details.replaceChildren(
        div(
          "actions",
          mono(s.quotedName),
          pill(words(s.sourceKind)),
          s.signals.length ? pill(s.signals.length + " registered", "blue") : null
        ),
        s.influxNames?.length ? note("Influx names · " + s.influxNames.join(", ")) : note(""),
        note(s.advisory || "")
      )
      device = text("Device ID")
      fan = input({ type: "checkbox" })
      const tags = div("stack")
      tagRows = s.tags.map((name, i) => {
        const mode = select(
          [
            ["EXACT", "Exact"],
            ["ABSENT", "Absent"],
            ["ANY", "Any value"],
          ],
          "EXACT",
          { "aria-label": "Mode for " + name }
        )
        const val = required("Tag " + name)
        mode.addEventListener("change", () => {
          val.disabled = mode.value !== "EXACT"
          refresh()
        })
        const choices = el("datalist", { id: "tag-choices-" + i })
        val.setAttribute("list", choices.id)
        const discover = tool(
          "Look up " + name,
          async () => {
            const escaped = (v) => '"' + v.replaceAll("\\", "\\\\").replaceAll('"', '\\"') + '"'
            const isAlias = s.sourceKind === "INFLUX_DATABASE"
            const measurement = isAlias ? tagRows.find((r) => r.name === "measurement")?.val.value : s.name
            if (isAlias && name !== "measurement" && !measurement)
              throw Error("Choose an exact measurement first.")
            const data = await execute(
              db,
              {
                language: "INFLUXQL",
                influxDatabase: isAlias ? s.name : undefined,
                statement:
                  isAlias && name === "measurement"
                    ? "SHOW MEASUREMENTS LIMIT 100"
                    : "SHOW TAG VALUES FROM " +
                      escaped(measurement) +
                      " WITH KEY = " +
                      escaped(name) +
                      " LIMIT 100",
              },
              () => details.isConnected,
              () => {},
              100
            )
            if (!data) return
            choices.replaceChildren(...data.page.rows.map((r) => el("option", { value: r.at(-1) })))
            val.focus()
            toast(choices.children.length + " tag choices loaded. Type to filter.")
          },
          "search",
          "bare"
        )
        tags.append(div("graph-tag", field("Tag " + name, val), mode, discover, choices))
        return { name, val, mode }
      })
      const fields = div("stack")
      for (const f of s.fields) {
        const check = input({
          type: rebind ? "radio" : "checkbox",
          name: "sourceFields",
          "aria-label": "Use " + f.name,
        })
        const id = required("Signal ID for " + f.name)
        const display = required("Name for " + f.name)
        const quantity = text("Quantity for " + f.name)
        const unit = text("Unit for " + f.name)
        const controls = div(
          "stack graph-properties",
          div("pair", field("Signal ID", id), field("Display name", display)),
          div("pair", field("Unit", unit), field("Quantity", quantity))
        )
        toggle(controls, true)
        check.addEventListener("change", () => {
          if (!rebind) {
            toggle(controls, !check.checked)
            if (!id.value) id.value = slug([device.value || s.name, f.name].join("-"))
            if (!display.value) display.value = [device.value || s.name, f.name].join(" ")
          }
          refresh()
        })
        fieldRows.set(f.name, { check, id, display, quantity, unit })
        fields.append(
          div(
            "graph-field",
            el("label", { class: "graph-option" }, check, el("strong", null, f.name), pill(f.valueType)),
            !rebind && controls
          )
        )
      }
      details.append(
        field("Device ID", device, "Optional physical identity shared by multiple channels."),
        tags,
        mark("Allow one binding to match multiple series when Any value is selected", fan),
        fields,
        div(
          "actions",
          button("Check binding", () => checkBinding(), "check"),
          button("Preview samples", () => checkBinding(true), "table")
        ),
        diagnostics
      )
    }
    async function searchPage(after) {
      const id = ++serial
      const registered = tab.value === "signals"
      toggle(unbound, tab.value !== "unbound")
      const choose = ["signals", "sources"].includes(tab.value)
      toggle(search, !choose)
      details.replaceChildren()
      selected = null
      fieldRows.clear()
      results.replaceChildren()
      refresh()
      if (!choose) return
      const page = await query("GraphSources", { search: find.value, registered, first: 12, after })
      if (id !== serial) return
      if (!page.totalCount) {
        results.append(
          note(
            registered
              ? "No signals found. Choose Measurement fields to register a channel."
              : "No matching measurements."
          )
        )
        return
      }
      for (const s of page.items) {
        if (registered) addSignal(s)
        else
          results.append(
            el(
              "button",
              {
                class: "graph-option",
                type: "button",
                onclick: (event) => {
                  for (const row of results.querySelectorAll(".graph-option"))
                    row.setAttribute("aria-pressed", "false")
                  event.currentTarget.setAttribute("aria-pressed", "true")
                  configure(s)
                },
              },
              icon("db", 16),
              div("", el("strong", null, s.name), note(s.fields.map((f) => f.name).join(", "))),
              pill(s.tags.length + " tags")
            )
          )
      }
      if (after) results.append(button("First", () => searchPage(), "back", "bare small"))
      if (page.pageInfo.hasNextPage)
        results.append(button("More sources", () => searchPage(page.pageInfo.endCursor), "next", "small"))
    }
    let timer
    find.addEventListener("input", () => {
      clearTimeout(timer)
      timer = setTimeout(
        listen(() => searchPage()),
        220
      )
    })
    tab.addEventListener(
      "change",
      listen(() => {
        find.value = ""
        return searchPage()
      })
    )
    spec = form(
      (rebind ? "Rebind " : "Attach to ") + node.name,
      [
        div("pair", field("Attach from", tab), field("Effective at UTC", at)),
        rebind &&
          field("Binding to close", closeBinding, "For overlapping bindings choose the exact ID to end."),
        summary,
        unbound,
        search,
      ],
      () => {
        const common = { effectiveAt: at.value }
        if (rebind) {
          const chosen = Array.from(fieldRows).find(([, r]) => r.check.checked)
          if (tab.value !== "unbind" && !chosen) throw Error("Choose a field for the replacement binding.")
          return {
            ...common,
            expectedRegistryRevision: g.registryRevision,
            rebind: [
              {
                signalId: node.signalId,
                bindingId: closeBinding.value || undefined,
                binding: tab.value !== "unbind" && chosen ? binding(chosen[0]) : undefined,
              },
            ],
          }
        }
        const placement = (p) => ({ id: requestId(), parent: node.nodeId, ...p })
        let measurements
        if (tab.value === "unbound")
          measurements = [
            placement({
              newSignal: {
                id: extraId.value,
                name: extraName.value,
                valueType: extraType.value,
                unit: extraUnit.value,
              },
            }),
          ]
        else if (tab.value === "signals")
          measurements = Array.from(picked.keys(), (signalId) => placement({ signalId }))
        else
          measurements = Array.from(fieldRows)
            .filter(([, r]) => r.check.checked)
            .map(([field, r]) =>
              placement({
                newSignal: {
                  id: r.id.value,
                  name: r.display.value,
                  quantity: r.quantity.value,
                  unit: r.unit.value,
                  binding: binding(field),
                },
              })
            )
        if (!measurements.length) throw Error("Select at least one signal or field.")
        return { ...common, measurements }
      },
      {
        danger: rebind,
        after: async (body) => {
          prefs.open.add(node.nodeId)
          prefs.asOf = body.effectiveAt
          await ctx.reload()
        },
      }
    )
    return searchPage()
  }
  return {
    create,
    definition,
    used,
    rename,
    move,
    retire,
    unlink,
    attach,
    rebind: (n) => attach(n, true),
    add,
    connect,
  }
}
