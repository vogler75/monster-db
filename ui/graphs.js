// The explorer reads only topology. Samples are requested explicitly by the query panel.
import {
  $,
  el,
  div,
  span,
  icon,
  svg,
  mono,
  button,
  tool,
  title,
  section,
  pill,
  note,
  field,
  select,
  input,
  empty,
  dialog,
  table,
  api,
  pages,
  state,
  can,
  databases,
  words,
  listen,
  showError,
} from "./core.js"
import { graphEditor } from "./graph-edit.js"
import { graphQueries } from "./graph-query.js"

const saved = new Map()
const list = (s) =>
  s
    .split(",")
    .map((x) => x.trim())
    .filter(Boolean)
const warn = (text) => div("graph-warning", icon("alert"), span("", text))
const historyText = (l) => l.validFrom + " → " + (l.validTo ?? "open")
function badge(n) {
  return span(
    "graph-symbol " + (n.signalId ? "sensor" : ""),
    icon(n.signalId ? "pulse" : n.kind === "ROOM" ? "grid" : "network", 15)
  )
}
function newState() {
  return {
    view: "Tree",
    depth: 4,
    dir: "OUT",
    kinds: "",
    asOf: "",
    roots: [],
    open: new Set(),
    search: "",
    filter: "",
    combine: "ALL",
  }
}
function selectView(names, active, onPick) {
  return div(
    "segments",
    names.map((name) =>
      button(name, () => onPick(name), null, "segment", { "aria-pressed": String(active === name) })
    )
  )
}
export async function graphs(root, reload) {
  const dbs = await databases()
  if (!dbs.length) {
    root.replaceChildren(title("Graphs"), empty("Create a database to explore signals."))
    return
  }
  const db = state.db
  const prefs = saved.get(db.id) ?? newState()
  saved.set(db.id, prefs)
  const defs = await pages("Graphs", "graphs", { databaseId: db.id })
  const url = new URLSearchParams(location.hash.split("?")[1])
  const requested = url.get("graph")
  const g = defs.find((d) => d.graphId === (requested || prefs.graphId)) || defs[0]
  if (prefs.graphId !== g?.graphId) {
    Object.assign(prefs, {
      graphId: g?.graphId,
      focus: g?.root,
      nodeId: g?.root,
      open: new Set([g?.root]),
      search: "",
      filter: "",
      dir: "OUT",
      kinds: "",
      explicitDepth: false,
      depth: 4,
      view: g?.mode === "TREE" ? "Tree" : "Network",
    })
  }
  if (requested && requested === g?.graphId) {
    if (url.has("node")) prefs.nodeId = url.get("node")
    // Share an instant or chart range without serializing an entire selection.
    for (const key of ["asOf", "start", "end"]) {
      const t = url.get(key)
      if (t && t.length <= 40 && Number.isFinite(Date.parse(t))) prefs[key] = t
    }
  }
  if (requested) history.replaceState(null, "", "#graphs")
  prefs.roots = prefs.roots.filter((r) => defs.some((d) => d.id === r.definitionId))
  const status = state.status
  const dual = status.activeActive
  const editable = can("DATA_WRITE") && (!dual || dual.acceptingWrites)
  const ddl =
    editable && can("CATALOG_WRITE") && (!dual || (dual.connected && dual.nodeId === dual.catalogOwnerId))
  const query = (name, body = {}) =>
    api(name, { input: { databaseId: db.id, ...body } })
      .then(Object.values)
      .then((a) => a[0])
  const picker = select(
    dbs.map((d) => [d.id, d.name]),
    db.id,
    {
      "aria-label": "Graph database",
      onchange: () => {
        state.db = dbs.find((d) => d.id === picker.value)
        history.replaceState(null, "", "#graphs")
        return reload()
      },
    }
  )
  const graphPicker = select(
    defs.map((d) => [d.graphId, d.name]),
    g?.graphId,
    { "aria-label": "Property graph", onchange: () => go(graphPicker.value) }
  )
  function go(graphId, nodeId) {
    const params = new URLSearchParams({ graph: graphId })
    if (nodeId) params.set("node", nodeId)
    location.hash = "graphs?" + params
  }
  const ctx = {
    root,
    db,
    g,
    prefs,
    query,
    defs,
    reload,
    go,
    editable,
    ddl,
    selector: (n) => ({
      graphId: n.graphId,
      nodeId: n.nodeId,
      direction: prefs.dir,
      edgeKinds: list(prefs.kinds),
      ...(prefs.explicitDepth ? { maxDepth: prefs.depth } : {}),
    }),
    pick: (id) => choose(id),
    fresh: () => root.isConnected && state.route === "graphs",
  }
  const edit = graphEditor(ctx)
  const queries = graphQueries(ctx)
  const tab = div("graph-work")
  const head = title(
    "Graphs",
    "Explore relationships and query signals across groups.",
    picker,
    ddl && button("New graph", edit.create, "add", "primary")
  )
  const alerts = []
  if (status.redundancy && !status.redundancy.writable)
    alerts.push(warn("Passive node · Reads can lag the active writer. Editing is unavailable."))
  else if (dual && (!dual.connected || dual.state !== "VERIFIED"))
    alerts.push(warn("Local view · Changes on the other writer may be missing."))
  if (dual && !ddl && editable)
    alerts.push(
      note("Graph definitions are managed on the connected catalog owner, node " + dual.catalogOwnerId + ".")
    )
  if (!editable && !status.redundancy) alerts.push(pill("Read only"))
  root.replaceChildren(head, ...alerts, tab)
  if (!g) {
    tab.append(
      div(
        "card graph-welcome",
        icon("graph", 44),
        el("h2", null, "Connect your measurements"),
        note(
          "Start with a location tree, a sensor group or a network of equipment. Reuse the same signals in each graph."
        ),
        ddl && button("Create first graph", edit.create, "add", "primary")
      )
    )
    return
  }
  const asOf = input({
    value: prefs.asOf,
    placeholder: "Current time",
    "aria-label": "As of UTC",
    title: "UTC instant with up to 9 fractional digits",
  })
  function setInstant(value) {
    prefs.asOf = value.trim()
    prefs.cursor = null
    return reload()
  }
  asOf.addEventListener(
    "keydown",
    listen((e) => {
      if (e.key === "Enter") return setInstant(asOf.value)
    })
  )
  const count = span(
    "muted",
    g.nodeCount +
      (g.nodeCount === 1 ? " node · " : " nodes · ") +
      g.linkCount +
      (g.linkCount === 1 ? " link total" : " links total")
  )
  const overview = div(
    "graph-overview card",
    div("actions", icon("graph", 22), graphPicker, pill(g.managed ? words(g.mode) : "Mapped", "blue"), count),
    div(
      "actions",
      span("muted", "As of UTC"),
      asOf,
      button("Apply", () => setInstant(asOf.value), null, "small"),
      tool("Use current time", () => setInstant(""), "undo", "bare"),
      tool("Inspect definition", edit.definition, "code")
    )
  )
  const search = input({
    type: "search",
    value: prefs.search,
    placeholder: "Find a name, alias or ID",
    "aria-label": "Find nodes",
  })
  let timer
  search.addEventListener("input", () => {
    clearTimeout(timer)
    timer = setTimeout(
      listen(() => {
        prefs.search = search.value
        return browse()
      }),
      240
    )
  })
  const body = div("graph-browser")
  const details = div("graph-details")
  const bottom = div("stack graph-bottom")
  const filterBox = div("graph-filter")
  const dir = select(
    [
      ["OUT", "Outgoing"],
      ["IN", "Incoming"],
      ["BOTH", "Both directions"],
    ],
    prefs.dir,
    { "aria-label": "Direction" }
  )
  const depth = input({
    type: "number",
    required: true,
    min: 1,
    max: g.maxDepth,
    value: prefs.depth,
    "aria-label": "Depth",
  })
  const kinds = input({ value: prefs.kinds, placeholder: "All edge kinds", "aria-label": "Edge kinds" })
  filterBox.hidden = true
  filterBox.append(
    field("Direction", dir),
    field("Depth", depth),
    field("Edge kinds", kinds),
    button(
      "Update",
      () => {
        if (!depth.reportValidity()) return
        Object.assign(prefs, {
          explicitDepth: prefs.explicitDepth || +depth.value !== prefs.depth,
          depth: +depth.value,
          dir: dir.value,
          kinds: kinds.value,
        })
        return browse()
      },
      null,
      "small"
    )
  )
  const modes = selectView(["Tree", "Network", "List"], prefs.view, (v) => {
    prefs.view = v
    return reload()
  })
  const explorer = div(
    "card graph-explorer",
    div(
      "graph-tools",
      modes,
      div(
        "actions",
        tool(
          "Traversal filters",
          () => {
            filterBox.hidden = !filterBox.hidden
          },
          "filter"
        ),
        editable && g.managed && tool("Add node", () => edit.add(ctx.node), "add")
      )
    ),
    div("graph-search", icon("search"), search),
    filterBox,
    body
  )
  tab.append(overview, ...g.warnings.map(warn), div("graph-columns", explorer, div("card", details)), bottom)
  queries.mount(bottom)
  let cursor,
    region,
    selection = 0,
    generation = 0
  async function browse(after) {
    if (!ctx.fresh()) return
    const token = ++generation
    const common = { graphId: g.graphId, asOf: prefs.asOf || undefined, first: 150, after }
    const needsList = !!prefs.search || prefs.view === "List" || !prefs.focus
    const req = needsList
      ? query("GraphNodes", { ...common, search: prefs.search })
      : query("Neighborhood", {
          ...common,
          nodeId: prefs.focus,
          maxDepth: prefs.depth,
          direction: prefs.dir,
          edgeKinds: list(prefs.kinds),
        })
    let data = await req
    if (token !== generation || !ctx.fresh()) return
    if (!prefs.focus && data.items.length && !prefs.search && prefs.view !== "List") {
      prefs.focus = data.items[0].nodeId
      prefs.open.add(prefs.focus)
      return browse()
    }
    ctx.at = data.asOf
    cursor = data.pageInfo.hasNextPage ? data.pageInfo.endCursor : null
    region = data
    body.replaceChildren()
    const first =
      data.items.find((n) => n.nodeId === prefs.nodeId) ??
      data.items.find((n) => n.nodeId === prefs.focus) ??
      data.items[0]
    if (!first) {
      body.append(
        empty(
          data.totalCount ? "This page has no results." : "No nodes match at this time.",
          prefs.focus &&
            button(
              "Show all nodes",
              () => {
                prefs.view = "List"
                prefs.search = ""
                return reload()
              },
              "table"
            )
        )
      )
      details.replaceChildren(empty("Select a node to inspect its relationships."))
      return
    }
    if (!after && !prefs.search && prefs.nodeId && first.nodeId !== prefs.nodeId) {
      const exact = await query("GraphNodes", { graphId: g.graphId, search: prefs.nodeId, asOf: ctx.at })
      if (token !== generation) return
      const found = exact.items.find((n) => n.nodeId === prefs.nodeId)
      if (found) {
        prefs.open = new Set([...prefs.open, ...found.path])
        await choose(found)
        return
      }
    }
    await choose(first)
  }
  function draw() {
    const items = region.items,
      links = region.edges
    const render = prefs.search || prefs.view === "List" ? flat : prefs.view === "Tree" ? tree : network
    const wrap = render({ items, links, prefs, choose, draw })
    const bar = div(
      "graph-foot",
      span("", items.length + " of " + region.totalCount + " nodes"),
      div(
        "actions",
        prefs.focus !== g.root && button("Root", () => focus(g.root), "undo", "bare small"),
        region.totalCount > items.length && button("First", () => browse(), "back", "bare small"),
        cursor && button("More", () => browse(cursor), "next", "small")
      )
    )
    body.replaceChildren(wrap, bar)
  }
  function focus(id) {
    Object.assign(prefs, { focus: id, nodeId: id, search: "" })
    prefs.open.add(id)
    search.value = ""
    return browse()
  }
  async function choose(target) {
    const epoch = ++selection
    let node = typeof target === "string" ? region.items.find((n) => n.nodeId === target) : target
    if (!node) {
      const data = await query("GraphNodes", { graphId: g.graphId, search: target, asOf: ctx.at })
      node = data.items.find((n) => n.nodeId === target)
      if (!node) {
        throw Error("This node is no longer visible. Reload the graph.")
      }
    }
    if (epoch !== selection || !ctx.fresh()) return
    prefs.nodeId = node.nodeId
    for (const root of prefs.roots)
      if (root.graphId === node.graphId && root.nodeId === node.nodeId) root.name = node.name
    ctx.node = node
    node.path.slice(0, -1).forEach((id) => prefs.open.add(id))
    const y = body.firstElementChild?.scrollTop || 0
    draw()
    body.firstElementChild.scrollTop = y
    const crumbs = div(
      "graph-breadcrumb",
      node.path.map((v, i) => [
        i > 0 && icon("next", 13),
        button(node.pathNames[i], () => choose(v), null, "bare small"),
      ])
    )
    const heading = div(
      "graph-heading",
      div("actions", badge(node), el("h2", null, node.name), pill(words(node.kind))),
      div(
        "actions",
        tool("Focus on this node", () => focus(node.nodeId), "expand", "bare"),
        editable && g.managed && tool("Edit name", () => edit.rename(node), "edit", "bare"),
        editable &&
          g.managed &&
          node.nodeId !== g.root &&
          tool("Retire", () => edit.retire(node), "trash", "bare destructive")
      )
    )
    const actions = div("actions graph-actions")
    const isSignal = !!node.signalId
    const resolvable = g.managed || g.vertex.properties.some((k) => k.name === "signal_id")
    if (resolvable) actions.append(button("Add to query", () => queries.add(node), "add", "primary small"))
    if (g.managed && editable) {
      if (!isSignal)
        actions.append(
          button("Attach", () => edit.attach(node), "link", "small"),
          button("Add node", () => edit.add(node), "network", "small")
        )
      if (g.mode === "NETWORK") actions.append(button("Link", () => edit.connect(node), "graph", "small"))
      if (isSignal) actions.append(button("Rebind", () => edit.rebind(node), "settings", "small"))
      if (node.parentCount > node.parents.length)
        actions.append(button("Choose incoming link", () => show("Links"), "link", "small"))
      else if (node.parents.length)
        actions.append(
          button("Move", () => edit.move(node), "next", "small"),
          button("Unlink", () => edit.unlink(node), "close", "small")
        )
    }
    const pane = div("graph-inspection")
    const tabs = div("graph-tabs")
    const choices = [
      ...(resolvable ? ["Signals"] : []),
      "Links",
      "History",
      ...(isSignal ? ["Memberships"] : []),
    ]
    let serial = 0
    async function show(name, after) {
      const id = ++serial
      tabs.replaceChildren(selectView(choices, name, (n) => show(n)))
      pane.replaceChildren(note("Loading " + name.toLowerCase() + "…"))
      const current = () => epoch === selection && id === serial && ctx.fresh()
      if (name === "Signals") {
        const page = await query("ResolveGraph", {
          selectors: [ctx.selector(node)],
          asOf: ctx.at,
          first: 20,
          after,
        })
        if (!current()) return
        pane.replaceChildren(
          div(
            "graph-totals",
            span("", el("strong", null, page.signalCount), page.signalCount === 1 ? " signal" : " signals"),
            span("", el("strong", null, page.deviceCount), page.deviceCount === 1 ? " device" : " devices"),
            (page.unmappedCount && span("muted", page.unmappedCount + " unmapped")) || ""
          ),
          ...page.warnings.map(warn)
        )
        if (!page.items.length) pane.append(empty("No channels at this instant."))
        for (const m of page.items) {
          const b = m.bindings[0]
          pane.append(
            el(
              "button",
              {
                class: "graph-signal",
                type: "button",
                onclick: () =>
                  m.paths[0]?.path.at(-1) === node.nodeId
                    ? show("Memberships")
                    : choose(m.paths[0].path.at(-1)),
              },
              icon("pulse"),
              div(
                "",
                el("strong", null, m.name),
                note(b ? b.source + " · " + b.field + " · " + (b.deviceId || "no device") : words(m.status))
              ),
              pill(m.unit || m.valueType, "blue")
            )
          )
        }
        if (after) pane.append(button("First", () => show(name), "back", "bare small"))
        if (page.pageInfo.hasNextPage)
          pane.append(button("More signals", () => show(name, page.pageInfo.endCursor), "next", "small"))
      } else if (name === "Memberships") {
        const page = await query("Memberships", { signalId: node.signalId, asOf: ctx.at, after })
        if (!current()) return
        pane.replaceChildren(
          ...page.items.map((m) =>
            button(
              m.graphId + " · " + m.pathNames.join(" / "),
              () => go(m.graphId, m.nodeId),
              "graph",
              "bare"
            )
          )
        )
        if (!page.items.length) pane.append(note("This channel has no current memberships."))
        if (page.pageInfo.hasNextPage)
          pane.append(button("More", () => show(name, page.pageInfo.endCursor), "next", "small"))
      } else {
        const near = await query("GraphLinks", {
          graphId: g.graphId,
          nodeId: node.nodeId,
          asOf: ctx.at,
          history: name === "History",
          direction: "BOTH",
          first: 50,
          after,
        })
        if (!current()) return
        const edges = near.items
        pane.replaceChildren(
          note(
            "Node ID ",
            mono(node.nodeId),
            node.aliases.length ? " · aliases " + node.aliases.join(", ") : ""
          )
        )
        if (name === "History") pane.append(note("Active " + historyText(node)))
        if (node.properties) pane.append(el("pre", { class: "graph-code" }, node.properties))
        if (near.totalCount > edges.length)
          pane.append(note(edges.length + " of " + near.totalCount + " links on this page"))
        for (const link of edges) {
          const incoming = link.to === node.nodeId
          const to = incoming ? link.from : link.to
          const line = (incoming ? "← " : "→ ") + (link.neighborName || to) + " · " + link.kind
          pane.append(
            div(
              "graph-link",
              link.active ? button(line, () => choose(to), null, "inline") : span("", line),
              (name === "History" || node.parentCount > 1) && note("Link ", mono(link.id)),
              note(historyText(link)),
              link.properties && mono(link.properties),
              incoming && link.active && editable && g.managed && node.parentCount > node.parents.length
                ? div(
                    "actions",
                    button("Move link", () => edit.move({ ...node, parents: [link] }), "next", "bare small"),
                    button(
                      "Unlink here",
                      () => edit.unlink({ ...node, parents: [link] }),
                      "close",
                      "bare small"
                    )
                  )
                : null
            )
          )
        }
        if (!edges.length) pane.append(note("No links."))
        if (name === "History" && isSignal) {
          const rows = await query("GraphSources", { registered: true, signalId: node.signalId })
          if (!current()) return
          for (const b of rows.items.find((s) => s.id === node.signalId)?.bindings || [])
            pane.append(
              div(
                "graph-link",
                mono(b.source + " · " + b.field),
                note(historyText(b)),
                note("Binding ", mono(b.id), b.deviceId ? " · " + b.deviceId : ""),
                note(b.tags.map((t) => t.name + "=" + (t.value ?? t.mode)).join(" · "))
              )
            )
        }
        if (after) pane.append(button("First", () => show(name), "back", "bare small"))
        if (near.pageInfo.hasNextPage)
          pane.append(button("More links", () => show(name, near.pageInfo.endCursor), "next", "small"))
      }
    }
    details.replaceChildren(crumbs, heading, actions, tabs, pane)
    try {
      await show(choices[0])
    } catch (e) {
      if (epoch === selection) pane.replaceChildren(warn(e.message), button("Reload", reload, "undo"))
    }
  }
  await browse()
  if (url.has("source")) {
    history.replaceState(null, "", "#graphs")
    await edit.used(url.get("source"))
  }
}
function entry(n, prefs, choose, suffix) {
  return el(
    "button",
    {
      type: "button",
      class: "graph-entry",
      "aria-pressed": String(n.nodeId === prefs.nodeId),
      onclick: () => choose(n),
    },
    badge(n),
    span("graph-caption", n.name),
    suffix || span("muted", words(n.kind))
  )
}
function flat({ items, prefs, choose }) {
  return div(
    "graph-scroll",
    items.map((n) => div("graph-flat", entry(n, prefs, choose), note(n.pathNames.join(" / "))))
  )
}
function layers({ items, links, prefs }) {
  const all = new Map(items.map((n) => [n.nodeId, n]))
  const next = new Map(items.map((n) => [n.nodeId, []]))
  for (const l of links) {
    if (!all.has(l.from) || !all.has(l.to)) continue
    if (prefs.dir !== "IN") next.get(l.from).push([l.to, l])
    if (prefs.dir !== "OUT" && l.from !== l.to) next.get(l.to).push([l.from, l])
  }
  for (const children of next.values())
    children.sort(([a], [b]) => all.get(a).name.localeCompare(all.get(b).name))
  const queue = all.has(prefs.focus) ? [prefs.focus] : []
  const seen = new Set(queue)
  const indices = new Map(queue.map((k) => [k, 0]))
  const primary = new Set()
  for (let i = 0; i < queue.length; i++) {
    const parent = queue[i]
    for (const [key, l] of next.get(parent)) {
      if (seen.has(key)) continue
      queue.push(key)
      primary.add(l.id)
      seen.add(key)
      indices.set(key, indices.get(parent) + 1)
    }
  }
  const other = items.filter((n) => !seen.has(n.nodeId))
  return { all, next, queue, indices, primary, other }
}
function tree(ctx) {
  const { items, prefs, choose, draw } = ctx
  const { all, next, primary, other } = layers(ctx)
  const wrap = div("graph-scroll")
  function branch(id, previous) {
    const n = all.get(id)
    const children = next.get(id).filter(([, l]) => l.id !== previous)
    const open = prefs.open.has(id)
    const toggle = () => {
      if (open) prefs.open.delete(id)
      else prefs.open.add(id)
      const scroll = wrap.scrollTop
      draw()
      const replacement = $(".graph-scroll")
      if (!replacement) return
      replacement.scrollTop = scroll
      Array.from(replacement.querySelectorAll("[data-branch]"))
        .find((el) => el.dataset.branch === id)
        ?.focus({ preventScroll: true })
    }
    const row = div(
      "graph-branch",
      children.length
        ? button(null, toggle, open ? "down" : "next", "bare icon", {
            "aria-expanded": String(open),
            "aria-label": (open ? "Collapse " : "Expand ") + n.name,
            "data-branch": id,
          })
        : span("graph-spacer"),
      entry(n, prefs, choose, children.length ? span("graph-count", children.length) : null)
    )
    row.addEventListener("keydown", (event) => {
      if (!children.length) return
      if ((event.key === "ArrowLeft" && open) || (event.key === "ArrowRight" && !open)) {
        event.preventDefault()
        toggle()
      }
    })
    return div(
      "graph-limb",
      row,
      open &&
        children.length > 0 &&
        div(
          "graph-children",
          children.map(([to, l]) =>
            primary.has(l.id)
              ? branch(to, l.id)
              : div(
                  "graph-cross",
                  button("↗ " + all.get(to).name, () => choose(all.get(to)), "link", "bare small"),
                  pill(l.kind)
                )
          )
        )
    )
  }
  if (all.has(prefs.focus)) wrap.append(branch(prefs.focus))
  if (other.length) wrap.append(...other.map((n) => entry(n, prefs, choose)))
  if (!items.length) wrap.append(note("This branch is empty."))
  return wrap
}
function network(ctx) {
  const { links, prefs, choose } = ctx
  const { all, queue, indices, primary, other } = layers(ctx)
  const keys = [...queue, ...other.map((n) => n.nodeId)]
  const visible = keys.slice(0, 48)
  const levels = new Map()
  for (const id of visible) {
    const depth = indices.get(id) ?? 0
    if (!levels.has(depth)) levels.set(depth, [])
    levels.get(depth).push(id)
  }
  const width = Math.max(480, levels.size * 180 + 30)
  const height = Math.max(294, Math.max(...Array.from(levels.values(), (nodes) => nodes.length)) * 74 + 52)
  const image = svg("svg", {
    width,
    height,
    viewBox: "0 0 " + width + " " + height,
    role: "group",
    "aria-label": "Neighborhood of " + (all.get(prefs.focus)?.name ?? "graph"),
  })
  const coords = new Map()
  const step = width / levels.size
  for (const [level, nodes] of levels) {
    nodes.forEach((key, i) =>
      coords.set(key, {
        x: Math.round((level + 0.5) * step),
        y: Math.round(((height - 34) * (i + 0.5)) / nodes.length + 17),
      })
    )
  }
  image.append(
    svg(
      "defs",
      {},
      svg(
        "marker",
        { id: "graph-arrow", markerWidth: 6, markerHeight: 6, refX: 4, refY: 3, orient: "auto" },
        svg("path", { d: "M0 0L6 3L0 6Z", fill: "var(--muted)" })
      )
    )
  )
  const edges = links.filter((l) => coords.has(l.from) && coords.has(l.to))
  for (const link of edges.slice(0, 200)) {
    const a = coords.get(link.from),
      b = coords.get(link.to)
    const sign = Math.sign(b.x - a.x)
    const x1 = a.x + sign * 71,
      x2 = b.x - sign * 76
    const mid = (x1 + x2) / 2
    const cross = !primary.has(link.id)
    const curve = sign
      ? "M" +
        x1 +
        " " +
        a.y +
        " C" +
        mid +
        " " +
        (a.y - (cross ? 35 : 0)) +
        " " +
        mid +
        " " +
        (b.y - (cross ? 35 : 0)) +
        " " +
        x2 +
        " " +
        b.y
      : "M" +
        a.x +
        " " +
        (a.y - 21) +
        " C" +
        (a.x + 90) +
        " " +
        (a.y - 65) +
        " " +
        (b.x + 90) +
        " " +
        (b.y - 65) +
        " " +
        (b.x + 28) +
        " " +
        (b.y - 24)
    image.append(
      svg(
        "path",
        { class: "graph-wire" + (cross ? " cross" : ""), d: curve, "marker-end": "url(#graph-arrow)" },
        svg("title", {}, link.kind + " · " + historyText(link))
      )
    )
  }
  for (const [id, p] of coords) {
    const n = all.get(id)
    const label = n.name.length > 18 ? n.name.slice(0, 17) + "…" : n.name
    const group = svg(
      "g",
      {
        transform: "translate(" + p.x + "," + p.y + ")",
        class: "graph-point" + (n.signalId ? " signal" : ""),
        role: "button",
        tabindex: 0,
        "aria-label": n.name,
        "aria-pressed": String(id === prefs.nodeId),
      },
      svg("title", {}, n.name + " · " + n.kind),
      svg("rect", { x: -71, y: -22, width: 142, height: 44, rx: 9 }),
      svg("text", { x: 0, y: -1 }, label),
      svg("text", { x: 0, y: 13, class: "type" }, n.kind.slice(0, 18))
    )
    group.addEventListener(
      "click",
      listen(() => choose(n))
    )
    group.addEventListener(
      "keydown",
      listen((e) => {
        if (e.key === "Enter" || e.key === " ") {
          e.preventDefault()
          return choose(n)
        }
      })
    )
    image.append(group)
  }
  return div(
    "graph-scroll graph-network",
    image,
    (keys.length > 48 || edges.length > 200) &&
      note("Network limited to 48 nodes and 200 links. Narrow the depth or use List for all results.")
  )
}
