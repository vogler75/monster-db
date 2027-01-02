// The explorer reads only topology. Samples are requested explicitly by the query panel.
import {
  $,
  el,
  div,
  span,
  icon,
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
  address,
  setAddress,
  visit,
  notFound,
  databaseNotFound,
  words,
  number,
  listen,
  toast,
} from "./core.js"
import { graphEditor } from "./graph-edit.js"
import { graphQueries } from "./graph-query.js"
import { forget, graphView, isFull, limits, setFull, symbol, viewState, watchFull } from "./graph-view.js"

const saved = new Map()
const list = (s) =>
  s
    .split(",")
    .map((x) => x.trim())
    .filter(Boolean)
const warning = (text) => span("graph-limit", icon("alert", 14), text)
const warn = (text) => div("graph-warning", icon("alert"), span("", text))
const historyText = (l) => l.validFrom + " → " + (l.validTo ?? "open")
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
    views: new Map(),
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
  if (!state.databases.length) {
    root.replaceChildren(title("Graphs"), empty("Create a database to explore signals."))
    return
  }
  if (state.missing) {
    root.replaceChildren(title("Graphs"), databaseNotFound())
    return
  }
  const db = state.db
  const prefs = saved.get(db.id) ?? newState()
  saved.set(db.id, prefs)
  const defs = await pages("Graphs", "graphs", { databaseId: db.id })
  if (!root.isConnected) return
  const { params: url } = address()
  const requested = url.get("graph")
  const g = requested
    ? defs.find((d) => d.graphId === requested)
    : defs.find((d) => d.graphId === prefs.graphId) || defs[0]
  const unknown = requested && !g
  if (!unknown && prefs.graphId !== g?.graphId) {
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
  if (requested && g) {
    if (url.has("node")) prefs.nodeId = url.get("node")
    // Share an instant or chart range without serializing an entire selection.
    for (const key of ["asOf", "start", "end"]) {
      const t = url.get(key)
      if (t && t.length <= 40 && Number.isFinite(Date.parse(t))) prefs[key] = t
    }
  }
  // What a link asks for once, such as a node or an instant, leaves the address.
  if (!unknown) setAddress({ db: db.name, graph: g?.graphId })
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
  const graphPicker = select(
    [...(unknown ? [["", "Select a graph"]] : []), ...defs.map((d) => [d.graphId, d.name])],
    g?.graphId,
    { "aria-label": "Property graph", onchange: () => go(graphPicker.value) }
  )
  // Another node of the open graph replaces the entry, which would otherwise repeat its address.
  const go = (graph, node) => visit("graphs", { db: db.name, graph, node }, graph === g?.graphId)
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
  if (unknown) {
    tab.append(
      notFound(
        "Graph",
        requested,
        defs.length ? "Select another graph." : 'The database "' + db.name + '" has no graphs.'
      )
    )
    if (defs.length) $(".empty", tab).append(graphPicker)
    return
  }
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
  const columns = div("graph-columns" + (prefs.view === "Network" ? " graph-wide" : ""))
  const hide = button("Hide details", () => {
    prefs.hidden = !prefs.hidden
    fullWindow()
  })
  const full = button(null, () => setFull(!isFull()), "expand", "icon")
  function fullWindow() {
    const label = isFull() ? "Leave full screen" : "Full screen"
    full.title = label
    full.setAttribute("aria-label", label)
    full.setAttribute("aria-pressed", String(isFull()))
    hide.hidden = !isFull()
    hide.textContent = prefs.hidden ? "Show details" : "Hide details"
    columns.classList.toggle("graph-collapsed", isFull() && !!prefs.hidden)
  }
  watchFull(fullWindow)
  fullWindow()
  const explorer = div(
    "card graph-explorer",
    div(
      "graph-tools",
      modes,
      div(
        "actions",
        hide,
        tool(
          "Traversal filters",
          () => {
            filterBox.hidden = !filterBox.hidden
          },
          "filter"
        ),
        editable && g.managed && tool("Add node", () => edit.add(ctx.node), "add"),
        full
      )
    ),
    div("graph-search", icon("search"), search),
    filterBox,
    body
  )
  tab.append(overview, ...g.warnings.map(warn), columns, bottom)
  columns.append(explorer, div("card graph-side", details))
  queries.mount(bottom)
  let cursor,
    region,
    selection = 0,
    generation = 0,
    // The latest read of the whole drawing, and the last addition to it.
    reading = null,
    growing = Promise.resolve()
  const networked = () => prefs.view === "Network" && !prefs.search && !!prefs.focus
  const neighborhood = (input) =>
    query("Neighborhood", {
      graphId: g.graphId,
      direction: prefs.dir,
      edgeKinds: list(prefs.kinds),
      ...input,
    })
  let view
  // Adds a page to the drawing. Incoming links come with each node, so a link also appears
  // when its two ends arrive in different answers. Returns false at the limit.
  function merge(net, page) {
    const wanted = list(prefs.kinds)
    for (const n of page.items) {
      if (net.nodes.size >= limits.nodes && !net.nodes.has(n.nodeId)) {
        net.full = true
        break
      }
      if (!net.nodes.has(n.nodeId)) net.nodes.set(n.nodeId, n)
    }
    for (const l of [...page.edges, ...page.items.flatMap((n) => n.parents)])
      if (!wanted.length || wanted.includes(l.kind)) net.links.set(l.id, l)
  }
  // A page has at most 2,048 links. Dense networks need smaller pages.
  const dense = async (net, read) => {
    try {
      return await read(net.first)
    } catch (e) {
      if (!/2048 links|too large/.test(e.message) || net.first < 50) throw e
      net.first /= 5
      return dense(net, read)
    }
  }
  async function readPage(net) {
    const page = await dense(net, (first) =>
      neighborhood({
        nodeId: prefs.focus,
        maxDepth: prefs.depth,
        asOf: prefs.asOf || undefined,
        first,
        after: net.cursor,
      })
    )
    return () => {
      merge(net, page)
      net.read += page.items.filter((n) => net.nodes.has(n.nodeId)).length
      Object.assign(net, { total: page.totalCount, asOf: page.asOf, revision: page.revision })
      net.cursor = page.pageInfo.hasNextPage ? page.pageInfo.endCursor : null
    }
  }
  async function readNeighbors(net, nodeId) {
    const found = []
    const ids = new Set(net.nodes.keys())
    let next
    do {
      const page = await dense(net, (first) =>
        neighborhood({ nodeId, maxDepth: 1, asOf: net.asOf, first, after: next })
      )
      if (page.revision !== net.revision)
        throw Object.assign(Error("The graph changed."), { code: "STALE_CURSOR" })
      found.push(page)
      page.items.forEach((n) => ids.add(n.nodeId))
      next = page.pageInfo.hasNextPage ? page.pageInfo.endCursor : null
      // One node above the limit is enough to report that it is reached.
    } while (next && ids.size <= limits.nodes)
    // A node lists 16 incoming links. Read the rest of larger ones, which can come from any node,
    // unless the pages already had them all.
    const nodes = new Map(net.nodes)
    const links = new Map(net.links)
    for (const page of found) {
      page.items.forEach((n) => nodes.size < limits.nodes && nodes.set(n.nodeId, n))
      for (const l of [...page.edges, ...page.items.flatMap((n) => n.parents)]) links.set(l.id, l)
    }
    const known = new Map()
    for (const l of links.values()) known.set(l.to, (known.get(l.to) ?? 0) + 1)
    const hubs = [...nodes.values()].filter(
      (n) => n.parentCount > Math.max(n.parents.length, known.get(n.nodeId) ?? 0) && !net.hubs.has(n.nodeId)
    )
    const incoming = async ({ nodeId: hub }) => {
      const edges = []
      let after
      do {
        const page = await query("GraphLinks", {
          graphId: g.graphId,
          nodeId: hub,
          asOf: net.asOf,
          direction: "IN",
          first: 500,
          after,
        })
        edges.push(...page.items)
        after = page.pageInfo.hasNextPage ? page.pageInfo.endCursor : null
      } while (after)
      return { items: [], edges, hub }
    }
    for (let i = 0; i < hubs.length; i += 6)
      found.push(...(await Promise.all(hubs.slice(i, i + 6).map(incoming))))
    return () => {
      for (const page of found) {
        merge(net, page)
        if (page.hub) net.hubs.add(page.hub)
      }
      net.grown.add(nodeId)
    }
  }
  const networkKey = () => JSON.stringify([prefs.focus, prefs.depth, prefs.dir, list(prefs.kinds)])
  // The drawing outlives this page. After an edit it reads the same nodes again.
  async function readNetwork(current) {
    const old = prefs.net?.id === g.id ? prefs.net : null
    const key = networkKey()
    const same = old?.key === key
    const net = {
      id: g.id,
      key,
      nodes: new Map(),
      links: new Map(),
      hubs: new Set(),
      grown: new Set(),
      first: 250,
      read: 0,
      view: prefs.views.get(g.id) ?? viewState(),
    }
    do {
      const add = await readPage(net)
      if (!current()) return
      add()
    } while (net.cursor && same && net.read < old.read)
    for (const id of same ? old.grown : []) {
      const add = await readNeighbors(net, id)
      if (!current()) return
      add()
    }
    // The view of a graph stays when another one is opened in between.
    if (!old) Object.assign(net.view, { selected: null, lit: false })
    if (net.view.key !== key) forget(net.view)
    net.view.key = key
    prefs.views.set(g.id, net.view)
    prefs.net = net
    return net
  }
  function networkRegion(net) {
    // At the limit, keep the links that connect a node to the rest.
    const first = [],
      rest = []
    const seen = new Set([prefs.focus])
    for (const l of net.links.values()) {
      if (!net.nodes.has(l.from) || !net.nodes.has(l.to)) continue
      ;(seen.has(l.from) && seen.has(l.to) ? rest : first).push(l)
      seen.add(l.from).add(l.to)
    }
    const edges = [...first, ...rest].slice(0, limits.links)
    net.cut = first.length + rest.length > edges.length
    return { items: [...net.nodes.values()], edges, totalCount: net.total, asOf: net.asOf }
  }
  // Additions run one after another, so none is lost when the next one starts.
  function grow(read) {
    const turn = growing.then(() => extend(read))
    growing = turn.catch(() => {})
    return turn
  }
  async function extend(read) {
    for (let wait = null; reading && reading !== wait;) await (wait = reading).catch(() => {})
    const token = generation
    const { net } = prefs
    if (!ctx.fresh() || !networked() || net?.key !== networkKey()) return
    const before = net.nodes.size
    const replaced = () => token !== generation || net !== prefs.net
    try {
      const add = await read(net)
      if (!ctx.fresh()) return
      // The drawing was read again meanwhile. Add to the new one if it shows the same.
      if (replaced()) return extend(read)
      if (!add) return
      add()
    } catch (e) {
      if (!ctx.fresh()) return
      if (replaced()) return extend(read)
      if (e.code !== "STALE_CURSOR") throw e
      net.stale = true
    }
    region = networkRegion(net)
    await draw()
    return net.nodes.size - before
  }
  async function neighbors(id) {
    const added = await grow(async (net) => net.nodes.has(id) && readNeighbors(net, id))
    if (added === 0 && !prefs.net.stale && !prefs.net.full)
      toast("All neighbors that match the filters are already shown.")
  }
  // A search result opens in the drawing, also when it is outside of the loaded part.
  async function reveal(n) {
    prefs.nodeId = n.nodeId
    prefs.search = search.value = ""
    await browse()
    if (!prefs.net?.nodes.has(n.nodeId)) await grow((net) => readNeighbors(net, n.nodeId))
    await choose(n)
    view.center(n.nodeId)
  }
  async function browse(after) {
    if (!ctx.fresh()) return
    const token = ++generation
    const common = { graphId: g.graphId, asOf: prefs.asOf || undefined, first: 150, after }
    const needsList = !!prefs.search || prefs.view === "List" || !prefs.focus
    const req = needsList
      ? query("GraphNodes", { ...common, search: prefs.search })
      : networked()
        ? (reading = readNetwork(() => token === generation && ctx.fresh())).then(
            (net) => net && networkRegion(net)
          )
        : neighborhood({ ...common, nodeId: prefs.focus, maxDepth: prefs.depth })
    const data = await req
    if (!data || token !== generation || !ctx.fresh()) return
    if (!prefs.focus && data.items.length && !prefs.search && prefs.view !== "List") {
      prefs.focus = data.items[0].nodeId
      prefs.open.add(prefs.focus)
      return browse()
    }
    ctx.at = data.asOf
    cursor = data.pageInfo?.hasNextPage ? data.pageInfo.endCursor : null
    region = data
    const first =
      data.items.find((n) => n.nodeId === prefs.nodeId) ??
      data.items.find((n) => n.nodeId === prefs.focus) ??
      data.items[0]
    if (!first) {
      body.replaceChildren(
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
    if (networked()) return drawNetwork()
    const items = region.items,
      links = region.edges
    const render = prefs.search || prefs.view === "List" ? flat : tree
    const pick = prefs.view === "Network" ? reveal : choose
    const wrap = render({ items, links, prefs, choose: pick, draw })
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
  function drawNetwork() {
    const { net } = prefs
    view ??= graphView({
      state: net.view,
      onSelect: listen(choose),
      onExpand: listen(neighbors),
    })
    const left = net.total - net.read
    const bar = div(
      "graph-foot",
      span(
        "graph-shown",
        el(
          "span",
          { title: "The totals count everything in the graph, also ended and scheduled nodes and links." },
          number(region.items.length) +
            " of " +
            number(g.nodeCount) +
            " nodes · " +
            number(region.edges.length) +
            " of " +
            number(g.linkCount) +
            " links"
        ),
        left > 0 &&
          // Neighbors can be among them. Only the next pages tell.
          span("", (net.grown.size ? "Up to " : "") + number(left) + " more nodes match the filters"),
        (net.full || region.items.length >= limits.nodes) &&
          warning("Limit of " + number(limits.nodes) + " nodes reached. Focus on a node or use the filters."),
        net.cut &&
          warning("Limit of " + number(limits.links) + " links reached. Filter by edge kind or depth.")
      ),
      div(
        "actions",
        prefs.focus !== g.root && button("Root", () => focus(g.root), "undo", "bare small"),
        net.cursor &&
          !net.stale &&
          region.items.length < limits.nodes &&
          button("More", () => grow(async (net) => net.cursor && readPage(net)), "add", "small")
      )
    )
    const message = div("graph-stale")
    if (net.stale)
      message.append(
        warn("The graph changed since it was opened."),
        button("Reload", reload, "undo", "small")
      )
    if (view.element.parentNode === body) {
      // Replace only what is around the drawing. It keeps its focus and its pointer.
      while (view.element.nextSibling) view.element.nextSibling.remove()
      body.append(message, bar)
    } else body.replaceChildren(view.element, message, bar)
    view.select(prefs.nodeId)
    return view.show({ nodes: region.items, links: region.edges, focus: prefs.focus, dir: prefs.dir })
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
      div("actions", symbol(node), el("h2", null, node.name), pill(words(node.kind))),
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
    if (networked())
      actions.append(
        prefs.net.nodes.has(node.nodeId)
          ? button("Load neighbors", () => neighbors(node.nodeId), "graph", "small")
          : button("Show in network", () => reveal(node), "graph", "small")
      )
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
  if (url.has("source")) await edit.used(url.get("source"))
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
    symbol(n),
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
  const primary = new Set()
  for (const parent of queue) {
    for (const [key, l] of next.get(parent)) {
      if (seen.has(key)) continue
      queue.push(key)
      primary.add(l.id)
      seen.add(key)
    }
  }
  const other = items.filter((n) => !seen.has(n.nodeId))
  return { all, next, primary, other }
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
