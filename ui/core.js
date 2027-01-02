// UI primitives. Render all identifiers, query results and server messages as text.
export const $ = (selector, root = document) => root.querySelector(selector)
export const $$ = (selector, root = document) => Array.from(root.querySelectorAll(selector))
export const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms))
export function el(tag, attrs, ...items) {
  const node = document.createElement(tag)
  let value
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v == null || v === false) continue
    if (k === "value") value = v
    else if (k.startsWith("on") && typeof v === "function") node.addEventListener(k.slice(2), listen(v))
    else node.setAttribute(k, v === true ? "" : v)
  }
  node.append(...items.flat(Infinity).filter((x) => x != null && x !== false))
  if (value != null) node.value = value
  return node
}
export function svg(tag, attrs, ...items) {
  const node = document.createElementNS("http://www.w3.org/2000/svg", tag)
  for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v)
  node.append(...items.flat())
  return node
}
const shapes = {
  graph:
    "M5 8a3 3 0 1 0 0-6 3 3 0 1 0 0 6M19 11a3 3 0 1 0 0-6 3 3 0 1 0 0 6M9 22a3 3 0 1 0 0-6 3 3 0 1 0 0 6M8 6l8 1.5M6 8l2.2 8M11 17l6-6",
  grid: "M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z",
  db: "M4 6a8 3 0 1 1 16 0 8 3 0 1 1-16 0m0 0v12c0 4 16 4 16 0V6M4 12c0 4 16 4 16 0",
  server: "M3 4h18v6H3z M3 14h18v6H3z M7 7h1m-1 10h1",
  console: "M4 5l7 7-7 7m9 0h8",
  settings: "M3 6h4m4 0h10M3 18h10m4 0h4M7 3v6h4V3z M13 15v6h4v-6z",
  add: "M12 5v14M5 12h14",
  close: "M6 6l12 12M6 18L18 6",
  start: "M6 4l13 8-13 8z",
  stop: "M5 5h14v14H5z",
  chart: "M3 4v16h18M6 15l5-6 4 3 6-7",
  table: "M3 4h18v16H3zM3 10h18M3 15h18M10 10v10",
  network: "M8 3h8v6H8z M2 16h7v5H2z M15 16h7v5h-7zM12 9v4M5 16v-3h14v3",
  next: "M9 5l7 7-7 7",
  back: "M15 5l-7 7 7 7",
  down: "M5 9l7 7 7-7",
  undo: "M4 10a8 8 0 1 1 1 7M4 4v6h6",
  check: "M4 12l5 5L20 6",
  copy: "M8 8h12v13H8z M16 8V3H4v13h4",
  download: "M5 15v5h14v-5M12 3v12m-5-5 5 5 5-5",
  clock: "M3 12a9 9 0 1 1 18 0 9 9 0 1 1-18 0m9-5v5l3 2",
  expand: "M4 10V4h6M14 4h6v6M20 14v6h-6M10 20H4v-6",
  flash: "M13 2 4 14h7l-1 8 10-13h-8z",
  pulse: "M2 12h5l3-9 4 18 3-9h5",
  key: "M14 14a6 6 0 1 0-4-4L3 17v4h4v-3h3zM16 8h.01",
  signin: "M14 4h6v16h-6M4 12h12m-5-5 5 5-5 5",
  signout: "M10 4H4v16h6m-1-8h12m-5-5 5 5-5 5",
  filter: "M3 6h18M6 12h12m-9 6h6",
  alert: "M12 3 2 21h20L12 3zm0 6v5m0 3v.2",
  trash: "M4 6h16M9 6V3h6v3m-9 0 1 15h10l1-15m-8 4v7m4-7v7",
  link: "M10 13a5 5 0 0 0 7 0l3-3a5 5 0 1 0-7-7l-2 2M14 11a5 5 0 0 0-7 0l-3 3a5 5 0 1 0 7 7l2-2",
  code: "M7 7l-5 5 5 5m10-10 5 5-5 5M14 4l-4 16",
  edit: "M3 16v5h5L21 8l-5-5L3 16zm10-10 5 5",
  search: "M16 16l5 5M3 10a7 7 0 1 1 14 0 7 7 0 1 1-14 0",
}
export const icon = (name, size = 17) =>
  svg(
    "svg",
    {
      "aria-hidden": true,
      width: size,
      height: size,
      viewBox: "0 0 24 24",
      fill: "none",
      stroke: "currentColor",
      "stroke-linecap": "round",
      "stroke-linejoin": "round",
      "stroke-width": 1.8,
    },
    svg("path", { d: shapes[name] })
  )
export const div = (cls, ...parts) => el("div", { class: cls }, parts)
export const span = (cls, ...parts) => el("span", { class: cls }, parts)
export const note = (...parts) => el("p", { class: "note" }, parts)
export const pill = (text, tone = "") => span("pill " + tone, text)
export const mono = (text) => el("code", null, text)
export const button = (text, onclick, symbol, cls = "", attrs = {}) =>
  el("button", { type: "button", class: "button " + cls, onclick, ...attrs }, symbol && icon(symbol), text)
export const tool = (text, onclick, symbol, cls = "") =>
  button(null, onclick, symbol, "icon " + cls, { title: text, "aria-label": text })
export const title = (text, sub, ...actions) =>
  div("title", div("", el("h1", null, text), sub && note(sub)), div("actions", actions))
export const section = (name, body, tools, cls = "") =>
  el("section", { class: "card " + cls }, div("section-head", el("h2", null, name), tools), body)
export const empty = (text, action) => div("empty", note(text), action)
export function table(head, rows, cls = "") {
  return div(
    "scroll",
    el(
      "table",
      { class: cls },
      el(
        "thead",
        null,
        el(
          "tr",
          null,
          head.map((label) => el("th", { scope: "col" }, label))
        )
      ),
      el(
        "tbody",
        null,
        rows.map((row) =>
          el(
            "tr",
            null,
            row.map((x) => el("td", null, x))
          )
        )
      )
    )
  )
}
export const field = (label, input, hint) =>
  el("label", { class: "field" }, span("label", label), input, hint && el("small", null, hint))
export const input = (attrs = {}) => el("input", { type: "text", autocomplete: "off", ...attrs })
export const select = (options, value, attrs = {}) =>
  el(
    "select",
    { ...attrs, value },
    options.map((item) => {
      const [v, s] = Array.isArray(item) ? item : [item, item]
      return el("option", { value: v }, s)
    })
  )
export const types = [
  "TEXT",
  "INT64",
  "INT32",
  "FLOAT64",
  "FLOAT32",
  "BOOLEAN",
  "TIMESTAMP_NS",
  "JSONB",
  "JSON",
  "DECIMAL",
  "UINT64",
  "BYTES",
  "TEXT_ARRAY",
  "INT64_ARRAY",
]
export const number = (v) =>
  v == null
    ? "—"
    : (typeof v === "string" && /^\d+$/.test(v) ? BigInt(v) : Number(v)).toLocaleString("en-US", {
        maximumFractionDigits: 2,
      })
export function bytes(v) {
  if (v == null) return "—"
  let n = Number(v),
    i = 0
  while (n >= 1024 && i < 6) {
    n /= 1024
    i++
  }
  return number(n) + " " + ["B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB"][i]
}
export function duration(ms) {
  if (ms < 1000) return number(ms) + " ms"
  if (ms < 60000) return number(ms / 1000) + " s"
  return Math.floor(ms / 60000) + " min " + Math.floor((ms % 60000) / 1000) + " s"
}
export const files = (count) => number(count) + (Number(count) === 1 ? " file" : " files")
export function progress(label, value, total, format = number) {
  return div(
    "work-progress",
    div("work-line", span("", label), span("muted", format(value) + " / " + format(total))),
    el("progress", { "aria-label": label, max: Number(total), value: Number(value) })
  )
}
export const time = (ts) => (ts == null ? "—" : new Date(ts).toISOString().slice(11, 19))
export const words = (s) =>
  s ? s[0].toUpperCase() + s.slice(1).toLowerCase().replaceAll("_", " ") : "Unknown"
export const quote = (id) => '"' + id.replaceAll('"', '""') + '"'
export const wait = async (target, work) => {
  const disabled = target.disabled
  target.disabled = true
  target.setAttribute("aria-busy", "true")
  try {
    return await work()
  } finally {
    target.disabled = disabled
    target.removeAttribute("aria-busy")
  }
}
let toastTimer
export function toast(text, error = false) {
  const node = $("#toast")
  node.className = error ? "error" : ""
  node.replaceChildren(icon(error ? "alert" : "check"), span("", text))
  clearTimeout(toastTimer)
  toastTimer = setTimeout(() => node.replaceChildren(), error ? 8000 : 4000)
}
export function showError(err) {
  if (err.name === "AbortError") return
  const diagnostic = $("#dialog[open] [role=alert]")
  if (diagnostic) diagnostic.textContent = err.message
  else toast(err.message, true)
}
export const listen = (fn) => async (event) => {
  try {
    await fn(event)
  } catch (err) {
    showError(err)
  }
}
export function dialog(name, contents, { submit, ok = "Save", danger = false, wide = false, footer } = {}) {
  const d = $("#dialog")
  if (d.open) d.close()
  const cancel = () => d.close()
  const diagnostic = div("error-box")
  diagnostic.setAttribute("role", "alert")
  const submitButton = button(ok, null, null, danger ? "danger" : "primary", { type: "submit" })
  const form = el(
    "form",
    {
      onsubmit: async (ev) => {
        ev.preventDefault()
        if (!submit || submitButton.disabled) return
        diagnostic.replaceChildren()
        const result = await wait(submitButton, submit)
        if (result !== false && form.isConnected) cancel()
      },
    },
    div("modal-head", el("h2", { id: "modal-heading" }, name), tool("Close", cancel, "close")),
    div("modal-body", contents, diagnostic),
    footer || (submit && div("modal-actions", button("Cancel", cancel), submitButton))
  )
  d.className = wide ? "wide" : ""
  d.replaceChildren(form)
  d.showModal()
  return d
}

// The operation library also feeds the contract suite and third-party clients.
const definitions = new Map()
const library = fetch("./operations.graphql").then(async (r) => {
  if (!r.ok) throw Error("The operation library is unavailable")
  const text = await r.text()
  for (const entry of text.trim().split(/\r?\n(?=(?:query|mutation|fragment|subscription) )/)) {
    const [, name] = entry.match(/^\w+\s+(\w+)/)
    definitions.set(name, entry.trim())
  }
})
async function operation(name) {
  await library
  const queue = new Set([name]),
    parts = []
  for (const key of queue) {
    const part = definitions.get(key)
    if (!part) throw Error("Unknown GraphQL operation " + key)
    parts.push(part)
    for (const [, fragment] of part.matchAll(/\.\.\.(\w+)/g)) queue.add(fragment)
  }
  return parts.join("\n")
}
let authorization = ""
// A password needs its account name. An access token identifies the account on its own.
export const authenticate = (secret, account = "") => {
  if (!secret) authorization = ""
  else if (account)
    authorization = "Basic " + btoa(String.fromCharCode(...new TextEncoder().encode(account + ":" + secret)))
  else authorization = "Bearer " + secret
}
export const signedIn = () => authorization !== ""
export function save(url, filename) {
  const link = el("a", { href: url, download: filename })
  document.body.append(link)
  link.click()
  link.remove()
}
// A browser download cannot carry the token, so signed-in sessions fetch the file first.
export async function download(path, filename) {
  if (!authorization) return save(path, filename)
  const response = await fetch(path, {
    headers: { Authorization: authorization },
    redirect: "error",
    cache: "no-store",
  })
  if (!response.ok) {
    const { error } = await response.json().catch(() => ({}))
    throw Error(error || "Download failed with HTTP " + response.status)
  }
  const url = URL.createObjectURL(await response.blob())
  save(url, filename)
  setTimeout(() => URL.revokeObjectURL(url), 60000)
}
export const state = {
  status: null,
  databases: [],
  db: null,
  // The database of the address, if it cannot be opened.
  missing: null,
  route: "overview",
  // The address that the open page was loaded for, or has set itself.
  hash: null,
  page: 0,
}
export const can = (permission) =>
  state.status?.viewer?.permissions.includes(permission) &&
  !(state.status?.redundancy && !state.status.redundancy.writable && permission.endsWith("_WRITE"))
// Plain HTTP on a private LAN can lack randomUUID. Query jobs need a unique request ID.
export const requestId = () =>
  crypto.randomUUID?.() ??
  Array.from(crypto.getRandomValues(new Uint8Array(16)), (n) => n.toString(16).padStart(2, "0")).join("")
export async function api(operationName, variables = {}) {
  const query = await operation(operationName)
  const headers = { "Content-Type": "application/json" }
  if (authorization) headers.Authorization = authorization
  let response
  try {
    response = await fetch("../graphql", {
      method: "POST",
      headers,
      redirect: "error",
      cache: "no-store",
      body: JSON.stringify({ query, operationName, variables }),
      // A statement may use its whole time limit before the server answers.
      signal: AbortSignal.timeout(Math.max(18000, (variables.input?.timeoutMs ?? 0) + 8000)),
    })
  } catch {
    throw Object.assign(Error("Could not reach the management API."), { code: "OFFLINE" })
  }
  if ([401, 403].includes(response.status))
    throw Object.assign(Error("The sign-in was rejected."), { code: "AUTH" })
  if (
    response.status === 503 &&
    (
      await response
        .clone()
        .json()
        .catch(() => null)
    )?.code === "57P03"
  )
    throw Object.assign(Error("MonsterDB is starting."), { code: "STARTING" })
  if (!response.ok)
    throw Object.assign(Error("Management API returned HTTP " + response.status), { code: "HTTP" })
  const { data, errors } = await response.json()
  if (errors?.length)
    throw Object.assign(Error(errors.map((e) => e.message).join(" · ")), { code: errors[0].extensions?.code })
  return data
}
export async function pages(operationName, field, variables = {}, cursor = "after") {
  let after = null
  const items = []
  do {
    const page = (await api(operationName, { ...variables, [cursor]: after }))[field]
    items.push(...page.items)
    after = page.pageInfo.hasNextPage ? page.pageInfo.endCursor : null
  } while (after)
  return items
}
export async function databases() {
  state.databases = await pages("DatabaseList", "databases")
  return state.databases
}

// The address names the page and what it shows, for example #graphs?db=lab&graph=home.
export function address() {
  const [page, ...query] = location.hash.slice(1).split("?")
  return { page, params: new URLSearchParams(query.join("?")) }
}
export function href(page, params) {
  const query = new URLSearchParams(Object.entries(params).filter(([, value]) => value != null))
  return "#" + page + (query.size ? "?" + query : "")
}
/** Opens a page. `replace` keeps the current page out of the history. */
export function visit(page, params, replace = false) {
  const next = href(page, params)
  if (next === location.hash) window.dispatchEvent(new Event("reload-page"))
  else if (replace) location.replace(next)
  else location.hash = next
}
/** Describes the open page without loading it again. `push` lets Back return to what it showed before. */
export function setAddress(params, push = false) {
  // Another link has just been opened, and its event is still on its way.
  if (location.hash !== state.hash) return
  const next = href(state.route, params)
  if (next !== location.hash) history[push ? "pushState" : "replaceState"](null, "", next)
  state.hash = location.hash
  window.dispatchEvent(new Event("address"))
}
/** Applies the database of the address. Without one, the current database stays. */
export function resolveDatabase() {
  const list = state.databases
  const name = address().params.get("db")
  const db = name ? list.find((d) => d.name === name) : list.find((d) => d.name === state.db?.name) || list[0]
  state.missing = db || !list.length ? null : name
  if (db || !list.length) state.db = db
}
export const notFound = (kind, name, next) =>
  section(
    kind + " not found",
    empty(kind + ' "' + name + '" does not exist, or you do not have access to it. ' + next)
  )
export const databaseNotFound = () =>
  notFound("Database", state.missing, "Select another database in the top bar.")
export async function explore(db) {
  const first = await api("ExploreDatabase", { db })
  const all = async (name, cursor) => {
    let page = first[name]
    const result = [...page.items]
    while (page.pageInfo.hasNextPage) {
      page = (await api("ExploreDatabase", { db, [cursor]: page.pageInfo.endCursor }))[name]
      result.push(...page.items)
    }
    return result
  }
  const [tables, views, influx] = await Promise.all([
    all("tables", "tablesAfter"),
    all("measurements", "viewsAfter"),
    all("influxDatabases", "influxAfter"),
  ])
  return { tables, views, influx }
}
export const issues = (errors) => errors.map((e) => e.code + " · " + e.message).join("\n")
const pending = new Map()
export async function change(name, body, { reload = true } = {}) {
  const canonical = JSON.stringify([name, body])
  const key = pending.get(canonical) || requestId()
  pending.set(canonical, key)
  let receipt
  try {
    receipt = Object.values(await api(name, { input: { ...body, requestId: key } }))[0]
  } catch (e) {
    if (!["OFFLINE", "STARTING", "HTTP", "UNAVAILABLE"].includes(e.code)) {
      pending.delete(canonical)
      throw e
    }
  }
  for (let i = 0; i < 3 && receipt?.state !== "APPLIED" && receipt?.state !== "REJECTED"; i++) {
    await pause(500 * (i + 1))
    try {
      const isGraph = ["ApplyGraph", "NewMappedGraph", "DropGraph"].includes(name)
      receipt = (
        await api(isGraph ? "CheckGraphOperation" : "CheckOperation", {
          requestId: key,
          graphDatabaseId: isGraph ? body.databaseId : undefined,
        })
      ).operation
    } catch {
      break
    }
  }
  if (!receipt || receipt.state === "PENDING")
    throw Error("Outcome unknown for " + key + ". Retry without changes to reuse the request ID.")
  pending.delete(canonical)
  if (receipt.state === "REJECTED") {
    const conflict = reload && receipt.issues.some((e) => e.code === "REVISION_CONFLICT")
    if (conflict) window.dispatchEvent(new Event("reload-page"))
    throw Error(
      issues(receipt.issues) +
        (conflict
          ? " · Reloaded the current version. Close this form and review it before trying again."
          : "")
    )
  }
  return receipt
}
