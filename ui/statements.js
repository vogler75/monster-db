// The query log of one node: recent and slow statements, live.
import {
  el,
  div,
  span,
  pill,
  button,
  input,
  select,
  note,
  title,
  section,
  table,
  toast,
  dialog,
  empty,
  number,
  words,
  api,
  can,
  signedIn,
  state,
} from "./core.js"

const PAGE = 50
const LIMIT = 500
const tones = { SUCCEEDED: "green", RUNNING: "blue", FAILED: "amber" }
const languages = { SQL: "SQL", INFLUXQL: "InfluxQL", PROMQL: "PromQL" }
const sources = { POSTGRES: "PostgreSQL", HTTP: "InfluxDB or Prometheus endpoint", API: "Console or API" }
const view = { node: null, order: "NEWEST", language: "", state: "", search: "" }
let load = null

function duration(ms) {
  if (ms < 1000) return number(ms) + " ms"
  if (ms < 60000) return number(ms / 1000) + " s"
  return Math.floor(ms / 60000) + " min " + Math.floor((ms % 60000) / 1000) + " s"
}
const stamp = (value) => value.slice(0, 10) + " " + value.slice(11, 23)

function details(s) {
  const facts = [
    ["Started (UTC)", stamp(s.startedAt)],
    [s.state === "RUNNING" ? "Running for" : "Duration", duration(s.durationMs)],
    ["Language", languages[s.language]],
    [s.language === "PROMQL" ? "Samples" : "Rows", number(s.rowCount)],
    ["Parameters", number(s.parameterCount)],
    ["User", s.user],
    ["Database", s.database],
    ["Application", s.application || "—"],
    ["Client", s.clientAddress || "—"],
    ["Source", sources[s.source]],
    ["In transaction", s.inTransaction ? "Yes" : "No"],
  ]
  const copy = async () => {
    // Plain HTTP on a LAN has no clipboard access.
    if (!navigator.clipboard) throw Error("The browser allows copying only over HTTPS or on localhost.")
    await navigator.clipboard.writeText(s.statement)
    toast("Statement copied")
  }
  const open = () => {
    state.draft = { database: s.database, language: s.language, statement: s.statement }
    d.close()
    location.hash = "#query"
  }
  const d = dialog(
    "Statement " + s.id,
    [
      div("", pill(words(s.state), tones[s.state])),
      el("pre", { class: "statement-text", tabindex: 0 }, s.statement),
      s.truncated && note("The log keeps only the first 4,096 bytes of a statement."),
      s.errorCode && div("error-box", s.errorCode + " · " + s.errorMessage),
      table(["Detail", "Value"], facts, "statement-facts"),
    ],
    {
      wide: true,
      footer: div(
        "modal-actions",
        button("Copy", copy, "copy"),
        !s.truncated && button("Open in query editor", open, "console")
      ),
    }
  )
}

const row = (s) => [
  stamp(s.startedAt),
  span("duration", duration(s.durationMs)),
  pill(words(s.state), tones[s.state]),
  languages[s.language],
  number(s.rowCount),
  s.user,
  button(s.statement.replace(/\s+/g, " ").slice(0, 300), () => details(s), null, "inline statement", {
    title: s.errorMessage || null,
  }),
]

// Called by the periodic refresh. Keeps the filters and the focus.
export const refreshStatements = () => load?.()

export async function statements(root, signIn) {
  const body = div("")
  const summary = span("muted")
  let first = PAGE,
    run = 0,
    previous = ""
  const update = async () => {
    const revision = ++run
    const { sqlStatements: log } = await api("SqlStatements", {
      node: view.node,
      order: view.order,
      language: view.language || null,
      state: view.state || null,
      search: view.search || null,
      first,
    })
    if (revision !== run || !root.isConnected) return
    const next = JSON.stringify([first, log])
    if (next === previous) return
    previous = next
    summary.textContent =
      number(log.matchCount) +
      (log.matchCount === 1 ? " statement" : " statements") +
      " · keeps the last " +
      number(log.capacity)
    if (!log.capacity) {
      summary.textContent = ""
      body.replaceChildren(empty("The log is turned off. Set query_log.entries in the node configuration."))
      return
    }
    if (!log.items.length) {
      body.replaceChildren(
        empty(
          log.totalCount
            ? "No statement matches."
            : can("QUERY_ADMIN")
              ? "No statements since the start."
              : "None of your own statements yet."
        )
      )
      return
    }
    const more = log.matchCount > log.items.length && first < LIMIT
    body.replaceChildren(
      table(
        ["Started (UTC)", "Duration", "State", "Language", "Rows", "User", "Statement"],
        log.items.map(row),
        "statements"
      ),
      ...(more
        ? [
            div(
              "modal-actions",
              button(
                "Show more",
                () => {
                  first = Math.min(LIMIT, first * 2)
                  return update()
                },
                "down"
              )
            ),
          ]
        : [])
    )
  }
  load = update
  const changed = (key) => (e) => {
    view[key] = e.target.value
    first = PAGE
    return update()
  }
  const nodes = state.status.cluster.nodes
  view.node = nodes.some((n) => n.id === view.node) ? view.node : state.status.localNode.id
  let typing
  const search = input({
    type: "search",
    value: view.search,
    placeholder: "Find text, user, database or application",
    "aria-label": "Find statements",
    oninput: (e) => {
      clearTimeout(typing)
      return new Promise((resolve) => {
        typing = setTimeout(resolve, 250)
      }).then(() => changed("search")(e))
    },
  })
  root.replaceChildren(
    title(
      "Query log",
      "The last SQL, InfluxQL and PromQL statements of this node, kept in memory until it restarts.",
      nodes.length > 1 &&
        select(
          nodes.map((n) => [n.id, "Node " + n.id]),
          view.node,
          { "aria-label": "Node", onchange: changed("node") }
        )
    ),
    section(
      "Statements",
      [
        !can("QUERY_ADMIN") &&
          div(
            "statement-scope",
            note("You see only your own statements. Administrators see all of them."),
            !signedIn() &&
              state.status.capabilities.passwordAccess &&
              button("Sign in", signIn, "signin", "small")
          ),
        div(
          "statement-filters",
          select(
            [
              ["NEWEST", "Newest first"],
              ["SLOWEST", "Slowest first"],
            ],
            view.order,
            { "aria-label": "Order", onchange: changed("order") }
          ),
          select([["", "All languages"], ...Object.entries(languages)], view.language, {
            "aria-label": "Language",
            onchange: changed("language"),
          }),
          select(
            [
              ["", "All states"],
              ["RUNNING", "Running"],
              ["SUCCEEDED", "Succeeded"],
              ["FAILED", "Failed"],
              ["CANCELLED", "Cancelled"],
            ],
            view.state,
            { "aria-label": "State", onchange: changed("state") }
          ),
          search
        ),
        body,
      ],
      summary
    )
  )
  await update()
}
