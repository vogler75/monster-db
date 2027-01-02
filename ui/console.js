import {
  $,
  el,
  div,
  span,
  note,
  pill,
  icon,
  button,
  tool,
  input,
  select,
  field,
  dialog,
  title,
  section,
  table,
  toast,
  listen,
  showError,
  number,
  bytes,
  words,
  time,
  progress,
  mono,
  empty,
  wait,
  requestId,
  authenticate,
  signedIn,
  state,
  can,
  api,
  change,
  issues,
  databases,
  resolveDatabase,
  address,
  href,
  visit,
} from "./core.js"
import { lineChart } from "./charts.js"
import { catalog } from "./catalog.js"
import { graphs } from "./graphs.js"
import { setFull } from "./graph-view.js"
import { editor } from "./editor.js"
import { statements, refreshStatements } from "./statements.js"
import { startupProgress, describe, waitForStart } from "./startup.js"
import { activeActive, writerRole, writerNotice } from "./active-active.js"

const content = $("#content")
const routes = {
  overview: { name: "Overview", icon: "grid", render: overview },
  databases: { name: "Databases", icon: "db", render: catalog, permission: "CATALOG_READ", database: true },
  graphs: { name: "Graphs", icon: "graph", render: graphs, permission: "DATA_READ", database: true },
  query: { name: "Query editor", icon: "console", render: editor, permission: "DATA_READ", database: true },
  statements: {
    name: "Query log",
    icon: "clock",
    render: (root) => statements(root, () => login("")),
    permission: "DATA_READ",
  },
  redundancy: { name: "Redundancy", icon: "network", render: redundancy },
  replication: { name: "Active-active", icon: "network", render: delivery },
  settings: { name: "Settings", icon: "settings", render: settings, permission: "CONFIG_READ" },
}
// A page that can take over a new address without being drawn again.
let open = null
let inFlight = false,
  active = true,
  disconnected = false,
  starting = null
let selected = null,
  minutes = 5,
  metric = null,
  scope = "CLUSTER"
const metrics = {
  cpuCores: ["CPU usage (cores)", "", number],
  pointsPerSecond: ["Ingest rate", " pts/s", number],
  queryP95Ms: ["Query p95", " ms", number],
  activeQueries: ["Active queries", "", number],
  memoryBytes: ["Process memory", "", bytes],
  indexBytes: ["Time series index", "", bytes],
}
function login(message) {
  // Stops the periodic refresh from drawing over the form.
  state.status = null
  $("body").classList.add("signed-out")
  const account = input({ name: "username", autocomplete: "username", autofocus: true })
  const secret = input({
    type: "password",
    name: "token",
    autocomplete: "current-password",
    required: true,
  })
  const submit = button("Connect", null, "key", "primary", { type: "submit" })
  const alert = div("error-box", message)
  const form = el(
    "form",
    {
      class: "login card",
      onsubmit: async (ev) => {
        ev.preventDefault()
        await wait(submit, async () => {
          const name = account.value.trim()
          authenticate(name ? secret.value : secret.value.trim(), name)
          secret.value = ""
          try {
            await connect()
          } catch (e) {
            authenticate("")
            alert.textContent = e.message
            secret.focus()
          }
        })
      },
    },
    div("login-brand", el("img", { src: "brand.svg", width: 44, height: 44, alt: "" }), "MonsterDB"),
    el("h1", null, "Connect to your node"),
    note(location.host),
    field("Account", account, "Not needed with an access token."),
    field("Password or access token", secret, "Stored in memory until you leave this page."),
    alert,
    submit
  )
  content.replaceChildren(form)
  account.focus()
}
async function connect() {
  const status = await api("Dashboard")
  state.status = status
  disconnected = false
  $("body").classList.remove("signed-out")
  $("#account").replaceChildren(
    div(
      "identity",
      span("avatar", status.viewer.displayName.slice(0, 2).toUpperCase()),
      div(
        "identity-copy",
        el("strong", null, status.viewer.displayName),
        span("muted", "v" + status.capabilities.serverVersion)
      )
    ),
    ...(signedIn()
      ? [button("Sign out", () => location.reload(), "signout", "small")]
      : status.capabilities.passwordAccess && !status.viewer.permissions.includes("CONFIG_WRITE")
        ? [button("Sign in", () => login(""), "signin", "small primary")]
        : [])
  )
  await render()
}
// No election has ever taken place. Only a standalone node needs a single copy.
function uninitialized(cluster) {
  return cluster.requiredDurableCopies === 1
    ? "This data directory is not initialized. If this is a new database, stop the server and start it once with --bootstrap."
    : "This node has not joined a cluster yet. For a new cluster, start only node 1 once with --bootstrap."
}
function statusNotice(cluster, pair, localNode) {
  if (disconnected && starting) return "The database is starting. " + starting + "…"
  if (disconnected) return "Connection lost. Showing the last known state. Reconnecting…"
  if (state.status.activeActive) return writerNotice(state.status.activeActive)
  if (pair) {
    if (pair.state === "SWITCHING")
      return pair.peerAppliedIndex == null
        ? "The switch is waiting for the other node. Writes are paused until it returns or you recover this node."
        : "Switching active nodes. Writes are temporarily paused."
    if (pair.state === "WAITING_FOR_CONFIRMATION")
      return "Waiting for the other node to confirm the active role. Writes are paused."
    if (pair.role === "PASSIVE" && (pair.state === "ALONE" || cluster.quorum !== "AVAILABLE")) {
      return localNode.ready
        ? "Waiting for the active node. Local reads remain available, but data may be outdated until replication resumes."
        : "Waiting for the active node. The local replica is not ready for reads."
    }
    if (pair.state !== "IN_SYNC" && pair.role === "ACTIVE" && pair.requireTwoCopies)
      return "Writes are paused until both nodes are in sync. This pair requires two copies."
    if (pair.state !== "IN_SYNC")
      return pair.writable
        ? "Redundancy degraded. Writes may have only one durable copy."
        : "This node is read-only. Its data may be behind the active node."
    if (cluster.quorum !== "AVAILABLE")
      return "Checking the active node. The latest replication status could not be confirmed."
    return null
  }
  const other = cluster.nodes.filter((n) => n.health === "INCOMPATIBLE")
  if (other.length)
    return (
      other.map((n) => "Node " + n.id + " runs MonsterDB " + (n.version || "unknown")).join(". ") +
      ". Replication is refused until all nodes run the same version."
    )
  if (cluster.quorum === "AVAILABLE") return null
  if (cluster.quorum === "UNKNOWN" && cluster.term === "0") return uninitialized(cluster)
  return (
    "Quorum is " + words(cluster.quorum).toLowerCase() + ". Only local diagnostics can be treated as current."
  )
}
const picker = $("#database select")
picker.before(icon("db", 18))
picker.addEventListener("change", () => {
  // A query started before the page has followed already uses the new database.
  state.db = state.databases.find((d) => d.id === picker.value)
  state.missing = null
  visit(currentRoute(), { db: state.db.name })
})
let listed = ""
/** Leaves an open selector alone: the periodic refresh comes here every few seconds. */
function showDatabase() {
  $("#database").hidden = !routes[state.route].database || !state.databases.length
  const names = JSON.stringify(state.databases.map((d) => [d.id, d.name]))
  if (names !== listed) {
    listed = names
    picker.replaceChildren(
      el("option", { value: "", hidden: true }, "Select a database"),
      ...state.databases.map((d) => el("option", { value: d.id }, d.name))
    )
  }
  const value = state.missing ? "" : (state.db?.id ?? "")
  if (picker.value !== value) picker.value = value
}
/** Links between pages keep the database. The link to the open page stays on what it shows. */
function pageLink(id) {
  if (!routes[id].database) return "#" + id
  if (id === address().page) return location.hash
  return href(id, { db: address().params.get("db") || state.db?.name })
}
function chrome() {
  const { cluster, localNode, activeActive: dual } = state.status
  const valid = cluster.quorum === "AVAILABLE" && !disconnected
  const pair = state.status.redundancy
  const healthy =
    valid &&
    (!dual || (dual.connected && dual.acceptingWrites)) &&
    (!pair || pair.state === "IN_SYNC") &&
    cluster.nodes.every((n) => n.health === "HEALTHY")
  const label = disconnected
    ? starting
      ? "Starting"
      : "Disconnected"
    : healthy
      ? "Healthy"
      : valid
        ? "Degraded"
        : "No quorum"
  $("#cluster-label").replaceChildren(
    span("kicker", dual ? "Active-active" : pair ? "Redundancy pair" : "Cluster"),
    div("cluster-name", icon("network", 18), el("strong", { title: cluster.id }, cluster.id)),
    span(
      "health " + (healthy ? "good" : "warn"),
      span("dot"),
      dual && !disconnected
        ? "Writer " + dual.nodeId + " · " + words(dual.state)
        : pair && !disconnected
          ? words(pair.role) + " · " + words(pair.state)
          : label
    )
  )
  $("#navigation").replaceChildren(
    ...Object.entries(routes)
      .filter(
        ([key, r]) =>
          (key !== "replication" || dual) &&
          (key !== "redundancy" || pair) &&
          (!r.permission || can(r.permission))
      )
      .map(([id, r]) =>
        el(
          "a",
          { href: pageLink(id), "data-page": id, "aria-current": id === state.route ? "page" : null },
          icon(r.icon, 19),
          r.name
        )
      )
  )
  const page = routes[state.route].name
  document.title = page + " · MonsterDB"
  $("#breadcrumbs").replaceChildren(
    icon("server"),
    span("", "Node " + localNode.id),
    icon("next", 14),
    el("strong", null, page)
  )
  $("#role").replaceChildren(
    ...(dual ? [pill(writerRole(dual.nodeId), "blue")] : []),
    ...(pair ? [pill(pair.writable ? "Active · writable" : "Read only", pair.writable ? "blue" : "")] : [])
  )
  showDatabase()
  const notice = statusNotice(cluster, pair, localNode)
  $("#notice").replaceChildren(...(notice ? [div("notice", icon("alert"), notice)] : []))
  $("#tools").replaceChildren(
    el(
      "button",
      {
        class: "live " + (active && !disconnected ? "enabled" : ""),
        type: "button",
        title: active ? "Pause polling" : "Resume polling",
        "aria-pressed": String(active),
        onclick: async () => {
          active = !active
          chrome()
          if (active) await refresh()
        },
      },
      span("dot"),
      active ? "Live" : "Paused"
    ),
    span("clock", time(cluster.observedAt) + " UTC"),
    tool("Refresh data", () => refresh(true), "undo", "bare")
  )
}
function currentRoute() {
  const id = address().page
  if (id === "redundancy" && !state.status.redundancy) return "overview"
  if (id === "replication" && !state.status.activeActive) return "overview"
  if (!Object.hasOwn(routes, id)) return "overview"
  return routes[id].permission && !can(routes[id].permission) ? "overview" : id
}
async function render() {
  if (!state.status) return
  state.hash = location.hash
  const id = currentRoute()
  const same = id === state.route
  if (!same) $("#toast").replaceChildren()
  state.route = id
  // A statement for the editor is given up when the user leaves before it has loaded.
  if (id !== "query") state.draft = null
  chrome()
  const generation = ++state.page
  const keep = same && open?.root.isConnected && !state.draft && !address().params.has("table")
  const root = keep ? open.root : div("page")
  if (!keep) {
    open = null
    content.replaceChildren(root)
  }
  try {
    if (routes[id].database) {
      await databases().catch((e) => {
        // An open page goes on with the databases it knows.
        if (!keep) throw e
      })
      if (generation !== state.page) return
      resolveDatabase()
      showDatabase()
    }
    if (keep) return await open.follow()
    const follow = await routes[id].render(root, render)
    if (follow && generation === state.page) open = { root, follow }
  } catch (e) {
    if (generation !== state.page) return
    // Never lose what was typed.
    if (keep) throw e
    root.replaceChildren(
      title(routes[state.route].name),
      section("Could not load this page", empty(e.message, button("Try again", render, "undo")))
    )
  } finally {
    // Only a graph has a button to leave full screen.
    if (generation === state.page && !$(".graph-columns", root)) setFull(false)
  }
}
async function refresh(manual = false) {
  if (!state.status || inFlight || (!manual && (!active || document.hidden))) return
  inFlight = true
  try {
    state.status = await api("Dashboard")
    disconnected = false
    chrome()
    if (state.route === "overview") await overview($(".page", content))
    else if (state.route === "replication") await delivery($(".page", content))
    else if (state.route === "redundancy") redundancy($(".page", content))
    else if (state.route === "statements") await refreshStatements()
    else if (manual) await render()
  } catch (e) {
    if (e.code === "AUTH") {
      location.reload()
      return
    }
    disconnected = true
    starting = null
    if (e.code === "STARTING") {
      const p = await startupProgress().catch(() => null)
      starting = p ? describe(p) : "Almost ready"
    }
    chrome()
    if (manual) showError(e)
  } finally {
    inFlight = false
  }
}
function delivery(root) {
  return activeActive(root, stat, activityPanel, () => refresh(true))
}
function redundancy(root) {
  const p = state.status.redundancy
  if (!p) return
  const other = p.localNodeId === "1" ? "2" : "1"
  const admin = state.status.viewer.permissions.includes("CONFIG_WRITE")
  const enabled = admin && p.writable && p.state === "IN_SYNC" && !disconnected
  const call = async (name, fields) => {
    const input = { requestId: requestId(), pairId: p.pairId, expectedEpoch: p.epoch, ...fields }
    const result = Object.values(await api(name, { input }))[0]
    toast("Operation " + words(result.phase).toLowerCase())
    await refresh(true)
  }
  const edit = () => {
    const value = input({
      type: "number",
      min: 100,
      max: 60000,
      required: true,
      value: p.settings.ackTimeoutMs,
    })
    dialog(
      "Replication settings",
      [
        field("Acknowledgment timeout (ms)", value),
        note("When this wait expires, writes can continue with one durable copy."),
      ],
      {
        submit: () =>
          call("PairSettings", { expectedRevision: p.settings.revision, ackTimeoutMs: Number(value.value) }),
      }
    )
  }
  const switchNode = () =>
    dialog(
      "Switch active node",
      [
        table(
          ["Current active", "New active", "Epoch"],
          [["Node " + p.activeNodeId, "Node " + other, p.epoch]]
        ),
        note(
          "Writes pause while the passive catches up. Uncommitted writes may abort. Connections stay here and become read-only. Connect writers to node " +
            other +
            " after the switch."
        ),
      ],
      {
        ok: "Switch active",
        submit: () => call("SwitchActive", { expectedActiveNodeId: p.activeNodeId, targetNodeId: other }),
      }
    )
  const interrupted = p.state === "SWITCHING" && p.peerAppliedIndex == null
  const recover = () => {
    const promote = p.role === "PASSIVE" || interrupted
    const confirm = input({ required: true, pattern: other, placeholder: other })
    dialog(
      promote ? "Emergency promotion" : "Confirm isolated active",
      [
        note(
          "Stop node " +
            other +
            " or fence it from every writer first. A disconnected peer may still be writing. Continuing can lose unreplicated data."
        ),
        p.requireTwoCopies &&
          note("This pair requires two copies. Writes stay paused until another node is in sync."),
        field("Enter the fenced node ID to accept this risk", confirm),
      ],
      {
        danger: true,
        ok: promote ? "Promote with possible data loss" : "Confirm active",
        submit: () =>
          call(promote ? "PromotePassive" : "ConfirmActive", {
            fencedNodeId: other,
            confirmFenced: true,
            ...(promote ? { acceptPossibleDataLoss: true } : {}),
          }),
      }
    )
  }
  const rows = [
    ["Node " + p.localNodeId + " · Local", words(p.role), p.localDurableIndex, p.localAppliedIndex],
    [
      "Node " + other,
      p.activeNodeId === other ? "Active" : "Passive",
      p.peerDurableIndex ?? "Unknown",
      p.peerAppliedIndex ?? "Unknown",
    ],
  ]
  root.replaceChildren(
    title(
      "Redundancy",
      p.pairId + " · Epoch " + p.epoch,
      admin && button("Switch active", switchNode, "network", "primary", { disabled: !enabled })
    ),
    div(
      "stats",
      stat(
        "Active node",
        p.activeNodeId ? "Node " + p.activeNodeId : "Unknown",
        p.writable ? "Writes accepted here" : p.role === "ACTIVE" ? "Writes paused" : "Local reads only",
        "server"
      ),
      stat(
        "Replication",
        words(p.state),
        p.lastContact ? "Contact " + time(p.lastContact) + " UTC" : "No peer contact",
        "network"
      ),
      stat("Log lag", p.lagEntries ?? "Unknown", "Entries between nodes", "db"),
      stat("Verified index", p.lastVerifiedIndex ?? "Pending", "Last matching snapshot", "check")
    ),
    activityPanel(state.status.cluster.nodes),
    section("Replication progress", table(["Member", "Role", "Durable index", "Applied index"], rows)),
    section(
      "Pair settings",
      table(
        ["Setting", "Value"],
        [
          ["Acknowledgment timeout", p.settings.ackTimeoutMs + " ms"],
          ["Copies required", p.requireTwoCopies ? "Two" : "One after the timeout"],
          ["Settings revision", p.settings.revision],
          ["Snapshot transfer", bytes(p.snapshotBytes) + " / " + bytes(p.snapshotTotal)],
          ["Preserved epochs", p.preservedEpochs.join(", ") || "None"],
          [
            "Last operation",
            p.currentOperation
              ? words(p.currentOperation.phase) + " · " + p.currentOperation.requestId
              : "None",
          ],
        ]
      ),
      admin && button("Edit timeout", edit, "settings", "", { disabled: !enabled })
    ),
    ...(admin &&
    !disconnected &&
    (interrupted || p.state === "WAITING_FOR_CONFIRMATION" || (p.state === "ALONE" && p.role === "PASSIVE"))
      ? [
          section(
            "Manual recovery",
            note("Use only after fencing the other node."),
            button(
              p.role === "PASSIVE" || interrupted ? "Emergency promotion" : "Confirm active",
              recover,
              "alert",
              "danger"
            )
          ),
        ]
      : [])
  )
}

function stat(label, value, info, symbol) {
  return div(
    "card stat",
    div("stat-title", span("", label), icon(symbol, 18)),
    el("strong", null, value),
    span("stat-info", info)
  )
}
const taskNames = {
  VERIFY_REPLICA: "Comparing replicas",
  CHECKPOINT: "Writing checkpoint",
  COMPACTION: "Compacting Parquet files",
  INSTALL_SNAPSHOT: "Installing snapshot",
  CHECK_FILE: "Verifying file integrity",
}
function cpuUsage(n) {
  const cores = n.latest?.cpuCores
  if (cores == null) return "CPU —"
  const share = n.logicalCpus ? " · " + number((100 * cores) / n.logicalCpus) + "%" : ""
  return "CPU " + number(cores) + (number(cores) === "1" ? " core" : " cores") + share
}
function nodeWork(n) {
  const local = n.id === state.status.localNode.id
  const pair = state.status.redundancy
  const role = state.status.activeActive
    ? writerRole(n.id)
    : pair
      ? n.id === pair.activeNodeId
        ? "Active"
        : "Passive"
      : words(n.role)
  const name = "Node " + n.id
  const heading = div(
    "work-line",
    div(
      "actions",
      el("strong", null, name),
      pill(role, role === "Active" || role === "Leader" ? "blue" : ""),
      local && span("muted", "Local")
    ),
    !["UNREACHABLE", "INCOMPATIBLE"].includes(n.health) &&
      el(
        "span",
        { class: "cpu", title: "Process CPU in busy cores and share of available logical CPUs" },
        cpuUsage(n)
      )
  )
  if (n.health === "INCOMPATIBLE")
    return div("node-work", heading, note("Refused · runs MonsterDB " + (n.version || "unknown")))
  if (n.health === "UNREACHABLE") return div("node-work", heading, note("Unreachable · activity unknown"))
  const tags = n.tagIndexes
  const job = tags?.current
  const labels = (n.backgroundTasks || []).map((k) => taskNames[k] || words(k))
  const pending = tags && tags.totalTables - tags.readyTables - tags.skippedTables
  if (job) labels.unshift("Building tag indexes")
  else if (pending > 0) labels.push("Tag indexes pending")
  if (n.snapshot && !n.backgroundTasks?.includes("INSTALL_SNAPSHOT")) labels.push("Receiving snapshot")
  if (n.latest?.activeQueries)
    labels.push(
      number(n.latest.activeQueries) + (n.latest.activeQueries === 1 ? " active query" : " active queries")
    )
  const source = job?.table ? job.database + "." + job.table : "Current table"
  return div(
    "node-work",
    heading,
    div(
      "work-status",
      labels.length
        ? labels.map((label) => pill(label, "green"))
        : span("muted", "No monitored work in progress")
    ),
    tags?.totalTables > 0 &&
      div(
        "work-line",
        span("", "Tag indexes"),
        span(
          "muted",
          number(tags.readyTables) + " / " + number(tags.totalTables) + " ready",
          tags.skippedTables > 0 && " · " + number(tags.skippedTables) + " skipped"
        )
      ),
    job &&
      div(
        "work-details",
        el("code", { title: source }, source),
        progress("Segments", job.completedSegments, job.totalSegments),
        note("Started " + time(job.startedAt) + " UTC · Reads remain available while indexing.")
      ),
    n.snapshot && progress("Snapshot", n.snapshot.transferredBytes, n.snapshot.totalBytes, bytes)
  )
}
function activityPanel(nodes) {
  return section("Node activity", div("work-grid", nodes.map(nodeWork)), null, "work-panel")
}
function nodeTable(cluster) {
  if (state.status.activeActive) {
    const d = state.status.activeActive
    return section(
      "Independent writers",
      table(
        ["Node", "Role", "Health", "Local WAL", "Applied", "Checkpoint", "Parquet", "Backlog"],
        cluster.nodes.map((n, i) => [
          button("Node " + n.id, () => nodeInfo(n), "server", "inline"),
          writerRole(n.id),
          words(n.health),
          number(n.durableIndex),
          number(n.appliedIndex),
          number(n.checkpointIndex),
          bytes(n.latest?.parquetBytes),
          n.id === d.nodeId
            ? bytes(d.queuedBytes)
            : d.connected && d.peerPositions
              ? bytes(Math.max(0, Number(d.peerPositions[i].bytes) - Number(d.positions[i].bytes)))
              : "Unknown",
        ])
      ),
      button(
        "View replication",
        () => {
          location.hash = "replication"
        },
        "network"
      )
    )
  }
  const majority = !state.status.redundancy && cluster.nodes.length > 1
  const movable =
    majority &&
    !disconnected &&
    cluster.quorum === "AVAILABLE" &&
    state.status.viewer.permissions.includes("CONFIG_WRITE")
  const handOver = () => {
    const targets = cluster.nodes.filter((n) => n.voter && n.ready && n.id !== cluster.leaderId)
    const target = select(targets.map((n) => [n.id, "Node " + n.id]))
    dialog(
      "Move leadership",
      [
        note(
          "Node " +
            cluster.leaderId +
            " leads now. Writes wait briefly and continue on the new leader. Open transactions may have to be retried."
        ),
        field("New leader", target),
      ],
      {
        ok: "Move leadership",
        submit: async () => {
          const input = {
            clusterId: cluster.id,
            expectedLeaderId: cluster.leaderId,
            targetNodeId: target.value,
          }
          const { transferLeadership: result } = await api("TransferLeadership", { input })
          toast("Node " + result.leaderId + " leads the cluster")
          await refresh(true)
        },
      }
    )
  }
  const latest = cluster.nodes.find((n) => n.id === cluster.leaderId)?.commitIndex
  const rows = cluster.nodes.map((n) => {
    const lag = latest != null && n.appliedIndex != null ? BigInt(latest) - BigInt(n.appliedIndex) : null
    return [
      button("Node " + n.id, () => nodeInfo(n), "server", "inline"),
      pill(
        state.status.redundancy
          ? n.id === state.status.redundancy.activeNodeId
            ? "Active"
            : "Passive"
          : words(n.role),
        n.role === "LEADER" ? "blue" : ""
      ),
      span("health " + (n.health === "HEALTHY" ? "good" : "warn"), span("dot"), words(n.health)),
      number(n.durableIndex),
      number(n.appliedIndex),
      lag == null ? "—" : number(lag < 0n ? 0n : lag),
      number(n.checkpointIndex),
      bytes(n.latest?.parquetBytes),
      bytes(n.latest?.logBytes),
      n.snapshot ? bytes(n.snapshot.transferredBytes) + " / " + bytes(n.snapshot.totalBytes) : "—",
    ]
  })
  return section(
    "Replication",
    table(
      [
        "Node",
        "Role",
        "Health",
        "Durable",
        "Applied",
        "Lag",
        "Checkpoint",
        "Parquet",
        "Log",
        "Snapshot transfer",
      ],
      rows
    ),
    movable &&
      cluster.nodes.some((n) => n.voter && n.ready && n.id !== cluster.leaderId) &&
      button("Move leadership", handOver, "network"),
    span(
      "muted",
      "Term " +
        number(cluster.term) +
        " · " +
        number(cluster.requiredDurableCopies) +
        " durable " +
        (cluster.requiredDurableCopies === 1 ? "copy" : "copies") +
        " required"
    )
  )
}
function nodeInfo(n) {
  const list = [
    ["Process usage", cpuUsage(n)],
    ["Member", state.status.activeActive ? writerRole(n.id) : n.voter ? "Voter" : "Learner"],
    ["Readiness", n.ready == null ? "Unknown" : n.ready ? "Ready" : "Not ready"],
    ["Last seen", n.lastSeenAt ?? "Unknown"],
    ["Durable index", number(n.durableIndex)],
    ["Commit index", number(n.commitIndex)],
    ["Applied index", number(n.appliedIndex)],
    ["Checkpoint index", number(n.checkpointIndex)],
    ["Disk space available", bytes(n.latest?.freeBytes)],
    ["Log sync p95", n.latest?.logFlushP95Ms == null ? "—" : number(n.latest.logFlushP95Ms) + " ms"],
    [
      "Snapshot",
      n.snapshot
        ? bytes(n.snapshot.transferredBytes) + " of " + bytes(n.snapshot.totalBytes)
        : "No active transfer reported",
    ],
  ]
  dialog("Node " + n.id + " · " + (state.status.activeActive ? writerRole(n.id) : words(n.role)), [
    table(["Property", "Observed value"], list),
  ])
}
let overviewRun = 0
async function overview(root) {
  const revision = ++overviewRun
  const { cluster: c, localNode } = state.status
  metric ??= state.status.redundancy ? "cpuCores" : "pointsPerSecond"
  if (!c.nodes.some((n) => n.id === selected)) selected = localNode.id
  const node = c.nodes.find((n) => n.id === selected)
  const info = node?.latest
  const rate = info?.pointsPerSecond,
    p95 = info?.queryP95Ms
  const choices = select(
    c.nodes.map((n) => [n.id, "Node " + n.id + (n.id === localNode.id ? " · Local" : "")]),
    selected,
    {
      "aria-label": "Monitored node",
      onchange: (e) => {
        selected = e.target.value
        return overview(root)
      },
    }
  )
  const period = select(
    [
      [5, "Last 5 minutes"],
      [15, "Last 15 minutes"],
      [60, "Last hour"],
    ],
    minutes,
    {
      "aria-label": "Metric interval",
      onchange: (e) => {
        minutes = Number(e.target.value)
        return overview(root)
      },
    }
  )
  const picker = select(
    Object.entries(metrics).map(([v, [s]]) => [v, s]),
    metric,
    {
      "aria-label": "Metric",
      onchange: (e) => {
        metric = e.target.value
        return overview(root)
      },
    }
  )
  const end = Date.parse(c.observedAt),
    start = end - minutes * 60000
  const history = await api("NodeHistory", {
    id: selected,
    from: new Date(start).toISOString(),
    to: new Date(end).toISOString(),
    step: minutes === 5 ? 1 : minutes === 15 ? 5 : 15,
  }).catch(() => null)
  if (overviewRun !== revision || !root.isConnected) return
  const [name, unit, format] = metrics[metric]
  const points = (history?.metrics || []).map((sample) => ({
    x: Date.parse(sample.time),
    y: sample[metric] == null ? null : Number(sample[metric]),
  }))
  const chart = history
    ? lineChart([{ name, points }], {
        unit,
        format,
        range: [start, end],
        zero: true,
        label: name + " on node " + selected,
        legend: false,
      })
    : empty("Metric history is unavailable for node " + selected + ".")
  const ready = c.nodes.filter((n) => n.ready).length
  const used =
    info?.parquetBytes != null && info.logBytes != null
      ? bytes(BigInt(info.parquetBytes) + BigInt(info.logBytes))
      : "—"
  const focus = root.contains(document.activeElement)
    ? document.activeElement.getAttribute("aria-label")
    : null
  const x = $(".scroll", root)?.scrollLeft || 0
  root.replaceChildren(
    title(
      state.status.activeActive
        ? "Active-active overview"
        : state.status.redundancy
          ? "Pair overview"
          : "Cluster overview",
      "Health and activity across " + c.nodes.length + (c.nodes.length === 1 ? " node" : " nodes"),
      choices,
      can("DATA_READ") &&
        button("Query editor", () => visit("query", { db: state.db?.name }), "console", "primary")
    ),
    div(
      "stats",
      stat(
        "Ready nodes",
        ready + " / " + c.nodes.length,
        state.status.activeActive
          ? "Catalog owner · Node " + state.status.activeActive.catalogOwnerId
          : c.leaderId
            ? (state.status.redundancy ? "Active · Node " : "Leader · Node ") + c.leaderId
            : "No confirmed leader",
        "network"
      ),
      stat(
        "Ingest rate",
        rate != null ? number(rate) + " pts/s" : "—",
        "Applied on node " + selected,
        "pulse"
      ),
      stat(
        "Query p95",
        p95 != null ? number(p95) + " ms" : "—",
        p95 != null ? "Recent latency on node " + selected : "Waiting for queries",
        "clock"
      ),
      stat(
        "Storage",
        used,
        info?.freeBytes != null ? bytes(info.freeBytes) + " available" : "Parquet and write log",
        "db"
      )
    ),
    activityPanel(state.status.redundancy || state.status.activeActive ? c.nodes : [node]),
    section("Node " + selected + " history", chart, div("actions", picker, period), "activity"),
    nodeTable(c)
  )
  $(".scroll", root).scrollLeft = x
  if (focus) root.querySelector('[aria-label="' + CSS.escape(focus) + '"]')?.focus({ preventScroll: true })
}

const descriptions = {
  QUERY_TIMEOUT_MS: ["Query timeout", "Maximum run time for a query in milliseconds."],
  MAX_QUERY_ROWS: ["Row limit", "Maximum number of rows returned by one query."],
  FLUSH_BATCH_BYTES: ["Flush threshold", "Buffered bytes that trigger a checkpoint."],
  COMPACTION_WORKERS: ["Compaction workers", "Maximum concurrent file merge workers on this node."],
}
async function settings(root, reload) {
  const selector = select(
    [["CLUSTER", "Entire cluster"], ...state.status.cluster.nodes.map((n) => [n.id, "Node " + n.id])],
    scope,
    {
      "aria-label": "Configuration scope",
      onchange: (e) => {
        scope = e.target.value
        return reload()
      },
    }
  )
  const target = scope === "CLUSTER" ? { scope } : { scope: "NODE", nodeId: scope }
  const cfg = (await api("Configuration", { target })).settings
  const pair = state.status.activeActive
  const owner = !pair || pair.nodeId === pair.catalogOwnerId
  const allowed = can("CONFIG_WRITE") && owner
  const controls = cfg.entries.map((e) =>
    input({
      type: "number",
      min: e.minimum,
      max: e.maximum,
      step: 1,
      value: e.configuredValue,
      disabled: !allowed,
      "aria-label": descriptions[e.key][0],
      oninput: () => {
        preview.replaceChildren()
        review.disabled = !changed().length
      },
    })
  )
  const changed = () =>
    cfg.entries.flatMap((e, i) =>
      controls[i].value === e.configuredValue ? [] : [{ key: e.key, value: controls[i].value }]
    )
  const rows = cfg.entries.map((e, i) => [
    div("setting", el("strong", null, descriptions[e.key][0]), note(descriptions[e.key][1]), mono(e.key)),
    number(e.configuredValue),
    number(e.effectiveValue),
    pill(words(e.activation), e.activation === "LIVE" ? "green" : ""),
    div("value-input", controls[i], el("small", null, number(e.minimum) + " – " + number(e.maximum))),
  ])
  const preview = div("preview")
  const review = button(
    "Review changes",
    async () =>
      wait(review, async () => {
        preview.replaceChildren()
        const draft = { target, expectedRevision: cfg.revision, changes: changed() }
        if (controls.some((c) => !c.value || !c.checkValidity())) {
          preview.replaceChildren(
            div("error-box", "Enter a whole number in the permitted range for every setting.")
          )
          return
        }
        const plan = (await api("PreviewConfiguration", { draft })).validateSettings
        if (!plan.valid) {
          preview.replaceChildren(div("error-box", issues(plan.issues)))
          if (plan.issues.some((e) => e.code === "REVISION_CONFLICT")) {
            toast("The settings changed on another node. Reloaded current values.", true)
            await reload()
          }
          return
        }
        const before = draft.changes.map((c) => [
          descriptions[c.key][0],
          number(cfg.entries.find((e) => e.key === c.key).configuredValue),
          number(c.value),
        ])
        dialog(
          "Apply configuration",
          [
            note((scope === "CLUSTER" ? "Entire cluster" : "Node " + scope) + " · Revision " + cfg.revision),
            table(["Setting", "Current", "New"], before),
            note(plan.restartRequired ? "A restart is required." : "These settings take effect immediately."),
          ],
          {
            ok: "Apply changes",
            submit: async () => {
              const outcome = await change("SaveConfiguration", { draft })
              toast("Settings applied at commit " + outcome.commitIndex)
              await reload()
              await refresh()
            },
          }
        )
      }),
    "check",
    "primary",
    { disabled: true }
  )
  const reset = button("Reset form", () => {
    cfg.entries.forEach((e, i) => {
      controls[i].value = e.configuredValue
    })
    review.disabled = true
    preview.replaceChildren()
  })
  root.replaceChildren(
    title(
      "Settings",
      owner
        ? "Review the effect of changes before applying them."
        : "Change settings on node " + pair.catalogOwnerId + ", the catalog owner.",
      selector
    ),
    section(
      scope === "CLUSTER" ? "Cluster limits" : "Node storage",
      [
        table(["Setting", "Configured", "Effective", "Activation", "New value"], rows, "config-table"),
        preview,
        allowed && div("modal-actions", reset, review),
      ],
      span("muted", "Revision " + cfg.revision)
    )
  )
}
window.addEventListener("hashchange", listen(render))
window.addEventListener("reload-page", listen(render))
window.addEventListener("address", () => {
  for (const a of document.querySelectorAll("#navigation a")) a.href = pageLink(a.dataset.page)
})
document.addEventListener(
  "visibilitychange",
  listen(() => (document.hidden ? null : refresh()))
)
window.addEventListener(
  "online",
  listen(() => refresh())
)
try {
  try {
    await connect()
  } catch (e) {
    if (e.code !== "STARTING") throw e
    await waitForStart(content)
    await connect()
  }
} catch (e) {
  if (e.code === "AUTH") login("")
  else
    content.replaceChildren(
      empty(
        e.message,
        button("Reconnect", () => location.reload(), "undo")
      )
    )
}
setInterval(() => refresh().catch(showError), 5000)
