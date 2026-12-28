// Shown while the server loads its data. Only the console is reachable then.
import { $, el, div, span, note, number, bytes, pause, api } from "./core.js"

const phases = {
  OPENING: "Opening the data directory",
  LOADING_FILES: "Loading data files",
  CHECKING_LEFTOVERS: "Checking for leftover files",
  APPLYING_LOG: "Applying the latest changes",
}
// Resolves to null once the server is open.
export async function startupProgress() {
  const r = await fetch("./startup.json", { cache: "no-store", signal: AbortSignal.timeout(5000) })
  if (r.status === 404) return null
  if (!r.ok) throw Error("Startup progress returned HTTP " + r.status)
  return r.json()
}
export function describe(p) {
  const name =
    p.phase === "LOADING_FILES" && p.verification === "full"
      ? "Verifying and loading data files"
      : phases[p.phase] || "Starting"
  return p.percent == null ? name : name + ", " + p.percent + "%"
}
// Without access the server leaves out the number and size of files.
function detail(p) {
  if (p.phase !== "LOADING_FILES" || p.totalFiles == null) return ""
  return (
    number(p.files) +
    " of " +
    number(p.totalFiles) +
    " files · " +
    bytes(p.bytes) +
    " of " +
    bytes(p.totalBytes)
  )
}
function elapsed(seconds) {
  return seconds < 60 ? seconds + " s" : Math.floor(seconds / 60) + " min " + (seconds % 60) + " s"
}
// Returns as soon as the management API answers, also with a sign-in request.
export async function waitForStart(content) {
  $("body").classList.add("signed-out")
  document.title = "Starting · MonsterDB"
  const step = el("strong", { role: "status" }, "Starting")
  const share = span("muted")
  const bar = el("progress", { "aria-label": "Startup progress", max: 100 })
  const files = div("muted")
  const time = div("muted")
  content.replaceChildren(
    div(
      "login card startup",
      div("login-brand", el("img", { src: "brand.svg", width: 44, height: 44, alt: "" }), "MonsterDB"),
      el("h1", null, "The database is starting"),
      note(location.host),
      div("work-progress", div("work-line", step, share), bar),
      files,
      time,
      note("This page continues automatically when the database is ready.")
    )
  )
  // Replacing equal text would make screen readers repeat it.
  const put = (node, text) => node.textContent !== text && (node.textContent = text)
  for (;;) {
    try {
      const p = await startupProgress()
      if (!p) {
        await api("Dashboard")
        return
      }
      put(step, describe({ ...p, percent: null }))
      put(share, p.percent == null ? "" : p.percent + "%")
      if (p.percent == null) bar.removeAttribute("value")
      else bar.value = p.percent
      put(files, detail(p))
      put(time, "Running for " + elapsed(p.elapsedSeconds))
    } catch (e) {
      // connect() reports any answer other than a server that is still starting.
      if (typeof e.code === "string" && !["OFFLINE", "STARTING"].includes(e.code)) return
      put(step, "The server does not answer")
      put(share, "")
      put(files, "If it stopped, its log shows the reason.")
      put(time, "")
      bar.removeAttribute("value")
    }
    await pause(1000)
  }
}
