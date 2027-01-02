// Merge the files of one table on this node: preview, start and observe the work.
import {
  el,
  div,
  span,
  button,
  select,
  note,
  pill,
  table,
  dialog,
  toast,
  bytes,
  files,
  words,
  number,
  progress,
  time,
  api,
  pause,
  requestId,
} from "./core.js"

const modes = { MERGE_LIVE: "Live data", MERGE_BULK: "Bulk uploads" }
const origins = {
  MERGE_BULK: "Uploaded history. Merged only when you start it here.",
  MERGE_LIVE:
    "Checkpoint files and slices. Each day becomes one slice, also without you once it is finished.",
}
const mib = 1024 * 1024
const sizes = [64, 128, 256, 512].map((n) => [String(n * mib), "up to " + n + " MiB"])
const periods = { DAY: "one per day", MONTH: "one per month", YEAR: "one per year", "": "any period" }
const reasons = {
  SINGLE: "with no other file to merge with",
  TOO_LARGE: "whose rows do not fit in one file (at most 1,048,576 rows or 64 MiB)",
  SHARED: "used more than once on this node",
  MERGED: "already merged as far as possible",
  CROSSES_PERIOD: "also with rows outside this period, open a longer period to include them",
}
const phases = {
  WRITING: "Writing new files",
  PUBLISHING: "Waiting for the checkpoint that uses the new files",
  STOPPING: "Stopping after the current step",
}
const results = { SUCCEEDED: "Finished", CANCELLED: "Cancelled", FAILED: "Failed" }

// An automatic merge that runs, or the last and the next one.
function automatic(found) {
  const { running, last } = found
  const day = (n) => number(n) + (n === 1 ? " finished day" : " finished days")
  const moment = (at) => at.slice(0, 16).replace("T", " ") + " UTC"
  const due = found.dueDays > 0 && day(found.dueDays) + (running ? " still to merge." : " to merge.")
  const waiting =
    found.waitingForCheckpoint > 0 &&
    note(
      "The next checkpoint takes " + files(found.waitingForCheckpoint).replace(" ", " new ") + " into use."
    )
  if (running)
    return [
      div(
        "actions",
        pill("Merging " + running.period, "blue"),
        note(files(running.filesBefore) + " · started " + time(running.startedAt) + " UTC")
      ),
      progress("Rows", running.processedRows, running.totalRows),
      due && note(due),
      waiting,
    ]
  return [
    waiting,
    due && note(due),
    last &&
      note(
        "Last merged: " + last.period + ", ",
        files(last.filesBefore) + " became " + number(last.filesAfter) + ", " + moment(last.finishedAt) + "."
      ),
    found.nextAt &&
      note("Next: " + found.nextPeriod + ", from " + moment(found.nextAt) + " if nothing changes it."),
    !due && !found.nextAt && !found.waitingForCheckpoint && note("Nothing to merge."),
  ]
}

/** What this node merges on its own in a time series, as long as it is shown. */
export function automaticMerges(id, merged) {
  const body = div("auto-merge")
  async function follow() {
    let before = null,
      changed = false
    while (true) {
      let wait = 10000
      try {
        const found = (await api("AutomaticMerge", { id })).automaticMerge
        if (!body.isConnected && before) return
        body.replaceChildren(...automatic(found).filter(Boolean))
        changed ||= before && found.last?.finishedAt !== before.last?.finishedAt
        before = found
        if (found.running || found.waitingForCheckpoint || found.dueDays) wait = 1000
        else if (changed) {
          // Once, after the last of many days. The list may be in use.
          changed = false
          merged()
        }
      } catch {
        // The node can be busy or restart. Keep what is shown.
      }
      do {
        await pause(wait)
        if (!body.isConnected) return
      } while (document.hidden)
    }
  }
  follow()
  return body
}

/** The files of the open period that can be merged, and the progress of a merge. */
export function combineFiles(id, reload) {
  let period = null,
    series = null,
    request = null,
    running = false,
    run = 0,
    previews = 0
  const scope = span("muted")
  const each = select(Object.entries(periods), "MONTH", {
    "aria-label": "Files per period",
    onchange: refresh,
  })
  const size = select(sizes, String(128 * mib), { "aria-label": "Largest file", onchange: refresh })
  const plan = div("compaction-plan")
  const status = div("compaction-job")
  status.setAttribute("role", "status")
  const panel = div("compaction", div("compaction-head", el("h3", null, "Merge now"), scope), plan, status)
  panel.hidden = true
  async function preview(mode) {
    const options = { id, mode, within: series ? period : null }
    if (mode === "MERGE_BULK") {
      options.maxFileBytes = size.value
      options.filePeriod = each.value || null
    }
    return (await api("CompactionPreview", options)).previewCompaction
  }
  // Previews read only metadata, so every kind of file is checked at once.
  async function refresh() {
    const asked = ++previews
    let found
    try {
      found = await Promise.all((series ? Object.keys(modes) : ["MERGE_LIVE"]).map(preview))
    } catch (error) {
      if (asked === previews) {
        plan.replaceChildren(note(error.message), button("Try again", refresh, null, "small"))
        panel.hidden = false
      }
      return
    }
    // An answer for an earlier choice can still be on its way.
    if (asked !== previews) return
    const rows = found.map(row).filter(Boolean)
    plan.replaceChildren(
      rows.length
        ? table(["Files", "Now", "After merging", "New files", ""], rows, "merge-plan")
        : note("No files to merge.")
    )
    panel.hidden = false
  }
  function row(found) {
    const { mode, skipped } = found
    const kept = skipped.reduce((sum, s) => sum + Number(s.files), 0)
    const waiting = Number(found.remainingFiles)
    const before = Number(found.filesBefore)
    if (!before && !kept) return null
    const mergeable = found.groups > 0
    return [
      div(
        "merge-kind",
        el("strong", null, modes[mode]),
        note(series ? origins[mode] : "All rows of this table."),
        skipped.map((s) => note("Stays: " + files(s.files) + " " + (reasons[s.reason] || s.reason) + ".")),
        waiting > 0 && note("Later: " + files(waiting) + " for another run.")
      ),
      files(before + kept + waiting),
      mergeable ? files(Number(found.filesAfter) + kept + waiting) : "No change",
      mode === "MERGE_BULK" ? div("merge-target", each, size) : "",
      mergeable
        ? button("Merge…", () => confirm(mode), null, "small primary", {
            "aria-label": "Merge " + modes[mode].toLowerCase(),
            disabled: running,
          })
        : "",
    ]
  }
  // The files can have changed since the list was loaded.
  async function confirm(mode) {
    const found = await preview(mode)
    if (!found.groups) {
      toast("These files have changed. There is nothing left to merge.")
      return refresh()
    }
    dialog(
      "Merge " + files(found.filesBefore) + " into " + number(found.filesAfter) + "?",
      [
        note(modes[mode] + " " + scope.textContent + ", on node " + found.nodeId + "."),
        note(bytes(found.inputBytes) + " to read, " + bytes(found.temporaryBytes) + " of free space needed."),
        note("Queries and writes continue. The new files are ordinary Parquet files with the same rows."),
        mode === "MERGE_BULK" &&
          note("Version 0.7.0 and older cannot open the database afterwards. Make a backup first."),
      ].filter(Boolean),
      { ok: "Merge files", submit: () => begin(found) }
    )
  }
  async function begin(found) {
    // Keep the ID when a response is lost, so a retry joins the same job.
    if (request?.plan !== found.id) request = { plan: found.id, id: requestId() }
    const job = (await api("StartCompaction", { planId: found.id, requestId: request.id })).startCompaction
    follow(job)
    refresh()
  }
  function draw(job) {
    running = job.state === "RUNNING"
    for (const start of plan.querySelectorAll(".primary")) start.disabled = running
    const saved = Number(job.publishedGroups)
    const left = Number(job.changedGroups) + Number(job.oversizedGroups)
    const waiting = Number(job.filesAwaitingRemoval)
    const facts = [
      modes[job.mode],
      job.within,
      "node " + job.ownerNodeId,
      "started " + time(job.startedAt) + " UTC",
    ]
    status.replaceChildren(
      ...[
        div(
          "work-line",
          div(
            "actions",
            pill(
              running ? "Running" : results[job.state] || words(job.state),
              running ? "blue" : job.state === "SUCCEEDED" ? "green" : ""
            ),
            note(facts.filter(Boolean).join(" · "))
          ),
          running &&
            job.phase !== "STOPPING" &&
            button("Cancel", () => api("CancelCompaction", { id: job.id }), "stop", "small")
        ),
        running && progress("Data", job.processedBytes, job.totalBytes, bytes),
        running && progress("New files", job.processedGroups, job.totalGroups),
        running && note(phases[job.phase] || ""),
        saved > 0 &&
          note(
            files(job.filesBefore) + " became " + number(job.filesAfter) + " · ",
            bytes(job.bytesBefore) + " before, " + bytes(job.bytesAfter) + " now"
          ),
        !running && !saved && job.state === "SUCCEEDED" && note("No files were merged."),
        left > 0 &&
          note(
            number(left) + (left === 1 ? " group" : " groups") + " kept because of other changes or size."
          ),
        waiting > 0 && note(files(waiting) + " replaced, removed after the last reader has finished."),
        job.issue && job.state === "FAILED" && note(job.issue.message),
      ].filter(Boolean)
    )
  }
  async function follow(job) {
    const revision = ++run
    let published = job.publishedGroups
    draw(job)
    while (job.state === "RUNNING" || Number(job.filesAwaitingRemoval) > 0) {
      await pause(job.state === "RUNNING" ? 500 : 2000)
      if (revision !== run || !panel.isConnected) return
      let latest
      try {
        latest = (await api("CompactionStatus", { id: job.id })).compactionJob
      } catch (error) {
        // The node can be busy or restart. Keep the last known progress.
        if (["OFFLINE", "STARTING", "HTTP", "UNAVAILABLE"].includes(error.code)) continue
        status.replaceChildren(note(error.message))
        return
      }
      if (revision !== run) return
      if (!latest) {
        status.replaceChildren(note("The node has restarted. Files that were already merged stay merged."))
        running = false
        refresh()
        return reload()
      }
      const ended = job.state === "RUNNING" && latest.state !== "RUNNING"
      job = latest
      draw(job)
      if (ended || job.publishedGroups !== published) {
        published = job.publishedGroups
        reload()
        if (ended) refresh()
        // Another tab of the table can be open.
        if (ended && !status.getClientRects().length) {
          const failed = job.state === "FAILED"
          const merged =
            Number(job.publishedGroups) > 0 &&
            ": " + files(job.filesBefore) + " became " + number(job.filesAfter)
          toast(
            failed
              ? "Merge failed: " + (job.issue?.message ?? "unknown reason")
              : "Merge " + (results[job.state] || words(job.state)).toLowerCase() + (merged || "") + ".",
            failed
          )
        }
      }
    }
  }
  return {
    panel,
    // The server has merged files on its own.
    refresh: () => series !== null && refresh(),
    // The period of the file list limits the work too.
    show(within, dated) {
      if (within === period && dated === series) return
      period = within
      series = dated
      scope.textContent = dated
        ? within
          ? "in " + within + " (UTC)"
          : "in all periods"
        : "in the whole table"
      refresh()
    },
    // Continue to show a job after a reload of the page.
    async resume() {
      const revision = run
      const found = await api("CompactionJobs", { id }).catch(() => null)
      const job = found?.compactionJobs[0]
      if (job && revision === run) follow(job)
    },
  }
}
