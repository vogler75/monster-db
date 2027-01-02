// Fewer files for one table on this node: preview, start and observe the work.
import {
  div,
  span,
  button,
  select,
  note,
  pill,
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

const modes = {
  MERGE_CHECKPOINTS: "Merge checkpoint files",
  MERGE_BULK: "Merge bulk uploads",
}
const reasons = {
  SINGLE: "without another file to combine with",
  CURRENT_DAY: "of the current day, which still receives rows",
  TOO_LARGE: "too large for a single file",
  SHARED: "used more than once on this node",
  SLICE: "in time slices, which merge on their own",
  MERGED: "already combined",
  CROSSES_PERIOD: "only partly within this period",
}
const phases = {
  WRITING: "Writing new files",
  PUBLISHING: "Waiting for the checkpoint that uses the new files",
  STOPPING: "Stopping after the current step",
}
const results = { SUCCEEDED: "Finished", CANCELLED: "Cancelled", FAILED: "Failed" }

export function combineFiles(id, reload) {
  let period = null,
    series = false,
    request = null,
    run = 0
  const scope = span("muted")
  const choice = select(Object.entries(modes), "MERGE_CHECKPOINTS", {
    "aria-label": "Combine files",
    onchange: () => plan.replaceChildren(),
  })
  const plan = div("compaction-plan")
  const status = div("compaction-job")
  status.setAttribute("role", "status")
  const panel = div(
    "compaction",
    div("compaction-head", choice, scope, button("Preview", preview, "search", "small")),
    plan,
    status
  )
  async function preview() {
    const within = series ? period : null
    const found = (await api("CompactionPreview", { id, mode: choice.value, within })).previewCompaction
    // The period or the mode can have changed while this was on its way.
    if (found.within !== (series ? period : null) || found.mode !== choice.value) return
    const skipped = found.skipped.map((s) => note(files(s.files) + " " + (reasons[s.reason] || s.reason)))
    plan.replaceChildren(
      ...[
        found.groups
          ? note(
              files(found.filesBefore) + " become " + number(found.filesAfter),
              " on node " + found.nodeId + " · ",
              bytes(found.inputBytes) + " to read · ",
              bytes(found.temporaryBytes) + " of free space needed"
            )
          : note("No files to combine on node " + found.nodeId + "."),
        skipped.length > 0 && div("compaction-skips", note("Left as they are:"), skipped),
        Number(found.remainingFiles) > 0 &&
          note(files(found.remainingFiles) + " more remain for another run."),
        found.groups > 0 &&
          div(
            "actions",
            button("Combine files", () => begin(found), "start", "small primary"),
            note("Queries and writes continue.")
          ),
      ].filter(Boolean)
    )
  }
  async function begin(found) {
    // Keep the ID when a response is lost, so a retry joins the same job.
    if (request?.plan !== found.id) request = { plan: found.id, id: requestId() }
    const job = (await api("StartCompaction", { planId: found.id, requestId: request.id })).startCompaction
    plan.replaceChildren()
    follow(job)
  }
  function draw(job) {
    const running = job.state === "RUNNING"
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
        !running && !saved && job.state === "SUCCEEDED" && note("No files were combined."),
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
        status.replaceChildren(
          note("The node has restarted. Files that were already combined stay combined. Preview again.")
        )
        return reload()
      }
      const ended = job.state === "RUNNING" && latest.state !== "RUNNING"
      job = latest
      draw(job)
      if (ended || job.publishedGroups !== published) {
        published = job.publishedGroups
        reload()
      }
    }
  }
  return {
    panel,
    // The period of the file list limits the work too.
    show(within, dated) {
      if (within !== period) plan.replaceChildren()
      period = within
      series = dated
      scope.textContent = dated
        ? within
          ? "in " + within + " (UTC)"
          : "in all periods"
        : "in the whole table"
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
