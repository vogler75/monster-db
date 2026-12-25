// Storage of one table: rows over time, its Parquet files and time-range export.
import {
  el,
  div,
  span,
  mono,
  tool,
  button,
  input,
  field,
  select,
  note,
  section,
  table,
  toast,
  dialog,
  empty,
  bytes,
  words,
  number,
  api,
  can,
  pause,
  download,
  requestId,
} from "./core.js"
import { barChart } from "./charts.js"

const MAX_BARS = 750
// The period selected in the chart, offered as the next export range.
let shown = null

const parts = (period) => period.split("-").map(Number)
const start = (period) => {
  const [y, m = 1, d = 1] = parts(period)
  return Date.UTC(y, m - 1, d)
}
function following(period) {
  const [y, m, d] = parts(period)
  const next = d
    ? new Date(Date.UTC(y, m - 1, d + 1))
    : m
      ? new Date(Date.UTC(y, m, 1))
      : new Date(Date.UTC(y + 1, 0, 1))
  return next.toISOString().slice(0, period.length)
}
// The server omits empty periods. Show them, so gaps in the data stay visible.
function timeline(buckets) {
  const counts = new Map(buckets.map((b) => [b.period, Number(b.rowCount)]))
  const bars = []
  const last = buckets.at(-1).period
  for (let period = buckets[0].period; period <= last; period = following(period)) {
    if (bars.length === MAX_BARS) return null
    bars.push({ name: period, value: counts.get(period) || 0 })
  }
  return bars
}

export function rowsOverTime(t, onPeriod) {
  const body = div("", note("Counting rows…"))
  const summary = span("muted")
  const back = button("Back", () => load(...history.pop()), "back", "small")
  const picker = select(
    [
      ["", "Automatic"],
      ["YEAR", "By year"],
      ["MONTH", "By month"],
      ["DAY", "By day"],
    ],
    "",
    {
      "aria-label": "Count rows",
      onchange: (e) => {
        history = []
        return load(e.target.value || null, null)
      },
    }
  )
  let history = [],
    run = 0
  shown = null
  async function load(interval, within) {
    const revision = ++run
    back.hidden = !history.length
    picker.value = within ? "" : interval || ""
    try {
      const { rowHistogram: result } = await api("RowsOverTime", { id: t.id, interval, within })
      if (revision !== run) return
      const { buckets, totalRows } = result
      shown = within
      onPeriod(within)
      summary.textContent = (within ? within + " · " : "") + number(totalRows) + " rows"
      if (!buckets.length) {
        body.replaceChildren(empty("No rows yet."))
        return
      }
      const bars = timeline(buckets)
      if (!bars) {
        body.replaceChildren(empty("Too many periods for one chart. Choose a longer interval."))
        return
      }
      const finer = { YEAR: "MONTH", MONTH: "DAY" }[result.interval]
      body.replaceChildren(
        barChart(bars, {
          label: "Rows in " + t.name + " by " + result.interval.toLowerCase(),
          open:
            finer &&
            ((i) => {
              history.push([interval, within])
              load(finer, bars[i].name)
            }),
        })
      )
    } catch (error) {
      if (revision !== run) return
      summary.textContent = ""
      body.replaceChildren(
        empty(
          error.message,
          button("Try again", () => load(interval, within), null, "small")
        )
      )
    }
  }
  load(null, null)
  return section("Rows over time", body, div("actions", summary, back, picker))
}

async function fileDetails(id, file) {
  const { segment } = await api("SegmentLayout", { id, file: file.fileName })
  const total = segment.columns.reduce((sum, c) => sum + Number(c.compressedBytes), 0)
  const raw = segment.columns.reduce((sum, c) => sum + Number(c.uncompressedBytes), 0)
  dialog(
    "Parquet file",
    [
      mono(segment.fileName),
      file.minTime && note(clock(file.minTime) + " to " + clock(file.maxTime) + " UTC"),
      note(
        [
          number(segment.rowCount) + " stored rows",
          segment.rowGroupCount + (segment.rowGroupCount === 1 ? " row group" : " row groups"),
          bytes(segment.sizeBytes),
          "compressed " + number(raw / Math.max(total, 1)) + "×",
        ].join(" · ")
      ),
      table(
        ["Column", "Compressed", "Share", "Uncompressed", "Nulls", "Codec"],
        segment.columns.map((c) => [
          mono(c.name),
          bytes(c.compressedBytes),
          number((100 * Number(c.compressedBytes)) / Math.max(total, 1)) + "%",
          bytes(c.uncompressedBytes),
          number(c.nullCount),
          c.compression,
        ])
      ),
      note("Columns starting with __mdb_ hold keys, versions and deletion markers."),
    ],
    { wide: true }
  )
}

// Up to this many files are listed at once. Larger sets open as periods first.
const LISTED = 100
// The table whose files are open, kept when the page reloads after a change.
let opened = null
const clock = (time) => (time ? time.slice(0, 19).replace("T", " ").replace("Z", "") : "—")
// Repeat the date only when a file ends on another day.
const until = ({ minTime, maxTime }) =>
  clock(maxTime).slice(minTime && minTime.slice(0, 10) === maxTime.slice(0, 10) ? 11 : 0)
const files = (count) => number(count) + (Number(count) === 1 ? " file" : " files")

export function parquetFiles(id) {
  const body = div("", note("Loading files…"))
  const summary = span("muted")
  const panel = el(
    "details",
    { class: "card files", open: opened === id },
    el("summary", { class: "section-head" }, el("h2", null, "Parquet files"), summary),
    body
  )
  let period = null,
    listed = false,
    pages = [null],
    run = 0,
    ready = false
  const segments = async (within, after) => (await api("TableSegments", { id, within, after })).segments
  // Years contain months, and months contain days.
  const go = (within, all = false) => {
    period = within
    listed = all
    pages = [null]
    return load()
  }
  function path() {
    const steps = [["All files", null]]
    if (period)
      for (const end of [4, 7, 10])
        if (period.length >= end) steps.push([period.slice(0, end), period.slice(0, end)])
    return el(
      "nav",
      { class: "file-path", "aria-label": "File period" },
      steps.flatMap(([name, within], i) => [
        i > 0 && span("muted", "/"),
        i === steps.length - 1
          ? el("strong", { "aria-current": "true" }, name)
          : button(name, () => go(within), null, "small period"),
      ])
    )
  }
  function periodTable(periods) {
    return table(
      ["Period (UTC)", "Files", "Stored rows", "Size", "Bytes per row"],
      periods
        .toReversed()
        .map((p) => [
          button(p.period, () => go(p.period), null, "small period"),
          number(p.fileCount),
          number(p.rowCount),
          bytes(p.sizeBytes),
          number(Number(p.sizeBytes) / Math.max(Number(p.rowCount), 1)),
        ]),
      "file-periods"
    )
  }
  function fileTable(items) {
    return table(
      ["From (UTC)", "To (UTC)", "Stored rows", "Size", "Source", ""],
      items.map((file) => [
        // Undated files have no better label than their name.
        el(
          "span",
          { class: "file", title: file.fileName },
          file.minTime ? clock(file.minTime) : mono(file.fileName.slice(0, 12) + "…")
        ),
        until(file),
        number(file.rowCount),
        el("span", { title: number(file.sizeBytes) + " bytes" }, bytes(file.sizeBytes)),
        words(file.source),
        span(
          "",
          tool("File details", () => fileDetails(id, file), "search", "bare"),
          can("DATA_EXPORT") &&
            tool(
              "Download file",
              () =>
                download(
                  "../tables/" + encodeURIComponent(id) + "/files/" + encodeURIComponent(file.fileName),
                  file.fileName
                ),
              "download",
              "bare"
            )
        ),
      ]),
      "parquet-files"
    )
  }
  function pager(pageInfo) {
    if (pages.length === 1 && !pageInfo.hasNextPage) return null
    const move = (name, change, disabled) =>
      button(
        name,
        () => {
          change()
          return load()
        },
        null,
        "small",
        { disabled }
      )
    return div(
      "segment-pages",
      move("Previous", () => pages.pop(), pages.length === 1),
      note("Page " + pages.length),
      move("Next", () => pages.push(pageInfo.endCursor), !pageInfo.hasNextPage)
    )
  }
  async function load() {
    const revision = ++run
    body.querySelectorAll("button").forEach((control) => (control.disabled = true))
    try {
      const page = await segments(period, pages.at(-1))
      const { items, totalCount, totalBytes, totalRows, minTime, maxTime } = page
      // Ordinary tables have no time bounds and stay a plain list.
      const grouped = !listed && Number(totalCount) > LISTED && minTime && (period || "").length < 10
      const groups = grouped && (await api("SegmentPeriods", { id, within: period })).segmentPeriods
      if (revision !== run) return
      if (!period) summary.textContent = files(totalCount) + " · " + bytes(totalBytes)
      const undated = groups && !period && Number(groups.undatedCount)
      const facts = [
        files(totalCount),
        number(totalRows) + " stored rows",
        bytes(totalBytes),
        minTime && clock(minTime) + " to " + clock(maxTime),
        undated && files(undated) + " without time bounds",
      ]
      const parts = [
        div(
          "file-facts",
          minTime || period ? path() : null,
          note(facts.filter(Boolean).join(" · ")),
          groups && button("List files", () => go(period, true), null, "small")
        ),
        !items.length
          ? empty(
              period
                ? "No Parquet files in this period."
                : "No Parquet files yet. Pending writes appear after checkpoint."
            )
          : groups
            ? periodTable(groups.periods)
            : fileTable(items),
        !groups && pager(page.pageInfo),
      ]
      body.replaceChildren(...parts.filter(Boolean))
    } catch (error) {
      if (revision !== run) return
      body.replaceChildren(
        empty(
          error.message,
          button("Reload files", () => go(period), null, "small")
        )
      )
    }
  }
  // Closed, only the totals are needed.
  async function total() {
    const page = await segments(null, null).catch(() => null)
    if (page && !ready) summary.textContent = files(page.totalCount) + " · " + bytes(page.totalBytes)
  }
  function open() {
    if (ready) return
    ready = true
    load()
  }
  panel.addEventListener("toggle", () => {
    if (panel.open) {
      opened = id
      open()
    } else if (opened === id) opened = null
  })
  if (!panel.open) total()
  return {
    panel,
    // Follow the period selected in the chart.
    show(within) {
      if (within === period) return
      if (ready) go(within)
      else period = within
    },
  }
}

export function exportRange(t) {
  const series = t.kind === "TIME_SERIES"
  const times = t.columns.filter((c) => c.dataType === "TIMESTAMP_NS")
  const column = select(
    times.map((c) => [c.id, c.name]),
    times[0].id
  )
  const local = (ms) => new Date(ms).toISOString().slice(0, 19)
  const now = new Date()
  const range =
    series && shown
      ? [start(shown), start(following(shown))]
      : [
          Date.UTC(now.getUTCFullYear(), now.getUTCMonth() - 1),
          Date.UTC(now.getUTCFullYear(), now.getUTCMonth()),
        ]
  const [from, to] = range.map((ms) =>
    input({ type: "datetime-local", step: 1, required: true, value: local(ms) })
  )
  const progress = div("export-state")
  progress.setAttribute("role", "status")
  let job = null,
    request = null
  const stop = button("Cancel export", () => api("CancelExport", { id: job.id }), "stop", "small")
  const instant = (control) => new Date(control.value + "Z").toISOString()
  const panel = dialog(
    "Export " + t.name,
    [
      note("Writes one Parquet file, sorted by time, to the export directory on the server."),
      !series && field("Time column", column),
      div("pair", field("From (UTC)", from, "Included"), field("To (UTC)", to, "Not included")),
      progress,
    ],
    {
      ok: "Export",
      submit: async () => {
        const body = { tableId: t.id, from: instant(from), to: instant(to) }
        if (!series) body.timeColumnId = column.value
        if (body.from >= body.to) throw Error("The end must be after the start.")
        // Keep the ID when a response is lost, so a retry joins the same export.
        const key = JSON.stringify(body)
        if (request?.key !== key) request = { key, id: requestId() }
        job = (await api("ExportRange", { input: { ...body, requestId: request.id } })).startExport
        for (let wait = 250; job.state === "RUNNING"; wait = Math.min(wait * 1.5, 2000)) {
          progress.replaceChildren(
            note(
              job.rowsWritten === "0" ? "Reading and sorting…" : number(job.rowsWritten) + " rows written"
            ),
            stop
          )
          await pause(wait)
          const latest = await api("ExportStatus", { id: job.id }).catch((e) => {
            if (e.code !== "OFFLINE") throw e
          })
          if (latest && !latest.exportJob) throw Error("The server restarted. Start the export again.")
          job = latest?.exportJob || job
        }
        request = null
        progress.replaceChildren()
        const open = panel.open && progress.isConnected
        if (job.state !== "SUCCEEDED") {
          const reason = job.state === "CANCELLED" ? "Export cancelled." : job.issue.message
          if (open) throw Error(reason)
          toast(reason, true)
          return false
        }
        const outcome = number(job.rowsWritten) + " rows · " + bytes(job.sizeBytes)
        if (open) progress.replaceChildren(note("Exported " + outcome), mono(job.path))
        else toast("Exported " + job.fileName + " · " + outcome)
        return false
      },
    }
  )
}
