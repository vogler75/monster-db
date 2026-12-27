import {
  api,
  button,
  bytes,
  can,
  dialog,
  div,
  field,
  input,
  mono,
  note,
  number,
  pill,
  section,
  state,
  table,
  time,
  title,
  toast,
  words,
} from "./core.js"

export function writerRole(id) {
  return id === state.status.activeActive.catalogOwnerId ? "Writer + catalog" : "Writer"
}

export function writerNotice(p) {
  if (p.peerLost)
    return (
      "Node " +
      p.peerId +
      " was declared lost. " +
      (p.acceptingWrites ? "New writes have only one copy. " : "Writes are stopped. ") +
      "Restore a backup of this node into two fresh writers."
    )
  if (p.state === "ENROLLING") return "Start both writers from the same baseline to enable ingestion."
  if (p.requireTwoCopies && (p.paused || !p.connected))
    return (
      (p.paused ? "Delivery paused. " : "Partner unavailable. ") +
      "New writes are rejected because two copies are required."
    )
  if (!p.acceptingWrites)
    return (
      p.clockWarning || p.lastError || "Writes paused. Check queue capacity, disk space and writer status."
    )
  if (p.paused || !p.connected)
    return (
      (p.paused ? "Delivery paused. " : "Partner unavailable. ") +
      "New writes may have only one durable copy. Local reads can be incomplete."
    )
  if (p.clockWarning) return p.clockWarning
  if (p.requestIncidents !== "0")
    return "A request ID was reused for different content. Review both producers before retrying."
  if (p.state === "CATCHING_UP") return "Reconciling both histories. Local reads may still differ."
  return null
}

function pause(p, refresh) {
  const action = p.paused ? "Resume delivery" : "Pause delivery"
  dialog(
    action,
    [
      note(
        p.paused
          ? "Both writers will send missing batches and compare their merged data."
          : "Both writers keep local data. Pending changes stay on disk until delivery resumes, including across restarts."
      ),
      !p.paused &&
        note(
          p.requireTwoCopies
            ? "New writes are rejected until delivery resumes."
            : "A disk failure can lose SQL changes and measurements that have only one copy."
        ),
    ],
    {
      ok: action,
      danger: !p.paused,
      submit: async () => {
        await api("SetActiveActivePaused", { paused: !p.paused })
        toast(p.paused ? "Delivery resumed" : "Delivery paused")
        await refresh()
      },
    }
  )
}

function declareLost(p, refresh) {
  const confirm = input({ required: true, pattern: p.peerId, placeholder: p.peerId })
  dialog(
    "Declare writer lost",
    [
      note(
        "Use this only if node " +
          p.peerId +
          " or its disk is destroyed. Stop it or isolate it from every client first. This cannot be undone."
      ),
      note(
        "This node has applied its batches up to " +
          seq(p.positions, Number(p.peerId) - 1) +
          ". Anything it accepted later will be missing. Afterwards, back up this node and restore the same backup into two fresh writers."
      ),
      field("Enter the lost node ID to accept this risk", confirm),
    ],
    {
      danger: true,
      ok: "Declare lost",
      submit: async () => {
        await api("DeclareWriterLost", {
          input: { lostNodeId: p.peerId, confirmFenced: true, acceptPossibleDataLoss: true },
        })
        toast("Writer declared lost")
        await refresh()
      },
    }
  )
}

const seq = (positions, i) => number(positions?.[i]?.sequence)

export async function activeActive(root, stat, activityPanel, refresh) {
  const p = state.status.activeActive
  if (!p) return
  const admin = can("CONFIG_WRITE")
  let incidents = []
  if (admin && p.requestIncidents !== "0")
    incidents = (await api("ActiveActiveIncidents", {})).activeActiveIncidents
  if (!root.isConnected || state.route !== "replication") return
  const positions = p.positions.map((_, i) => [
    "Node " + (i + 1),
    seq(p.positions, i),
    seq(p.peerPositions, i),
    seq(p.verifiedPositions, i),
  ])
  const estimates =
    Number(p.queuedBytes) > 0 && p.drainBytesPerSecond > 0
      ? "About " + number(Math.ceil(Number(p.queuedBytes) / p.drainBytesPerSecond)) + " s remaining"
      : "No estimate"
  const focus = root.contains(document.activeElement) ? document.activeElement.textContent : null
  const sections = [
    title(
      "Active-active",
      "Both nodes accept SQL rows and shared measurements. Node " +
        p.catalogOwnerId +
        " manages the catalog.",
      admin &&
        !p.peerLost &&
        button(
          p.paused ? "Resume delivery" : "Pause delivery",
          () => pause(p, refresh),
          "network",
          p.paused ? "primary" : ""
        )
    ),
    div(
      "stats",
      stat(
        "Replication",
        words(p.state),
        p.lastContact ? "Contact " + time(p.lastContact) + " UTC" : "No peer contact",
        "network"
      ),
      stat(
        "Local queue",
        bytes(p.queuedBytes),
        p.queuedBatches === "0"
          ? "All batches delivered"
          : number(p.queuedBatches) + (p.queuedBatches === "1" ? " batch · " : " batches · ") + estimates,
        "db"
      ),
      stat(
        "Last acknowledgment",
        p.lastWriteCopies ? p.lastWriteCopies + (p.lastWriteCopies === 1 ? " copy" : " copies") : "—",
        p.requireTwoCopies ? "Two copies required" : "Local commits allowed",
        "server"
      ),
      stat(
        "Request ID incidents",
        number(p.requestIncidents),
        p.requestIncidents === "0" ? "No ID was reused" : "Same ID, different content",
        "alert"
      )
    ),
    section(
      "Applied batches by origin",
      table(["Writer", "Here · node " + p.nodeId, "Peer · node " + p.peerId, "Last verified"], positions),
      pill(
        p.state === "VERIFIED" ? "Matching data" : "Verification pending",
        p.state === "VERIFIED" ? "green" : ""
      )
    ),
    section(
      "Delivery",
      table(
        ["Metric", "Observed value"],
        [
          ["Last acknowledged local batch", number(p.acknowledged)],
          ["Older SQL rows skipped on replay", number(p.olderSqlRowsSkipped)],
          ["Older measurement values skipped on replay", number(p.olderFieldsSkipped)],
          ["Oldest unsent batch", p.oldestQueuedAt || "None"],
          ["Sending · applying", bytes(p.sendBytesPerSecond) + "/s · " + bytes(p.applyBytesPerSecond) + "/s"],
          ["Queue drain", p.drainBytesPerSecond > 0 ? bytes(p.drainBytesPerSecond) + "/s" : "—"],
          ["Bytes sent · received since start", bytes(p.sentBytes) + " · " + bytes(p.receivedBytes)],
          ["Last matching digest", p.verifiedDigest ? mono(p.verifiedDigest) : "Pending"],
          [
            "Clock difference to peer",
            p.clockSkewMs == null
              ? "Unknown"
              : p.clockSkewMs === 0
                ? "None measured"
                : number(Math.abs(Math.round(p.clockSkewMs))) +
                  " ms " +
                  (p.clockSkewMs > 0 ? "ahead" : "behind"),
          ],
          ["Newest commit ahead of this clock", number(Math.round(p.clockAheadMs)) + " ms"],
          ["Commit timestamps kept", number(p.sqlHistoryEntries)],
          ["Last transport error", p.lastError || "None"],
        ]
      )
    ),
  ]
  if (incidents.length)
    sections.push(
      section(
        "Request ID incidents",
        note(
          "The same producer submitted different payloads under one ID. Compare the writer sequences and payload fingerprints before retrying."
        ),
        table(
          ["Producer", "Request ID", "Writer", "Sequence", "Payload fingerprint"],
          incidents.flatMap((item) =>
            item.versions.map((v) => [
              item.producer,
              item.requestId,
              "Node " + v.writer,
              v.sequence,
              mono(v.fingerprint.slice(0, 16)),
            ])
          )
        )
      )
    )
  sections.push(
    activityPanel(state.status.cluster.nodes),
    section(
      "Writer settings",
      table(
        ["Setting", "Value"],
        [
          [
            "Shared tables",
            p.databaseId
              ? number(p.sharedTables.length) +
                " eligible in " +
                p.databaseId.slice(3) +
                " · Automatic by schema"
              : "Automatic by schema",
          ],
          ["Ordinary SQL", "Newest row or delete wins per primary key"],
          ["Time series", "Newest value wins per field"],
          ["Catalog owner", "Node " + p.catalogOwnerId],
          ["Acknowledgment timeout", number(p.ackTimeoutMs) + " ms"],
          ["Clock drift limit", number(p.maxClockDriftMs) + " ms"],
          ["Queue limit", bytes(p.queueLimitBytes)],
          ["Free space · reserve", bytes(p.freeBytes) + " · " + bytes(p.reserveBytes)],
        ]
      )
    )
  )
  if (admin && p.enrolled && !p.connected && !p.paused && !p.peerLost)
    sections.push(
      section(
        "Permanent loss",
        note("If the other writer cannot return, end replication with it and recover from this node."),
        button("Declare writer lost", () => declareLost(p, refresh), "alert", "danger")
      )
    )
  root.replaceChildren(...sections)
  if (focus)
    Array.from(root.querySelectorAll("button"))
      .find((b) => b.textContent === focus)
      ?.focus({ preventScroll: true })
}
