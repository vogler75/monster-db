// An independent ledger records intended payloads and distinguishes an
// ambiguous timeout from a definitive rejection. Never promote a write that
// had no success response to the list of acknowledged requests.
import assert from "node:assert/strict"
import { appendFile, writeFile } from "node:fs/promises"
import { setTimeout as delay } from "node:timers/promises"
import { testLab } from "./lab.mjs"
import { now, round, summary, persist, align, quick, publish, pathFor, restart } from "./bench-lab.mjs"

const perRun = quick ? 5 : 50,
  base = Date.UTC(2025, 0, 1)
const ledgerFile = pathFor("bench-requests").replace(/\.json$/, ".jsonl")
const save = (entries) => appendFile(ledgerFile, entries.map((x) => JSON.stringify(x)).join("\n") + "\n")
let seq = 0
function request(size) {
  const first = seq
  seq += size
  return { id: "batch-" + first, first, size }
}
function payload({ first, size }) {
  return Array.from(
    { length: size },
    (_, i) => `ledger,machine=L n=${i + first}i,reading=${(i + first) / 4} ${base + i + first}`
  ).join("\n")
}
async function send(node, req, body = payload(req), timeout = 10000) {
  const start = now()
  let status, message
  try {
    const r = await fetch(node.http + "/write?db=lab&precision=ms", {
      method: "POST",
      body,
      signal: AbortSignal.timeout(timeout),
      headers: { "Idempotency-Key": req.id, "Content-Type": "text/plain" },
    })
    status = r.status
    message = (await r.text()).slice(0, 200) || undefined
  } catch (error) {
    status = 0
    message = error.message
  }
  const outcome =
    status === 204 ? "acknowledged" : [400, 409, 413, 422].includes(status) ? "rejected" : "unknown"
  return { ...req, node: node.id, outcome, status, message, ms: round(now() - start) }
}
async function verify(nodes, end) {
  for (const node of nodes) {
    const c = await node.pg()
    try {
      assert.equal(Number((await c.query("SELECT COUNT(*) AS n FROM ledger")).rows[0].n), end)
      // Read every timestamp, sequence number and measurement through PGWire.
      for (let begin = 0; begin < end; begin += 16000) {
        const stop = Math.min(end, begin + 16000)
        const rows = (
          await c.query({
            rowMode: "array",
            text: `SELECT "time",n,reading FROM ledger WHERE machine='L'
          AND "time" >= TIMESTAMPTZ '${new Date(base + begin).toISOString()}'
          AND "time" < TIMESTAMPTZ '${new Date(base + stop).toISOString()}' ORDER BY "time"`,
          })
        ).rows
        assert.equal(rows.length, stop - begin)
        for (let i = 0; i < rows.length; i++) {
          const [time, n, value] = rows[i]
          assert.equal(+time, base + begin + i)
          assert.equal(+n, begin + i)
          assert.equal(value, (begin + i) / 4)
        }
      }
    } finally {
      await c.end()
    }
  }
}
await testLab(
  async (lab, firstLeader) => {
    await writeFile(ledgerFile, "")
    let leader = firstLeader
    const requests = [],
      acks = [],
      input = [],
      report = { batches: [], failures: [] }
    for (let rep = 0; rep < 5; rep++) {
      for (let i = 0; i < 3; i++) {
        const size = [1, 100, 1000][(i + rep) % 3]
        const batch = Array.from({ length: perRun }, () => request(size))
        requests.push(...batch)
        await save(batch)
        const bodies = batch.map(payload)
        const t = now()
        const success = []
        for (let j = 0; j < batch.length; j++) {
          const ans = await send(leader, batch[j], bodies[j])
          success.push(ans)
          acks.push(ans)
          if (ans.status !== 204) {
            await save(success)
            assert.fail(JSON.stringify(ans))
          }
        }
        const elapsed = now() - t
        await save(success)
        input.push({
          size,
          rep: rep + 1,
          ms: elapsed,
          rate: (size * perRun * 1000) / elapsed,
          latencies: success.map((s) => s.ms),
        })
      }
      const before = await leader.status()
      const old = leader
      const inFlight = request(100)
      requests.push(inFlight)
      await save([inFlight])
      const answer = send(old, inFlight)
      await delay(rep % 3)
      const start = now()
      await old.kill()
      const attempts = [await answer]
      let ack
      // Reuse the key and exact bytes after a broken connection. The first
      // successful retry confirms the result, even if it had already committed.
      do {
        const survivors = lab.live()
        const node = survivors[attempts.length % survivors.length]
        const next = await send(node, inFlight, undefined, 2500)
        attempts.push(next)
        if (next.status === 204) {
          ack = now() - start
          break
        }
        assert.equal(next.outcome, "unknown", JSON.stringify(next))
        await delay(50)
      } while (now() - start < 20000)
      assert(ack !== undefined, "no successful retry after failover")
      acks.push(...attempts)
      await save(attempts)
      leader = await lab.ready(lab.live(), before.term + 1)
      // Also commit a definitely new request under the replacement leader.
      const next = request(1)
      requests.push(next)
      await save([next])
      const fresh = await send(leader, next)
      const newMs = now() - start
      assert.equal(fresh.status, 204)
      acks.push(fresh)
      await save([fresh])
      report.failures.push({
        round: rep + 1,
        from: old.id,
        to: leader.id,
        firstSuccessfulRetryMs: round(ack),
        newWriteMs: round(newMs),
        attempts: attempts.map((a) => a.status),
      })
      await old.start()
      leader = await lab.ready()
      await align(lab, leader)
      console.info("Failover", rep + 1, old.id, "->", leader.id, "first acknowledged retry", round(ack), "ms")
    }
    for (const size of [1, 100, 1000]) {
      const rows = input.filter((r) => r.size === size)
      report.batches.push({
        size,
        requests: rows.length * perRun,
        pointsPerSecond: summary(rows.map((r) => r.rate)),
        ackMs: summary(rows.flatMap((r) => r.latencies)),
      })
    }
    // An existing ID with a different body and a valid line followed by
    // a type error must both leave the ledger unchanged.
    const collision = await send(leader, requests[0], `ledger,machine=L n=77i ${base}`)
    assert.equal(collision.status, 409)
    const rejected = { id: "malformed", first: seq, size: 2 }
    const bad = await send(
      leader,
      rejected,
      `ledger,machine=L n=5i ${base + seq}\nledger,machine=L n="wrong" ${base + seq + 1}`
    )
    assert.equal(bad.outcome, "rejected")
    await save([collision, bad])
    acks.push(collision, bad)
    const accepted = new Set(acks.filter((a) => a.outcome === "acknowledged").map((a) => a.id))
    assert.deepEqual(accepted, new Set(requests.map((r) => r.id)))
    await persist(lab, leader, "compact")
    await verify(lab.live(), seq)
    const reboot = await restart(lab)
    const prior = (await reboot.node.status()).applied_index
    const retry = await send(reboot.node, requests[0])
    assert.equal(retry.status, 204)
    assert.equal(
      (await reboot.node.status()).applied_index,
      prior,
      "a retry must be recognized from the checkpoint"
    )
    await save([retry])
    await verify(lab.live(), seq)
    report.outcomes = Object.fromEntries(
      ["acknowledged", "rejected", "unknown"].map((k) => [k, acks.filter((a) => a.outcome === k).length])
    )
    report.distinctAcknowledged = accepted.size
    report.verifiedPointsPerNode = seq
    report.verifiedReplicas = lab.live().length
    report.lost = 0
    report.afterRestartRetryWithoutNewCommit = true
    report.firstAckMs = summary(report.failures.map((r) => r.firstSuccessfulRetryMs))
    report.restartMs = reboot.ms
    await publish("bench-ledger", report)
  },
  { settings: { checkpoint_interval: 128, retained_logs: 24 } }
)
