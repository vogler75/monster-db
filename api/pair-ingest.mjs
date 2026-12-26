// Sample both dashboards while a real pair applies Line Protocol batches.
import assert from "node:assert/strict"
import { setTimeout as delay } from "node:timers/promises"
import { Lab, until } from "./lab.mjs"

const lab = await Lab.create({ size: 2, controls: false, settings: { profile: "local-pair" } })
const [a, b] = lab.nodes
const query =
  "{redundancy{state writable} cluster{leaderId quorum nodes{id role ready commitIndex appliedIndex}}}"
let running = true
async function observe(n) {
  let samples = 0,
    applying = 0,
    warnings = 0
  while (running) {
    const { cluster, redundancy } = await n.data(query)
    samples++
    const leader = cluster.nodes[0]
    if (leader.role === "LEADER" && BigInt(leader.commitIndex) > BigInt(leader.appliedIndex)) applying++
    if (redundancy.state === "IN_SYNC" && (cluster.quorum !== "AVAILABLE" || cluster.leaderId !== "1")) {
      if (!warnings++) console.log("Unexpected warning", n.id, JSON.stringify({ cluster, redundancy }))
    }
    await delay(25)
  }
  console.log("Observer", n.id, { samples, applying, warnings })
  return { applying, warnings }
}
try {
  await lab.start()
  for (const n of lab.nodes) await until(async () => (await n.data(query)).redundancy.state === "IN_SYNC")
  const observers = Promise.all(lab.nodes.map(observe))
  const count = 10000
  const batches = 10
  try {
    for (let i = 0; i < batches; i++) {
      const body = Array.from(
        { length: count },
        (_, j) => "load,device=d" + (j % 100) + " watts=" + j + "i " + (1735689600 + i * count + j)
      ).join("\n")
      await a.lp(body, "s")
    }
  } finally {
    running = false
  }
  const results = await observers
  for (const n of [a, b]) {
    const db = await n.pg()
    assert.equal((await db.query("SELECT count(*) AS n FROM load")).rows[0].n, String(batches * count))
    await db.end()
  }
  assert(
    results.some((r) => r.applying > 0),
    "No commit/apply gap sampled. Increase batch size."
  )
  assert.deepEqual(
    results.map((r) => r.warnings),
    [0, 0]
  )
  console.log("PASS no spurious quorum warnings during", batches * count, "replicated points")
} finally {
  await lab.close()
}
