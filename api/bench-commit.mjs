// One PostgreSQL autocommit per row. Run once per optimized test-controls
// binary. No other workload or checkpoint should compete with the log.
import assert from "node:assert/strict"
import { testLab, until } from "./lab.mjs"
import { align, now, publish, quick, restart, round, summary } from "./bench-lab.mjs"

const warmup = quick ? 16 : 128
const commits = quick ? 80 : 2000
const pairOnly = process.argv.includes("--pair-concurrent")
const cases = []
const fields = ["logSyncs", "logSyncNs", "positionSyncs", "positionSyncNs", "logBytesAppended"]

async function counters(lab, leader) {
  const index = await align(lab, leader)
  const nodes = await Promise.all(lab.nodes.map((n) => n.control("usage")))
  const status = await leader.status()
  assert.equal(status.leader_id, leader.id)
  assert.equal(status.checkpoint_index, 0, "automatic checkpoint during measurement")
  return { index, nodes, term: status.term }
}

for (const size of pairOnly ? [2] : [1, 3, 2]) {
  const settings = { checkpoint_interval: 100000 }
  if (size === 2) {
    settings.profile = "local-pair"
    settings.pair = { ack_timeout_ms: 2000, require_two_copies: true }
  }
  await testLab(
    async (lab, leader) => {
      if (size === 2) {
        await until(async () => (await leader.data("{redundancy{writable}}")).redundancy.writable)
      }
      const clients = await Promise.all(Array.from({ length: 8 }, () => leader.pg()))
      await clients[0].query("CREATE TABLE writes (id INTEGER PRIMARY KEY)")
      let next = 0
      async function insert(count, writers) {
        const samples = []
        const start = now()
        await Promise.all(
          clients.slice(0, writers).map(async (client) => {
            for (let i = 0; i < count / writers; i++) {
              const sql = "INSERT INTO writes VALUES (" + ++next + ")"
              const t = now()
              const result = await client.query(sql)
              samples.push(now() - t)
              assert.equal(result.rowCount, 1)
            }
          })
        )
        return { ms: now() - start, samples }
      }
      for (const writers of pairOnly ? [8] : [1, 8]) {
        await insert(warmup, writers)
        const before = await counters(lab, leader)
        const { ms, samples } = await insert(commits, writers)
        const after = await counters(lab, leader)
        assert.equal(after.term, before.term)
        assert.equal(after.index - before.index, commits)
        const nodes = after.nodes.map((node, i) => {
          const delta = Object.fromEntries(fields.map((k) => [k, node[k] - before.nodes[i][k]]))
          assert(delta.logSyncs > 0 && delta.positionSyncs >= 0, "missing log instrumentation")
          return { id: lab.nodes[i].id, ...delta }
        })
        const row = {
          size,
          writers,
          leader: leader.id,
          ms: round(ms),
          commitsPerSecond: round((commits * 1000) / ms),
          latencyMs: { ...summary(samples), mean: round(samples.reduce((a, b) => a + b) / commits) },
          nodes,
        }
        cases.push(row)
        console.info(
          size,
          "nodes",
          writers,
          "clients",
          row.commitsPerSecond,
          "commits/s",
          row.latencyMs.p50,
          "ms p50"
        )
      }
      // Kill all nodes without a clean shutdown. Check every acknowledged key.
      await restart(lab)
      const expected = Array.from({ length: next }, (_, i) => i + 1)
      for (const node of lab.nodes) {
        const pg = await node.pg()
        const { rows } = await pg.query("SELECT id FROM writes ORDER BY id")
        assert.deepEqual(
          rows.map((r) => r.id),
          expected
        )
      }
    },
    { size, settings }
  )
}
await publish(pairOnly ? "bench-commit-pair" : "bench-commit", { runs: 1, warmup, commits, cases })
