// Compare computing the same path on demand and as a stored projection.
// Run each case on an independent 3-member cluster with the same documents.
import assert from "node:assert/strict"
import { testLab } from "./lab.mjs"
import {
  account,
  measure,
  quick,
  persist,
  publish,
  resources,
  summary,
  now,
  round,
  restart,
} from "./bench-lab.mjs"

const result = []
const extraction =
  "JSON_VALUE(payload, '$.data.temperature' RETURNING DOUBLE PRECISION NULL ON EMPTY NULL ON ERROR)"
function document(id, bytes) {
  let x = 42 + id
  const padding = Buffer.alloc(Math.ceil((bytes * 3) / 4))
  for (let i = 0; i < padding.length; i++) {
    x = (Math.imul(x, 1664525) + 1013904223) >>> 0
    padding[i] = x >>> 24
  }
  const value = id % 31 === 0 ? null : (80 + (id % 50)) / 4
  const data = id % 31 === 0 ? {} : { temperature: value }
  const text = JSON.stringify({ data, mode: id % 3 ? "running" : "waiting", v: padding.toString("base64") })
  return { id, text, value }
}
function select(expr) {
  return `SELECT count(t) AS n,min(t) AS lo,max(t) AS hi,sum(t) AS total FROM (SELECT ${expr} AS t FROM docs) AS samples`
}
for (const bytes of [128, 4096]) {
  const n = quick ? 500 : bytes > 1024 ? 3000 : 10000
  const records = Array.from({ length: n }, (_, i) => document(i, bytes))
  const numbers = records.map((r) => r.value).filter((x) => x != null)
  const expected = [
    {
      n: String(numbers.length),
      lo: Math.min(...numbers),
      hi: Math.max(...numbers),
      total: numbers.reduce((a, b) => a + b, 0),
    },
  ]
  const inputBytes = records.reduce((a, b) => a + Buffer.byteLength(b.text), 0)
  for (const stored of [false, true]) {
    await testLab(async (lab, leader) => {
      const pg = await leader.pg()
      const generated = stored
        ? ",temp_c DOUBLE PRECISION GENERATED ALWAYS AS (" + extraction + ") STORED"
        : ""
      await pg.query(`CREATE TABLE docs (id BIGINT PRIMARY KEY,payload JSONB NOT NULL${generated})`)
      const input = []
      for (let j = 0; j < n; j += 100) {
        input.push(
          "INSERT INTO docs (id,payload) VALUES " +
            records
              .slice(j, j + 100)
              .map(({ id, text }) => `(${id},'${text}')`)
              .join(",")
        )
      }
      const write = await resources(lab, async () => {
        const acks = []
        const t = now()
        for (const sql of input) {
          const start = now()
          await pg.query(sql)
          acks.push(now() - start)
        }
        const ms = now() - t
        return { ms: round(ms), ackMs: summary(acks), rowsPerSecond: round((1000 * n) / ms) }
      })
      const disk = await persist(lab, leader, "compact")
      const queries = []
      for (const field of stored ? [extraction, "temp_c"] : [extraction]) {
        const sql = select(field)
        const run = async () => (await pg.query(sql)).rows
        const { stats, value, ms } = await account(leader, run)
        assert.deepEqual(value, expected)
        assert.deepEqual(stats.columns, field === extraction ? ["payload"] : ["temp_c"])
        assert.equal(stats.rowsDecoded, n)
        const warm = await measure(run, expected)
        queries.push({ field, stats, firstMs: round(ms), warm })
        console.info(
          n,
          "JSONB docs,",
          bytes,
          "bytes padding, projection",
          stored,
          "read",
          stats.columns,
          "bytes",
          stats.parquetBytesRead,
          "p95",
          warm.p95
        )
      }
      if (stored) assert(queries[1].stats.parquetBytesRead < queries[0].stats.parquetBytesRead)
      const cold = await restart(lab)
      for (const node of lab.live()) {
        const c = await node.pg()
        for (const q of queries) assert.deepEqual((await c.query(select(q.field))).rows, expected)
      }
      result.push({
        stored,
        paddingBytes: bytes,
        rows: n,
        inputBytes,
        write,
        disk,
        queries,
        restartMs: cold.ms,
        expected,
      })
    })
  }
}
await publish("bench-json", { cases: result })
