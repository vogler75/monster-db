// Compare a deterministic sample of nested documents on disk and over the wire.
import { randomUUID } from "node:crypto"
import { temporary } from "./reference-lab.mjs"
import { testLab, until } from "./lab.mjs"
import pg from "pg"
import assert from "node:assert/strict"

let seed = 20261224
function random(max) {
  seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
  return seed % max
}
const pick = (xs) => xs[random(xs.length)]
const keys = [
  "site",
  "x",
  "y",
  "field",
  'quote"',
  "has.dot",
  "0",
  "",
  "2",
  "🙂",
  "n",
  "z",
  "nested",
  "a,b",
  " ",
]
function value(d = 0) {
  const k = random(d >= 4 ? 6 : 9)
  if (k === 0) return null
  if (k === 1) return random(2) === 1
  if (k === 2) return random(20000000) - 10000000
  if (k === 3) return (random(400) - 200) / 16
  if (k === 4) return pick(keys)
  if (k === 5) return "text\\quote'" + random(15)
  if (k === 6) return Array.from({ length: random(6) }, () => value(d + 1))
  const result = {}
  for (let i = 0, m = random(5); i < m; i++) result[pick(keys)] = value(d + 1)
  return result
}
function pair(i) {
  const a = value(),
    b = value()
  switch (i % 7) {
    case 0:
      return [a, b]
    case 1:
      return [{ x: a, n: i }, { x: a }]
    case 2:
      return [{ x: [a, [b], b], nested: { site: a } }, { x: [b] }]
    case 3:
      return [[a, "x", b], [a]]
    case 4:
      return [{ x: a, "has.dot": a, nested: { site: b }, "a,b": [a, b] }, { nested: {} }]
    case 5:
      return [[a, b], b]
    default:
      return [a, a]
  }
}

await testLab(
  async (lab, leader) => {
    const m = await leader.pg()
    const password = randomUUID()
    const ref = await temporary("postgres:17-alpine", 5432, [
      "-e",
      "POSTGRES_USER=lab",
      "-e",
      "POSTGRES_PASSWORD=" + password,
    ])
    let p
    try {
      p = await until(
        async () => {
          const c = new pg.Client({
            host: "127.0.0.1",
            port: ref.port,
            user: "lab",
            password,
            database: "lab",
            connectionTimeoutMillis: 1000,
          })
          c.on("error", () => {})
          try {
            await c.connect()
            return c
          } catch (e) {
            await c.end()
            throw e
          }
        },
        20000,
        "postgres"
      )
      const probes = ["null", "true", "42", '"x"', "[42]", '{"0":33}']
      const probeQuery =
        "SELECT ($1::jsonb -> 0)::text AS a, ($1::jsonb -> -1)::text AS b, ($1::jsonb)::json -> 0 AS c, ($1::jsonb)::json -> -1 AS d, $1::jsonb ? 'x' AS exists_key, ($1::jsonb #> '{0}')::text AS path"
      for (const v of probes)
        assert.deepEqual((await m.query(probeQuery, [v])).rows, (await p.query(probeQuery, [v])).rows, v)
      const sql = "CREATE TABLE fuzz(id INTEGER PRIMARY KEY, a JSONB, b JSONB)"
      await Promise.all([p.query(sql), m.query(sql)])
      const samples = []
      for (let i = 0; i < 2000; i += 40) {
        const params = []
        const places = Array.from({ length: 40 }, (_, k) => {
          const row = pair(i + k)
          params.push(...row.map((x) => JSON.stringify(x)))
          samples.push(row)
          return "(" + (i + k) + ",$" + (k * 2 + 1) + "::jsonb,$" + (k * 2 + 2) + "::jsonb)"
        })
        const insert = "INSERT INTO fuzz VALUES " + places.join(",")
        await p.query(insert, params)
        await m.query(insert, params)
      }
      const columns = [
        "id",
        "a",
        "b",
        "a @> b",
        "a ? 'x'",
        "a ? ''",
        "a -> 'x'",
        "a -> 'has.dot'",
        "a -> -1",
        "a -> 0",
        "a #> '{nested,site}'",
        "a #> '{x,1}'",
        "jsonb_typeof(a)",
        "jsonb_typeof(a->'x')",
        "(a->'x') IS NULL",
        "(a #> '{nested,site}') IS NULL",
        "a->'x'->1",
        "a->'0'",
        "(a ->> -1) IS NULL",
        "a -> 1",
        "a #> '{0}'",
        "a #> '{-1}'",
        "a::json -> 0",
        "a::json -> -1",
        "a::json #> '{0}'",
        "a::json -> 'x'",
        "a::json #> '{nested,site}'",
        "(a::json ->> 0) IS NULL",
        "(a -> 0) IS NULL",
        "(a -> -1) IS NULL",
        "a->'x'->0",
        "a->'x' -> -1",
        "(a->'x'->>'0') IS NULL",
        "a ? '0'",
        "a ? '🙂'",
      ]
      const query = "SELECT " + columns.map((x, i) => x + " AS c" + i).join(",") + " FROM fuzz ORDER BY id"
      const response = await p.query(query)
      const expected = response.rows
      const oids = response.fields.map((f) => f.dataTypeID)
      const compare = async (c, phase) => {
        const result = await c.query(query)
        const rows = result.rows
        assert.deepEqual(
          result.fields.map((f) => f.dataTypeID),
          oids,
          "result types " + phase
        )
        assert.equal(rows.length, expected.length)
        for (let i = 0; i < rows.length; i++) {
          try {
            assert.deepEqual(rows[i], expected[i])
          } catch (e) {
            console.error(
              "Mismatch in",
              phase,
              "row",
              i,
              JSON.stringify(samples[i]),
              JSON.stringify(rows[i]),
              JSON.stringify(expected[i])
            )
            throw e
          }
        }
        console.info(
          "PASS",
          phase,
          columns.length,
          "expressions x",
          rows.length,
          "rows including nested arrays, containment, quoted keys and nulls"
        )
      }
      await compare(m, "on leader")
      await leader.persist()
      const follower = lab.nodes.find((n) => n !== leader)
      await follower.persist()
      await compare(await follower.pg(), "after automatic checkpoint on follower")
      await lab.stop()
      await Promise.all(lab.nodes.map((n) => n.start()))
      await lab.ready()
      await compare(await follower.pg(), "after full restart")
    } finally {
      await p?.end()
      await ref.stop()
    }
  },
  { controls: false, settings: { checkpoint_seconds: 2, checkpoint_interval: 20 } }
)
