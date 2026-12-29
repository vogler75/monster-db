// Run with a DuckDB CLI that has the official postgres extension installed.
import assert from "node:assert/strict"
import { spawn } from "node:child_process"
import { createHash, randomBytes } from "node:crypto"
import { createInterface } from "node:readline"
import pg from "pg"
import { fixture, Lab } from "./lab.mjs"

const password = randomBytes(24).toString("hex")
const lab = await Lab.create({
  size: 1,
  controls: false,
  settings: {
    password_access: { allowed_cidrs: ["192.168.1.1/32"] },
    accounts: [
      {
        id: "reader",
        role: "reader",
        databases: ["lab"],
        token_hash: createHash("sha256").update(password).digest("hex"),
      },
    ],
  },
})
let duck
let reader
try {
  const node = await lab.start()
  const port = Number(node.config.postgres.split(":").at(-1))
  const admin = await node.pg()
  await node.lp(await fixture("readings.lp"))
  await node.lp(
    "nanos,tag=X temperature=8.0 1735689600000000001\nnanos,tag=X temperature=9.0 1735689600000000002\n",
    "ns"
  )
  await admin.query(
    `CREATE TABLE "Mixed" ("Key" INT PRIMARY KEY, label TEXT, active BOOLEAN, amount DECIMAL(9,2))`
  )
  await admin.query(`INSERT INTO "Mixed" VALUES (1, 'ü', true, -12.50), (2, NULL, false, NULL)`)

  // Verify the server grant independently of DuckDB's READ_ONLY attachment.
  reader = new pg.Client({ host: "127.0.0.1", port, database: "lab", user: "reader", password })
  await reader.connect()
  await assert.rejects(reader.query('DELETE FROM "Mixed"'), { code: "42501" })
  await assert.rejects(reader.query("SELECT * FROM generate_series(1,100001)"), { code: "54000" })

  const args = [
    "-init",
    process.platform === "win32" ? "NUL" : "/dev/null",
    ":memory:",
    "-batch",
    "-bail",
    "-list",
    "-noheader",
  ]
  duck = spawn(process.env.DUCKDB_BIN || "duckdb", args, { windowsHide: true, timeout: 90000 })
  const output = createInterface({ input: duck.stdout, crlfDelay: Infinity })[Symbol.asyncIterator]()
  let errors = ""
  duck.stderr.on("data", (bytes) => (errors += bytes))
  duck.on("error", (e) => (errors += e.message))
  const done = new Promise((resolve) => duck.once("close", resolve))
  async function check(sql, expected) {
    duck.stdin.write(sql + ";\n")
    for (const value of expected) {
      const row = await output.next()
      assert.equal(row.value, value, errors.replaceAll(password, "***") || sql)
    }
  }
  const extensions = process.env.DUCKDB_EXTENSION_DIRECTORY
  if (extensions) await check("SET extension_directories = ['" + extensions.replaceAll("'", "''") + "']", [])
  await check("LOAD postgres", [])
  await check(
    `ATTACH 'host=127.0.0.1 port=${port} dbname=lab user=reader password=${password} sslmode=disable' AS mdb (TYPE postgres, READ_ONLY, SCHEMA 'public')`,
    []
  )
  const summary =
    "SELECT machine, count(*) AS points, avg(temperature) AS mean_c FROM mdb.public.readings GROUP BY machine ORDER BY machine"
  await check(summary, ["M7|3|22.0", "M8|1|30.0"])
  await check(
    `SELECT "Key", coalesce(label, 'empty'), active, coalesce(amount, 0) FROM mdb.public."Mixed" ORDER BY 1`,
    ["1|ü|true|-12.50", "2|empty|false|0.00"]
  )
  await check(`SELECT count(*) FROM mdb.public.readings WHERE machine = 'absent'`, ["0"])
  await check(
    `SELECT time_ns FROM postgres_query('mdb', 'SELECT CAST("time" AS BIGINT) AS time_ns FROM nanos') ORDER BY 1`,
    ["1735689600000000001", "1735689600000000002"]
  )
  await check("SELECT count(*) FROM postgres_query('mdb','SELECT * FROM generate_series(1,100001)')", [
    "100001",
  ])

  await node.lp(
    "readings,machine=M7 temperature=25.0 1735689630\nreadings,machine=M8 temperature=32.0 1735689660\n"
  )
  await check("CREATE TEMP TABLE labels AS SELECT 'M7' AS machine, 'West' AS site", [])
  async function verify() {
    const native = await admin.query(summary.replace("mdb.public.", ""))
    assert.deepEqual(
      native.rows.map((r) => [r.machine, Number(r.points), Number(r.mean_c)]),
      [
        ["M7", 3, 23],
        ["M8", 2, 31],
      ]
    )
    await check(summary, ["M7|3|23.0", "M8|2|31.0"])
    await check(
      `SELECT site, temperature, pressure FROM mdb.public.readings JOIN labels USING(machine)
      WHERE "time" >= TIMESTAMPTZ '2025-01-01 00:00:30+00' AND "time" < TIMESTAMPTZ '2025-01-01 00:01:00+00'`,
      ["West|25.0|4.1"]
    )
  }
  await verify()
  await node.persist()
  await verify()
  duck.stdin.end("DETACH mdb;\n")
  assert.equal(await done, 0, errors.replaceAll(password, "***"))
  console.info(
    "PASS DuckDB binary COPY, reader grants, large scans, types, joins and live corrections across checkpoint"
  )
} finally {
  duck?.kill()
  await reader?.end()
  await lab.close()
}
