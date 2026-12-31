// Independent files from PyArrow and, with --duckdb, the DuckDB CLI.
import assert from "node:assert/strict"
import { execFile } from "node:child_process"
import { randomUUID } from "node:crypto"
import { delimiter, join } from "node:path"
import { promisify } from "node:util"
import { root, testLab, until } from "./lab.mjs"
import { compare } from "./bench-lab.mjs"

async function cells(n, statement) {
  const input = { requestId: randomUUID(), statement, language: "SQL", databaseId: "db-lab" }
  const {
    startQuery: { id },
  } = await n.data("mutation($input:StartQuery!){startQuery(input:$input){id}}", { input })
  const job = await until(async () => {
    const { queryJob: j } = await n.data("query($id:ID!){queryJob(id:$id){state issue{message}}}", { id })
    return j.state !== "RUNNING" && j
  })
  assert.equal(job.state, "SUCCEEDED", JSON.stringify(job))
  return (await n.data("query($id:ID!){queryPage(id:$id){rows}}", { id })).queryPage.rows
}

await testLab(
  async (_, n) => {
    const pg = await n.pg()
    const dir = join(n.dir, "inputs")
    await promisify(execFile)(
      process.env.MDB_PYTHON || "python",
      [join(root, "tests/clients/external_parquet.py"), dir],
      {
        windowsHide: true,
        timeout: 60000,
        env: {
          ...process.env,
          PYTHONPATH: [join(root, ".local/clients/arrow"), process.env.PYTHONPATH]
            .filter(Boolean)
            .join(delimiter),
        },
      }
    )
    const expose = (name) =>
      pg.query(`CREATE EXTERNAL TABLE "${name}" STORED AS PARQUET LOCATION '${name}.parquet'`)
    await expose("types")
    const [values, nulls] = await cells(n, "SELECT * FROM types ORDER BY i NULLS LAST")
    assert.deepEqual(values, [
      true,
      -128,
      -32768,
      -2147483648,
      "-9223372036854775808",
      255,
      65535,
      "4294967295",
      "18446744073709551615",
      1.5,
      -0.5,
      3.125,
      "1234567890123456789012345678901234.1234",
      "München",
      "海",
      "2025-01-02T00:00:00Z",
      "2025-01-02T03:04:05.123456Z",
      "2025-01-02T00:00:00.123456789Z",
      "South",
    ])
    assert.deepEqual(
      nulls,
      values.map(() => null)
    )
    await expose("future")
    assert.deepEqual((await pg.query("SELECT id FROM future")).rows, [{ id: "1" }])
    await assert.rejects(pg.query("SELECT day FROM future"), { code: "22003", message: /range.*day/i })
    for (const [table, column] of [
      ["nested", "not_scalar"],
      ["binary", "raw"],
      ["clock", "clock_value"],
      ["large", "price"],
    ]) {
      await assert.rejects(expose(table), new RegExp("unsupported Parquet type .*column " + column))
    }
    await expose("floats")
    const floats = "SELECT v FROM floats ORDER BY id"
    assert.deepEqual(
      (await pg.query(floats)).rows.map((r) => r.v),
      [NaN, Infinity, -Infinity, null, 2]
    )
    assert.deepEqual(await cells(n, floats), [["NaN"], ["Infinity"], ["-Infinity"], [null], [2]])
    await pg.query(
      "CREATE INFLUX DATABASE special AS SELECT TIMESTAMPTZ '2025-01-01' AS time, 'raw' AS measurement, v FROM floats WHERE id=0"
    )
    const influx = await n.influx("SELECT v FROM raw", "ms", "special")
    assert.deepEqual(influx.results[0].series[0].values, [[1735689600000, "NaN"]])
    console.info("PASS PyArrow scalar types, NULL, non-finite floats, unsupported and out-of-range values")
    await expose("mixed")
    if (n.config.test_controls) {
      for (const predicate of ["v > 1.5", "v < 1.5", "v=2.0", "v IS NULL", "v IS NOT NULL"]) {
        await compare(
          n,
          async () => (await pg.query(`SELECT id FROM mixed WHERE ${predicate} ORDER BY id`)).rows,
          (v) => assert(v.length)
        )
      }
      console.info("PASS filtered scans match full scans for groups with NaN or only nulls")
    }
    for (const name of ["groups", "no_stats"]) await expose(name)
    for (const predicate of [
      "id = 10",
      "station='site-0010'",
      "ts = TIMESTAMPTZ '2025-01-01 00:00:10Z'",
      "10 = reading",
      "degrees = 10.0",
    ]) {
      const run = async (table) => (await pg.query(`SELECT reading FROM "${table}" WHERE ${predicate}`)).rows
      const rows = [{ reading: "10" }]
      assert.deepEqual(await run("no_stats"), rows)
      if (n.config.test_controls) {
        const { indexed, full } = await compare(
          n,
          () => run("groups"),
          (v) => assert.deepEqual(v, rows)
        )
        assert.equal(indexed.groups, 1, JSON.stringify({ predicate, indexed, full }))
        assert.equal(full.groups, 8)
        assert(!indexed.columns.includes("skip_me"))
        assert(indexed.parquetBytesRead < full.parquetBytesRead)
        console.info("PASS", predicate, indexed.parquetBytesRead, "vs", full.parquetBytesRead, "bytes")
      } else assert.deepEqual(await run("groups"), rows)
    }
    if (process.argv.includes("--duckdb")) {
      const sql =
        "COPY (SELECT 'north' AS station, 18::SMALLINT AS temperature, DATE '2025-02-01' AS day, TIMESTAMP '2025-02-01 01:02:03.123456' AS ts) TO 'duck.parquet' (FORMAT PARQUET)"
      await promisify(execFile)(process.env.MDB_DUCKDB || "duckdb", [":memory:", "-c", sql], {
        cwd: dir,
        windowsHide: true,
        timeout: 30000,
      })
      await expose("duck")
      assert.deepEqual(await cells(n, "SELECT * FROM duck"), [
        ["north", 18, "2025-02-01T00:00:00Z", "2025-02-01T01:02:03.123456Z"],
      ])
      console.info("PASS DuckDB SMALLINT, DATE and microsecond timestamps")
    }
  },
  { size: 1, settings: { external_dir: "inputs" } }
)
