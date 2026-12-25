// Driver acceptance tests use the stock PostgreSQL clients.
import assert from "node:assert/strict"
import { execFile } from "node:child_process"
import { readFile, writeFile } from "node:fs/promises"
import { homedir } from "node:os"
import { join } from "node:path"
import { promisify } from "node:util"
import { root, testLab } from "./lab.mjs"

const local = join(root, ".local", "clients")
const jdbc =
  process.env.MDB_JDBC_JAR ||
  join(homedir(), ".m2", "repository", "org", "postgresql", "postgresql", "42.7.12", "postgresql-42.7.12.jar")
const script = (path) => join(root, "tests", "clients", path)
process.env.MDB_TRACE_CLIENT_TEST = "1"
process.env.RUST_LOG = "monsterdb=info,openraft=error"
await testLab(
  async (_, node) => {
    const pg = await node.pg()
    await pg.query(
      "CREATE TABLE client_samples (machine TEXT PRIMARY KEY, value DOUBLE PRECISION, recorded_at TIMESTAMPTZ NOT NULL, description TEXT, payload JSONB, seq BIGINT)"
    )
    for (const [m, v, d] of [
      ["M7", 22, null],
      ["M8", 31, "two"],
    ]) {
      await pg.query("INSERT INTO client_samples VALUES ($1,$2,'2025-01-01T00:00:00Z',$3,$4,$5)", [
        m,
        v,
        d,
        '{"n":9007199254740993}',
        "9007199254740993",
      ])
    }
    await node.lp("readings,machine=M7 temperature=20.0 1735689600")
    const port = node.config.postgres.split(":").at(-1)
    const psql = [
      "-v",
      "ON_ERROR_STOP=1",
      "-X",
      "-U",
      "lab",
      "-d",
      "lab",
      "-p",
      port,
      "-c",
      "SELECT 1 AS one",
      "-c",
      "SELECT c.machine, c.seq, r.temperature FROM client_samples c JOIN readings r ON c.machine=r.machine",
      "-c",
      "\\dt",
      "-c",
      "\\d client_samples",
      "-c",
      "\\d+ client_samples",
    ]
    const commands = {
      jdbc: ["java", ["-cp", jdbc, script("Probe.java"), port]],
      python: [process.env.MDB_PYTHON || "python", [script("probe.py"), port]],
      net: ["dotnet", [join(local, "net", "bin", "Client", "debug", "Client.dll"), port]],
      psql: process.env.MDB_PSQL
        ? [process.env.MDB_PSQL, ["-h", "127.0.0.1", ...psql]]
        : [
            "docker",
            [
              "run",
              "--rm",
              "-e",
              "PGSSLMODE=disable",
              "-e",
              "PGCONNECT_TIMEOUT=8",
              "postgres:17-alpine",
              "psql",
              "-h",
              "host.docker.internal",
              ...psql,
            ],
          ],
    }
    const names = process.argv.slice(2)
    const failed = []
    if (!names.length || names.includes("catalog")) {
      const schema = await pg.query({
        rowMode: "array",
        text: `SELECT n.oid,n.*,d.description FROM pg_catalog.pg_namespace n
            LEFT OUTER JOIN pg_catalog.pg_description d
              ON d.objoid=n.oid AND d.objsubid=0 AND d.classoid='pg_namespace'::regclass
            ORDER BY nspname`,
      })
      assert.deepEqual(
        schema.fields.slice(0, 3).map((f) => f.name),
        ["oid", "oid", "nspname"]
      )
      assert.deepEqual(schema.rows.find((r) => r[2] === "public").slice(0, 2), [2200, 2200])
      assert.equal(
        (await pg.query("SELECT db.oid,db.* FROM pg_catalog.pg_database db WHERE datname=$1", ["lab"]))
          .rows[0].datname,
        "lab"
      )
      const keywords = await pg.query(`SELECT string_agg(word, ',') AS words FROM pg_catalog.pg_get_keywords()
                                   WHERE word <> ALL ('{a,abs,select,from}'::text[])`)
      assert(!keywords.rows[0].words.split(",").includes("select"))
      assert(keywords.rows[0].words.split(",").includes("timeseries"))
      const types =
        await pg.query(`SELECT t.oid,t.*,c.relkind,format_type(nullif(t.typbasetype, 0), t.typtypmod) as base_type_name, d.description
      FROM pg_catalog.pg_type t LEFT OUTER JOIN pg_catalog.pg_type et ON et.oid=t.typelem
      LEFT OUTER JOIN pg_catalog.pg_class c ON c.oid=t.typrelid
      LEFT OUTER JOIN pg_catalog.pg_description d ON t.oid=d.objoid
      WHERE t.typname IS NOT NULL AND (c.relkind IS NULL OR c.relkind = 'c') AND (et.typcategory IS NULL OR et.typcategory <> 'C')`)
      assert.equal(types.rows.find((r) => r.typname === "jsonb").oid, 3802)
      console.info("Passed desktop metadata discovery, repeated result labels and keyword filtering")
    }
    for (const name of (names.length ? names : Object.keys(commands)).filter((n) => n !== "catalog")) {
      const [executable, args] = commands[name]
      try {
        const r = await promisify(execFile)(executable, args, {
          cwd: root,
          windowsHide: true,
          timeout: 40000,
          maxBuffer: 4 << 20,
          env: {
            ...process.env,
            PYTHONPATH: join(local, "python"),
            PGSSLMODE: "disable",
            PGCONNECT_TIMEOUT: "8",
          },
        })
        console.info(r.stdout.trim())
        if (name === "psql") {
          assert.match(r.stdout, /9007199254740993/)
          assert.match(r.stdout, /client_samples/)
          assert.match(r.stdout, /jsonb/i)
        }
      } catch (error) {
        console.info(
          name,
          "failed",
          error.stdout?.slice(0, 800),
          error.stderr?.slice(0, 1200) || error.message.slice(0, 300)
        )
        failed.push(name)
      }
    }
    const trace = (await readFile(join(node.dir, "server.log"), "utf8"))
      .split("\n")
      .filter((l) => l.includes("client-test SQL"))
      .map((l) => l.split("client-test SQL ")[1])
    await writeFile(join(root, ".local", "client-sql.log"), trace.join("\n"))
    assert.deepEqual(failed, [])
  },
  { size: 1 }
)
