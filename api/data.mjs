// Semantic checks through real PGWire and HTTP endpoints. These cases are
// independent of in-process query tests and the Grafana reference containers.
import assert from "node:assert/strict"
import { fixture, testLab, until } from "./lab.mjs"
import { align, compare, persist, restart } from "./bench-lab.mjs"

const query = (c, text, values) => c.query({ text, values, rowMode: "array" }).then((r) => r.rows)
const error = (c, sql, codes) =>
  assert.rejects(c.query(sql), (e) => {
    assert(codes.includes(e.code), `${e.code} ${e.message}, expected ${codes} in ${sql.slice(0, 120)}`)
    return true
  })
const send = (n, body) => fetch(n.http + "/write?db=lab&precision=s", { method: "POST", body })
async function equalState(lab, leader) {
  await align(lab, leader)
  return until(
    async () => {
      const all = await Promise.all(lab.live().map((n) => n.control("fingerprint")))
      return all.every((r) => r.index === all[0].index && r.hash === all[0].hash)
    },
    20000,
    "replicas at the same schema and logical state"
  )
}
async function mapped() {
  const qs = [
    "SHOW MEASUREMENTS",
    "SHOW TAG KEYS FROM readings",
    "SHOW TAG VALUES FROM readings WITH KEY = machine",
    "SHOW FIELD KEYS FROM readings",
    "SHOW RETENTION POLICIES ON lab",
    "SELECT temperature,pressure FROM readings GROUP BY machine",
    "SELECT temperature,pressure FROM readings WHERE machine='M7' ORDER BY time DESC",
    "SELECT mean(temperature) AS avg_c FROM readings WHERE time>=1735689600s AND time<1735689780s GROUP BY time(1m),machine fill(null)",
    "SELECT mean(temperature) FROM readings WHERE machine =~ /^M[78]$/ GROUP BY machine",
  ]
  const all = async (node) => {
    const out = []
    for (const q of qs) {
      const r = await node.influx(q)
      assert(!r.results[0].error, JSON.stringify(r))
      assert(r.results[0].series?.length, q)
      out.push(r)
    }
    return out
  }
  let reference
  await testLab(
    async (lab, n) => {
      await n.lp(await fixture("readings.lp"))
      reference = await all(n)
      await persist(lab, n, "compact")
      assert.deepEqual(await all(n), reference)
    },
    { size: 1 }
  )
  await testLab(async (lab, node) => {
    const writer = await node.pg()
    const other = lab.nodes.find((n) => n !== node)
    const s = await other.pg()
    await writer.query(
      "CREATE TABLE sensor_log(device_id TEXT,recorded_at TIMESTAMPTZ,doc JSONB,bar DOUBLE PRECISION,PRIMARY KEY(device_id,recorded_at))"
    )
    await writer.query(`INSERT INTO sensor_log VALUES
      ('M7','2025-01-01T00:00:00Z','{"data":{"temperature":20}}',4.0),
      ('M7','2025-01-01T00:00:30Z','{"data":{"temperature":22}}',4.1),
      ('M7','2025-01-01T00:01:00Z','{"data":{"temperature":24}}',4.2),
      ('M8','2025-01-01T00:00:00Z','{"data":{"temperature":30}}',5.0)`)
    await persist(lab, node)
    await writer.query(`ALTER TABLE sensor_log ADD COLUMN temp_c DOUBLE PRECISION GENERATED ALWAYS AS
      (JSON_VALUE(doc,'$.data.temperature' RETURNING DOUBLE PRECISION NULL ON EMPTY ERROR ON ERROR)) STORED`)
    const mapping =
      "CREATE MEASUREMENT readings ON sensor_log TIME recorded_at TAGS(device_id AS machine) FIELDS(temp_c AS temperature,bar AS pressure)"
    await error(writer, mapping.replace("TAGS(device_id AS machine)", ""), ["22023"])
    await error(writer, mapping.replace("bar AS pressure", "bar AS temperature"), ["22023", "42701"])
    await writer.query(mapping)
    await error(writer, mapping, ["42P07"])
    await error(writer, "DROP TABLE sensor_log", ["2BP01"])
    await error(
      writer,
      `INSERT INTO sensor_log(device_id,recorded_at,bar) VALUES ('','2025-01-01T00:02:00Z',1.0)`,
      ["22023"]
    )
    const ans = await send(node, "readings,machine=M7 temperature=77.0 1735689600")
    assert([400, 403].includes(ans.status), await ans.text())
    for (const n of lab.live()) assert.deepEqual(await all(n), reference)
    const correct = `UPDATE sensor_log SET doc=jsonb_set(doc,'{data,temperature}','26'::jsonb)
        WHERE device_id='M7' AND recorded_at='2025-01-01T00:01:00Z' RETURNING temp_c`
    const inspect = `SELECT temp_c,(doc#>>'{data,temperature}')::double precision AS direct FROM sensor_log
        WHERE device_id='M7' AND recorded_at='2025-01-01T00:01:00Z'`
    const latest = async () =>
      (await other.influx("SELECT last(temperature) FROM readings WHERE machine='M7'")).results[0].series[0]
        .values
    for (const action of ["ROLLBACK", "COMMIT"]) {
      await writer.query("BEGIN")
      assert.deepEqual(await query(writer, correct), [[26]])
      assert.deepEqual(await query(writer, inspect), [[26, 26]])
      assert.deepEqual(await query(s, inspect), [[24, 24]])
      assert.deepEqual(await latest(), [[1735689660000, 24]])
      await writer.query(action)
      const val = action === "ROLLBACK" ? 24 : 26
      assert.deepEqual(await query(s, inspect), [[val, val]])
      assert.deepEqual(await latest(), [[1735689660000, val]])
    }
    await persist(lab, node, "compact")
    const reboot = await restart(lab)
    await equalState(lab, reboot.node)
    for (const n of lab.live()) {
      const c = await n.pg()
      assert.deepEqual(await query(c, inspect), [[26, 26]])
      assert.deepEqual(
        (await n.influx("SELECT last(temperature) FROM readings WHERE machine='M7'")).results[0].series[0]
          .values,
        [[1735689660000, 26]]
      )
    }
    const final = await reboot.node.pg()
    await final.query("DROP INFLUX VIEW readings")
    assert.deepEqual(await query(final, "SELECT count(*) FROM sensor_log"), [["4"]])
    assert(!JSON.stringify(await reboot.node.influx("SHOW MEASUREMENTS")).includes("readings"))
    console.info(
      "Passed native and mapped measurement parity, backfill, validation, transaction visibility and restart"
    )
  })
}

async function transactions() {
  await testLab(async (lab, node) => {
    const [a, b, c] = await Promise.all(lab.nodes.map((n) => n.pg()))
    await a.query("CREATE TABLE assets(id TEXT PRIMARY KEY,site TEXT NOT NULL,doc JSONB)")
    await a.query("CREATE TABLE history(id TEXT PRIMARY KEY,site TEXT NOT NULL)")
    await a.query(`INSERT INTO assets VALUES ('M7','A','{"rpm":870}'),('M8','B','{"rpm":400}')`)
    await node.lp(await fixture("readings.lp"))
    await persist(lab, node)
    const check = async (n, site, count) => {
      const x = await n.pg()
      await compare(
        n,
        () => query(x, "SELECT site FROM assets WHERE id='M7'"),
        (r) => assert.deepEqual(r, [[site]])
      )
      await compare(
        n,
        () => query(x, "SELECT id FROM assets WHERE site='A' ORDER BY id"),
        (r) => assert.deepEqual(r, site === "A" ? [["M7"]] : [])
      )
      await compare(
        n,
        () =>
          query(
            x,
            `SELECT temperature FROM readings WHERE machine='M7' AND "time" >= TIMESTAMPTZ '2025-01-01T00:00:00Z' AND "time" < TIMESTAMPTZ '2025-01-01T00:02:00Z' ORDER BY "time"`
          ),
        (r) => assert.equal(r.length, count)
      )
      await x.end()
    }
    await check(node, "A", 3)
    await a.query("BEGIN ISOLATION LEVEL REPEATABLE READ")
    await b.query("BEGIN ISOLATION LEVEL REPEATABLE READ")
    await a.query("UPDATE assets SET site='D' WHERE id='M7'")
    await a.query("INSERT INTO history VALUES ('move','D')")
    await b.query("UPDATE assets SET site='E' WHERE id='M7'")
    await b.query("INSERT INTO history VALUES ('lose','E')")
    await c.query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
    await a.query("COMMIT")
    await error(b, "COMMIT", ["40001"])
    assert.deepEqual(await query(c, "SELECT site FROM assets WHERE id='M7'"), [["A"]])
    assert.deepEqual(await query(b, "SELECT site FROM assets WHERE id='M7'"), [["D"]])
    assert.deepEqual(await query(b, "SELECT * FROM history"), [["move", "D"]])
    const update = await node.lp("readings,machine=M7 temperature=33.0 1735689612")
    assert.equal(update, undefined)
    await check(node, "D", 4)
    await persist(lab, node, "compact")
    assert.deepEqual(await query(c, "SELECT * FROM history"), [])
    assert.deepEqual(await query(c, "SELECT count(*) FROM readings WHERE machine='M7'"), [["3"]])
    assert.deepEqual(await query(c, "SELECT site FROM assets WHERE id='M7'"), [["A"]])
    await error(c, "DELETE FROM assets", ["25006"])
    await error(c, "SELECT 1", ["25P02"])
    await c.query("ROLLBACK")
    // Disjoint writers can both commit, including through followers.
    await Promise.all([a.query("BEGIN"), b.query("BEGIN")])
    await a.query("UPDATE assets SET site='Z' WHERE id='M7'")
    await b.query("DELETE FROM assets WHERE id='M8'")
    await Promise.all([a.query("COMMIT"), b.query("COMMIT")])
    await error(c, `INSERT INTO assets (id,site) VALUES ('X','N'),('M7','A')`, ["23505"])
    assert.deepEqual(await query(c, "SELECT id FROM assets"), [["M7"]])
    // Even if a conflicting row has been deleted and compacted, a transaction
    // that pinned the older version must fail the write conflict check.
    await a.query("BEGIN ISOLATION LEVEL REPEATABLE READ")
    await a.query("UPDATE assets SET site='bad' WHERE id='M7'")
    await b.query("DELETE FROM assets WHERE id='M7'")
    await node.control("compact")
    await error(a, "COMMIT", ["40001"])
    await Promise.all([
      a.query("BEGIN ISOLATION LEVEL REPEATABLE READ"),
      b.query("BEGIN ISOLATION LEVEL REPEATABLE READ"),
    ])
    await Promise.all([
      a.query("INSERT INTO assets(id,site) VALUES('M7','W')"),
      b.query("INSERT INTO assets(id,site) VALUES('M7','W')"),
    ])
    const race = await Promise.allSettled([a.query("COMMIT"), b.query("COMMIT")])
    assert.equal(race.filter((r) => r.status === "fulfilled").length, 1)
    assert.equal(race.find((r) => r.status === "rejected").reason.code, "40001")
    await c.query("BEGIN")
    await error(c, "INSERT INTO readings(machine,time,pressure) VALUES ('M7','2025-01-01',6.9)", ["25001"])
    await c.query("ROLLBACK")
    await persist(lab, node, "compact")
    const after = await restart(lab)
    await equalState(lab, after.node)
    for (const n of lab.live()) await check(n, "W", 4)
    console.info(
      "Passed disjoint commits, conflicts, deletes, concurrent inserts, pinned snapshots and forced full scans"
    )
  })
}

async function documents() {
  await testLab(async (lab, leader) => {
    const pg = await leader.pg()
    await pg.query(`CREATE TABLE exact_docs(id INT PRIMARY KEY,raw JSON,doc JSONB,
        temp_c DOUBLE PRECISION GENERATED ALWAYS AS (JSON_VALUE(doc, '$.t' RETURNING DOUBLE PRECISION NULL ON EMPTY NULL ON ERROR)) STORED)`)
    const raw =
      ' \n  { "v" : 8, "v":9007199254740993, "amount": 1.230000000000000000001e+2, "list":[1,{"u":"µ"}], "a.b":7, "t":"22.3" } \t'
    const values = [null, "{}", '{"v":null}', '{"v":"null"}', '{"v":0,"t":"n/a"}', raw]
    for (const [id, doc] of values.entries())
      await pg.query("INSERT INTO exact_docs(id,raw,doc) VALUES($1,$2,$3)", [id, doc, doc])
    const check = async (c) => {
      assert.deepEqual(
        await query(
          c,
          `SELECT doc ? 'v' AS has_value,(doc->'v') IS NULL AS missing,
        jsonb_typeof(doc->'v') AS val_type,doc->>'v' AS text_val,temp_c FROM exact_docs ORDER BY id`
        ),
        [
          [null, true, null, null, null],
          [false, true, null, null, null],
          [true, false, "null", null, null],
          [true, false, "string", "null", null],
          [true, false, "number", "0", null],
          [true, false, "number", "9007199254740993", 22.3],
        ]
      )
      const report = await c.query({
        rowMode: "array",
        text: `SELECT raw::text AS original,raw->>'v' AS v,
        doc->>'amount' AS amount,doc->'list'->-1->>'u' AS last_u,doc->>'a.b' AS dotted,
        JSON_EXISTS(doc,'$.list[1].u') AS has_u, JSON_VALUE(doc,'$."a.b"' RETURNING BIGINT ERROR ON ERROR) AS nested,
        doc @> $1::jsonb AS matches,doc->'v' AS extracted,raw->'v' AS raw_v
        FROM exact_docs WHERE id=5`,
        values: ['{"list":[{"u":"µ"}]}'],
      })
      assert.deepEqual(report.rows[0].slice(0, 8), [
        raw,
        "9007199254740993",
        "123.0000000000000000001",
        "µ",
        "7",
        true,
        "7",
        true,
      ])
      assert.deepEqual(
        report.fields.slice(-2).map((f) => f.dataTypeID),
        [3802, 114]
      )
      const r = await c.query({
        text: "SELECT raw,doc,temp_c FROM exact_docs WHERE id=$1",
        values: [5],
        name: "exact_document",
      })
      assert.deepEqual(
        r.fields.map((f) => f.dataTypeID),
        [114, 3802, 701]
      )
      assert.deepEqual(
        await query(c, `SELECT doc->>'v' AS v FROM exact_docs WHERE doc @> '{"v":9007199254740993}'::jsonb`),
        [["9007199254740993"]]
      )
      assert.deepEqual(
        await query(
          c,
          `SELECT x.id,y.id FROM exact_docs x JOIN exact_docs y ON (x.doc->>'v')::text=(y.raw->>'v')::text ORDER BY x.id`
        ),
        [
          [3, 3],
          [4, 4],
          [5, 5],
        ]
      )
    }
    await check(pg)
    for (const text of [
      '{"t":',
      "NaN",
      '{"t":Infinity}',
      '"\\u0000"',
      '"\\udc01"',
      "[".repeat(80) + "]".repeat(80),
    ]) {
      await assert.rejects(pg.query("INSERT INTO exact_docs(id,doc) VALUES(20,'{}'),(21,$1)", [text]))
      assert.deepEqual(await query(pg, "SELECT count(*) FROM exact_docs WHERE id>=20"), [["0"]])
    }
    await error(pg, "INSERT INTO exact_docs(id,doc,temp_c) VALUES(20,'{}',1)", ["428C9"])
    await error(pg, `SELECT (doc->>'t')::BIGINT FROM exact_docs WHERE id=4`, [
      "22003",
      "22018",
      "22P02",
      "22023",
      "42601",
    ])
    await pg.query(`CREATE TIMESERIES TABLE measured (
      observed TIMESTAMPTZ NOT NULL, device TEXT NOT NULL, rack TEXT, payload JSONB, archive JSON, pressure DOUBLE PRECISION,
      temp_c DOUBLE PRECISION GENERATED ALWAYS AS (JSON_VALUE(payload,'$.t' RETURNING DOUBLE PRECISION NULL ON EMPTY ERROR ON ERROR)) STORED
    ) TIME observed TAGS(device,rack)`)
    await pg.query("INSERT INTO measured(observed,device,payload,archive) VALUES ('2025-01-01','A',$1,$2)", [
      '{"t":24,"v":true}',
      raw,
    ])
    await persist(lab, leader)
    await leader.lp("measured,device=A pressure=5.5 1735689600")
    const point = `SELECT temp_c,payload->>'v' AS flag,pressure,archive::text AS original FROM measured WHERE device='A' AND rack IS NULL`
    assert.deepEqual(await query(pg, point), [[24, "true", 5.5, raw]])
    await leader.lp('measured,device=A payload="{\\"t\\":26}" 1735689600')
    // A replacement discards omitted JSON object members but keeps independent fields.
    assert.deepEqual(await query(pg, point), [[26, null, 5.5, raw]])
    await leader.lp('measured,device=A,rack=R1 payload="{\\"t\\":19}" 1735689600')
    await leader.lp('measured,device=A,rack=R2 payload="{\\"t\\":20}" 1735689600')
    const invalid = await send(
      leader,
      'measured,device=B pressure=7.1 1735689601\nmeasured,device=B payload="{bad" 1735689602'
    )
    assert.equal(invalid.status, 400, await invalid.text())
    assert.deepEqual(await query(pg, "SELECT count(*) FROM measured"), [["3"]])
    const normalized = await leader.influx("SHOW FIELD KEYS FROM measured")
    assert.deepEqual(normalized.results[0].series[0].values, [
      ["pressure", "float"],
      ["temp_c", "float"],
    ])
    const avg = async (node) =>
      (await node.influx("SELECT mean(temp_c) FROM measured WHERE rack =~ /^R/")).results[0].series[0]
        .values[0][1]
    assert.equal(await avg(leader), 19.5)
    await leader.lp('untyped,device=A data="{\\"t\\":22}" 1735689600')
    const auto = await pg.query("SELECT data FROM untyped")
    assert.equal(auto.fields[0].dataTypeID, 25)
    assert.equal(auto.rows[0].data, '{"t":22}')
    await persist(lab, leader, "compact")
    const reboot = await restart(lab)
    await equalState(lab, reboot.node)
    for (const n of lab.live()) {
      const c = await n.pg()
      await check(c)
      assert.deepEqual(await query(c, point), [[26, null, 5.5, raw]])
      assert.equal(await avg(n), 19.5)
    }
    console.info(
      "Passed lossless JSON, JSONB, missing values, prepared results, strict batches, optional tags and projection recovery"
    )
  })
}

async function groupFilters() {
  await testLab(
    async (lab, n) => {
      const pg = await n.pg()
      const lines = []
      for (let i = 0; i < 180; i++)
        for (const tag of ["", ",place=West", ",place=East", ",place=Île", ",place=West2"]) {
          lines.push(`room,machine=M${i % 2}${tag} t=${i}.0 ${1735689600 + i}`)
        }
      await n.lp(lines.join("\n"))
      await persist(lab, n)
      // An additive tag column must not change any key in the previous checkpoint.
      await n.lp("room,machine=M1,zone=North t=400.0 1735689600")
      await n.lp("room,machine=M0 t=501.0 1735689600")
      const check = async (node) => {
        const c = await node.pg()
        for (const [filter, want] of [
          ["place LIKE 'West%'", 360],
          ["place LIKE '_le'", 180],
          ["place NOT LIKE 'West%'", 360],
          ["place IN ('West','East','Île','West2')", 720],
          ["machine='M1' AND place='East'", 90],
          ["place IS NULL", 181],
          ["zone='North'", 1],
          ["place='West2' OR place='West'", 360],
        ]) {
          await compare(
            node,
            () => query(c, "SELECT count(*) FROM room WHERE " + filter),
            (rows) => assert.deepEqual(rows, [[String(want)]])
          )
        }
        for (const [filter, want] of [
          ["place =~ /^West/", 360],
          ["place !~ /^West/", 541],
          ["place =~ /^$/", 181],
          ["place =~ /^East/ OR place =~ /^West/", 540],
          ["machine='M0' AND place =~ /st$/", 180],
        ]) {
          await compare(
            node,
            () => node.influx("SELECT count(t) FROM room WHERE " + filter),
            (r) => assert.equal(r.results[0].series[0].values[0][1], want)
          )
        }
        assert.deepEqual(
          await query(
            c,
            "SELECT count(*),sum(t) FROM room WHERE machine='M0' AND place IS NULL AND time='2025-01-01'"
          ),
          [["1", 501]]
        )
        await c.end()
      }
      await check(n)
      await persist(lab, n, "compact")
      const { node } = await restart(lab)
      await check(node)
      console.info(
        "Passed selective series lookup with multiple tags, LIKE, Unicode, missing labels, regex and schema evolution"
      )
    },
    { size: 1 }
  )
}

async function sessions() {
  await testLab(
    async (_, node) => {
      const a = await node.pg(),
        b = await node.pg()
      const show = async (c, name) => (await query(c, "SHOW " + name))[0][0]
      await a.query("SET application_name='Report Editor'")
      await a.query("SET statement_timeout='2s'")
      assert.equal(await show(a, "application_name"), "Report Editor")
      assert.equal(await show(a, "statement_timeout"), "2000ms")
      assert.equal(await show(b, "statement_timeout"), "0")
      await a.query("BEGIN READ ONLY")
      assert.equal(await show(a, "transaction_read_only"), "on")
      await a.query("SET statement_timeout=1000")
      assert.equal(await show(a, "statement_timeout"), "1000ms")
      await a.query("ROLLBACK")
      assert.equal(await show(a, "statement_timeout"), "2000ms")
      assert.equal(await show(a, "transaction_read_only"), "off")
      await a.query("SET TIME ZONE 'UTC'")
      await error(a, "SET TIME ZONE 'UTC+5'", ["0A000"])
      await error(a, "SET client_encoding='latin1'", ["0A000"])
      await error(a, "SET search_path='other'", ["0A000"])
      await a.query("SET statement_timeout='40 ms'")
      await a.query("BEGIN")
      await error(a, "SELECT sum(value) FROM generate_series(1, 2000000000) AS x(value)", ["57014"])
      await error(a, "SELECT 1", ["25P02"])
      await a.query("ROLLBACK")
      await a.query("RESET statement_timeout")
      assert.equal(await show(a, "statement_timeout"), "0")
      await a.query({ text: "SELECT $1::integer AS a", values: [9], name: "counter" })
      await a.query("DEALLOCATE counter")
      await error(a, "DEALLOCATE counter", ["26000"])
      await a.query({ text: "SELECT $1::text AS label", values: ["A"], name: "label" })
      await a.query("DISCARD ALL")
      assert.equal(await show(a, "application_name"), "")
      await error(a, "DEALLOCATE label", ["26000"])
      assert.deepEqual(await query(a, "SELECT 2::INT AS x,3::INT AS x"), [[2, 3]])
      console.info(
        "Passed session settings, timeouts, rollback, read-only status, prepared statement release and DISCARD ALL"
      )
    },
    { size: 1 }
  )
}

async function sparse() {
  await testLab(
    async (lab, leader) => {
      const rows = (fn) =>
        Array.from({ length: 1000 }, (_, i) => `samples,machine=M7 ${fn(i)} ${1735689600 + i}`).join("\n")
      await leader.lp(rows((i) => `temperature=${i}.0,pressure=${10 + i}i,quality="ok"`))
      await persist(lab, leader, "compact")
      const updated = rows((i) => `temperature=${1000 - i}.0,quality="new"`)
      await leader.control("scan-start")
      const start = performance.now()
      await leader.lp(updated)
      const stats = await leader.control("scan-finish")
      console.info(
        "Sparse replacement of 1,000 compacted points",
        Math.round(performance.now() - start),
        "ms",
        stats
      )
      assert.equal(stats.reads, 1)
      assert.deepEqual(stats.columns, ["pressure"])
      const pg = await leader.pg()
      const totals = "SELECT count(*),sum(temperature),sum(pressure),min(quality) FROM samples"
      assert.deepEqual(await query(pg, totals), [["1000", 500500, "509500", "new"]])
      await persist(lab, leader, "compact")
      await leader.control("scan-start")
      await leader.lp(rows((i) => `temperature=${i}.0,pressure=${10 + i}i,quality="ok"`))
      assert.equal((await leader.control("scan-finish")).reads, 0)
      await persist(lab, leader, "compact")
      await leader.lp(
        'samples,machine=M7 temperature=20 1735689600\nsamples,machine=M7 quality="changed" 1735689600'
      )
      // An explicit SQL null replaces its field. Omission retains the old value.
      await pg.query("INSERT INTO samples(time,machine,pressure) VALUES ('2025-01-01T00:00:00Z','M7',NULL)")
      await persist(lab, leader, "compact")
      const { node } = await restart(lab)
      const c = await node.pg()
      assert.deepEqual(
        await query(c, "SELECT temperature,pressure,quality FROM samples ORDER BY time LIMIT 2"),
        [
          [20, null, "changed"],
          [1, "11", "ok"],
        ]
      )
      assert.deepEqual(await query(c, totals), [["1000", 499520, "509490", "changed"]])
      console.info(
        "Passed partial replacements, complete replacements, duplicate timestamps, explicit null, compaction and restart"
      )
    },
    { size: 1 }
  )
}

async function jsonTypes() {
  await testLab(
    async (lab, n) => {
      const c = await n.pg()
      await c.query("CREATE TABLE tagged (id INT PRIMARY KEY, payload JSON, doc JSONB)")
      await c.query("CREATE TABLE other (id INT PRIMARY KEY, payload JSONB, doc TEXT)")
      const raw = ' {"0":"object","a":[10,20,{"n":30}]} '
      await c.query("INSERT INTO tagged VALUES (1,$1,$2)", [raw, raw])
      await c.query("INSERT INTO other VALUES (1,$1,'text')", [raw])
      const check = async (c) => {
        const verify = async (text, oids, rows, values) => {
          const result = await c.query({ text, values, rowMode: "array" })
          assert.deepEqual(
            result.fields.map((f) => f.dataTypeID),
            oids,
            text
          )
          assert.deepEqual(result.rows, rows, text)
        }
        await verify(
          "SELECT (doc->'a')->>$1::INT AS x, doc->>$2 AS attr FROM tagged",
          [25, 25],
          [["20", "object"]],
          [1, "0"]
        )
        await verify(
          "SELECT doc->'a'->>id AS x, doc->'a'->>(-1) AS tail FROM tagged",
          [25, 25],
          [["20", '{"n":30}']]
        )
        await verify(
          "SELECT x.payload->'a' AS arr, y.payload->'a' AS arr2 FROM tagged x JOIN other y ON x.id=y.id",
          [114, 3802],
          [
            [
              [10, 20, { n: 30 }],
              [10, 20, { n: 30 }],
            ],
          ]
        )
        await verify(
          "SELECT x.*,x.payload->'a' AS j,doc->'a' AS b,doc::text AS t FROM tagged x",
          [23, 114, 3802, 114, 3802, 25],
          [
            [
              1,
              JSON.parse(raw),
              JSON.parse(raw),
              [10, 20, { n: 30 }],
              [10, 20, { n: 30 }],
              JSON.stringify(JSON.parse(raw)),
            ],
          ]
        )
        await verify(
          "WITH x AS (SELECT payload#>'{a,2}' AS obj,doc#>'{a,2}' AS bin FROM tagged) SELECT obj,bin FROM x",
          [114, 3802],
          [[{ n: 30 }, { n: 30 }]]
        )
        await verify(
          "SELECT jsonb_set(doc,'{a,0}','null'::jsonb) AS changed, doc->>'unknown' AS absent FROM tagged",
          [3802, 25],
          [[{ 0: "object", a: [null, 20, { n: 30 }] }, null]]
        )
      }
      await check(c)
      await persist(lab, n, "compact")
      const { node } = await restart(lab)
      await check(await node.pg())
      console.info(
        "PASS typed document and text metadata through aliases, joins, wildcards, CTEs, dynamic array indexes and restart"
      )
    },
    { size: 1 }
  )
}

// A lookup table adds tags to a time series, and every interface agrees on them.
async function joined() {
  await testLab(async (lab, node) => {
    const writer = await node.pg()
    const other = lab.nodes.find((n) => n !== node)
    await node.lp(await fixture("readings.lp"))
    await writer.query("CREATE TABLE machines(id TEXT PRIMARY KEY, site TEXT, name TEXT)")
    await writer.query("INSERT INTO machines VALUES('M7','Hall 1','Press')")
    await writer.query(`CREATE MEASUREMENT plant ON readings LEFT JOIN machines ON machines.id = readings.machine
      TAGS (machines.site, machines.name AS asset) FIELDS (temperature, pressure)`)
    await error(writer, "DROP TABLE machines", ["2BP01"])
    await error(writer, "DROP TABLE readings", ["2BP01"])
    const prom = async (n, path, args) => {
      const r = await fetch(n.http + "/api/v1/" + path + "?" + new URLSearchParams(args))
      const body = await r.json()
      assert.equal(body.status, "success", JSON.stringify(body))
      return body.data
    }
    const check = async (n, site, unmatched = true) => {
      const c = await n.pg()
      const both = unmatched
        ? [
            ["M7", site, 3],
            ["M8", null, 1],
          ]
        : [
            ["M7", site, 3],
            ["M8", "Hall 2", 1],
          ]
      assert.deepEqual(
        await query(c, "SELECT machine, site, count(temperature)::int FROM plant GROUP BY 1,2 ORDER BY 1"),
        both
      )
      const r = await n.influx(
        `SELECT mean(temperature) FROM plant WHERE site='${site}' AND time>=1735689600s AND time<1735689720s GROUP BY time(1m), asset`
      )
      assert.deepEqual(r.results[0].series, [
        {
          name: "plant",
          tags: { asset: "Press" },
          columns: ["time", "mean"],
          values: [
            [1735689600000, 21],
            [1735689660000, 24],
          ],
        },
      ])
      const sites = await n.influx("SHOW TAG VALUES FROM plant WITH KEY = site")
      const expected = unmatched ? [site] : [site, "Hall 2"].sort()
      assert.deepEqual(
        sites.results[0].series[0].values.map((v) => v[1]),
        expected
      )
      const now = await prom(n, "query", { query: `plant_temperature{site="${site}"}`, time: 1735689660 })
      assert.deepEqual(now.result, [
        {
          metric: { __name__: "plant_temperature", asset: "Press", machine: "M7", site },
          value: [1735689660, "24"],
        },
      ])
      const absent = await prom(n, "query", { query: 'plant_temperature{site=""}', time: 1735689600 })
      assert.equal(absent.result.length, unmatched ? 1 : 0)
      const label = { "match[]": "plant_temperature", start: 1735689600, end: 1735689660 }
      assert.deepEqual(await prom(n, "label/site/values", label), expected)
    }
    for (const n of lab.nodes) await check(n, "Hall 1")
    await persist(lab, node)
    await check(other, "Hall 1")
    await writer.query("BEGIN")
    await writer.query("UPDATE machines SET site='Hall 3' WHERE id='M7'")
    assert.deepEqual(await query(writer, "SELECT DISTINCT site FROM plant WHERE machine='M7'"), [["Hall 3"]])
    await check(other, "Hall 1")
    await writer.query("COMMIT")
    await check(other, "Hall 3")
    await writer.query("INSERT INTO machines VALUES('M8','Hall 2',NULL)")
    await persist(lab, node, "compact")
    const reboot = await restart(lab)
    await equalState(lab, reboot.node)
    for (const n of lab.live()) await check(n, "Hall 3", false)
    const last = await reboot.node.pg()
    await last.query("DROP MEASUREMENT plant")
    await last.query("DROP TABLE machines")
    assert.deepEqual(await query(last, "SELECT count(*) FROM readings"), [["4"]])
    console.info(
      "Passed joined measurements in SQL, InfluxQL and PromQL with updates, transactions, compaction and restart"
    )
  })
}

async function dropped() {
  await testLab(async (lab, node) => {
    const admin = await node.pg()
    const other = lab.nodes.find((n) => n !== node)
    await admin.query("CREATE DATABASE plant")
    const plant = await other.pg("plant")
    await plant.query("CREATE TABLE items (id INT PRIMARY KEY)")
    await plant.query("INSERT INTO items VALUES (1)")
    await persist(lab, node)
    await error(admin, "DROP DATABASE lab", ["55006"])
    // The default database is protected on every path, also through a follower.
    await error(plant, "DROP DATABASE lab", ["55006"])
    const drop = async (input) => {
      const document =
        "mutation($input:DropObject!){dropDatabase(input:$input){state resourceId issues{code}}}"
      return (await other.data(document, { input })).dropDatabase
    }
    const { databases } = await other.data("{databases{items{id name catalogRevision}}}")
    const { id, catalogRevision: expectedRevision } = databases.items.find((d) => d.name === "plant")
    const input = { requestId: "drop-1", id, expectedRevision, confirmName: "wrong" }
    assert.equal((await drop(input)).state, "REJECTED")
    const main = databases.items.find((d) => d.name === "lab")
    const refused = await drop({
      requestId: "drop-2",
      id: main.id,
      expectedRevision: main.catalogRevision,
      confirmName: "lab",
    })
    assert.equal(refused.issues[0].code, "55006")
    const applied = { state: "APPLIED", resourceId: id, issues: [] }
    const valid = { ...input, requestId: "drop-3", confirmName: "plant" }
    assert.deepEqual(await drop(valid), applied)
    assert.deepEqual(await drop(valid), applied)
    await error(plant, "SELECT * FROM items", ["3D000"])
    await assert.rejects(node.pg("plant"), { code: "3D000" })
    await admin.query("CREATE DATABASE plant")
    await admin.query("DROP DATABASE plant")
    await admin.query("DROP DATABASE IF EXISTS plant")
    await persist(lab, node, "compact")
    const reboot = await restart(lab)
    await equalState(lab, reboot.node)
    await assert.rejects(reboot.node.pg("plant"), { code: "3D000" })
    console.info("Passed dropping databases through SQL and GraphQL with a checkpoint and restart")
  })
}

const cases = { mapped, joined, dropped, transactions, documents, groupFilters, sessions, sparse, jsonTypes }
for (const name of process.argv.length > 2 ? process.argv.slice(2) : Object.keys(cases)) await cases[name]()
