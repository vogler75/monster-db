// Read immutable files with the independent Arrow C++ implementation.
import assert from "node:assert/strict"
import { execFile } from "node:child_process"
import { delimiter, join } from "node:path"
import { promisify } from "node:util"
import { testLab, root } from "./lab.mjs"

await testLab(
  async (lab, leader) => {
    const pg = await leader.pg()
    await pg.query(`CREATE TIMESERIES TABLE probes(
    observed TIMESTAMPTZ NOT NULL, device TEXT NOT NULL, archive JSON, payload JSONB, exact_value DECIMAL(32,4),
    temp_c DOUBLE PRECISION GENERATED ALWAYS AS (JSON_VALUE(payload,'$.t' RETURNING DOUBLE PRECISION NULL ON EMPTY ERROR ON ERROR)) STORED
  ) TIME observed TAGS(device)`)
    const raw = ' { "x" : 10, "x" : 9007199254740993, "t" : 21.75 } '
    await pg.query(
      `INSERT INTO probes (observed,device,archive,payload,exact_value) VALUES
    ('2025-01-01T00:00:00.123456789Z','A',$1,$2,'1234567890123456789012.0123'),
    ('2025-01-01T00:00:00.123456790Z','A','null','null',NULL),
    ('2025-01-01T00:00:00.123456791Z','A',NULL,NULL,NULL)`,
      [raw, raw]
    )
    for (const n of lab.live()) {
      const client = await n.pg()
      const result = await client.query("SELECT COUNT(*) AS n, sum(temp_c) AS t FROM probes")
      assert.deepEqual(result.rows, [{ n: "3", t: 21.75 }])
      await client.end()
      await n.persist()
    }
    await lab.stop()
    const args = [join(root, "tests/clients/parquet_check.py"), ...lab.nodes.map((n) => join(n.dir, "data"))]
    const { stdout } = await promisify(execFile)(process.env.MDB_PYTHON || "python", args, {
      windowsHide: true,
      timeout: 60000,
      env: {
        ...process.env,
        PYTHONPATH: [join(root, ".local/clients/arrow"), process.env.PYTHONPATH]
          .filter(Boolean)
          .join(delimiter),
      },
    })
    console.log(stdout.trim())
  },
  { controls: false, settings: { checkpoint_seconds: 1 } }
)
