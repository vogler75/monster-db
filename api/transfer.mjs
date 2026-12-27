// Export and import through followers of a cluster and between both active-active writers.
import assert from "node:assert/strict"
import { execFile } from "node:child_process"
import { join } from "node:path"
import { promisify } from "node:util"
import { binary, Lab, testLab, until } from "./lab.mjs"

const run = async (n, dir, ...args) => {
  const { stdout } = await promisify(execFile)(binary, [...args, "--server", n.admin, "--database", "lab"], {
    cwd: dir,
    windowsHide: true,
    timeout: 120000,
  })
  return stdout.trim()
}
const query = async (n, sql) => {
  const c = await n.pg()
  try {
    return (await c.query(sql)).rows
  } finally {
    await c.end()
  }
}
const setup = [
  "CREATE TABLE assets (id INT PRIMARY KEY, label TEXT, details JSONB)",
  `INSERT INTO assets VALUES (1,'one','{"a":1}'),(2,NULL,NULL)`,
  "CREATE TIMESERIES TABLE power (time TIMESTAMPTZ NOT NULL, meter TEXT NOT NULL, watts DOUBLE PRECISION, note TEXT) TIME time TAGS (meter)",
  "INSERT INTO power VALUES ('2026-01-01T00:00:00Z','a',1.5,'x'),('2026-01-01T00:00:01Z','a',2.5,NULL)",
]
const contents = async (n, suffix = "") => [
  await query(n, `SELECT * FROM assets${suffix} ORDER BY id`),
  await query(n, `SELECT * FROM power${suffix} ORDER BY time`),
]

await testLab(async (lab, leader) => {
  const [exporter, importer] = lab.nodes.filter((n) => n !== leader)
  for (const sql of setup) await query(leader, sql)
  const out = join(lab.dir, "out")
  await run(exporter, lab.dir, "export", "--all", "--out", out)
  for (const table of ["assets", "power"])
    await run(importer, lab.dir, "import", join(out, table + ".parquet"), "--table", table + "_copy")
  assert.deepEqual(await contents(leader, "_copy"), await contents(leader))
})
console.info("PASS export and import through followers")

const lab = await Lab.create({
  size: 2,
  controls: true,
  settings: {
    profile: "local-active-active",
    active_active: { catalog_owner: 1, ack_timeout_ms: 2000 },
  },
})
let success = false
try {
  const [a, b] = lab.nodes
  await Promise.all([a.start(true), b.start(true)])
  const verified = () =>
    until(
      async () => {
        const s = await Promise.all([a, b].map(async (n) => (await n.status()).activeActive))
        return (
          s.every((x) => x.state === "VERIFIED" && x.connected && x.queuedBytes === "0") &&
          s[0].verifiedDigest === s[1].verifiedDigest
        )
      },
      60000,
      "verified writers",
      200
    )
  await verified()
  for (const sql of setup) await query(a, sql)
  const out = join(lab.dir, "out")
  await run(a, lab.dir, "export", "--all", "--out", out)
  const files = ["assets", "power"].map((t) => join(out, t + ".parquet"))
  const expected = await contents(a)
  await query(a, "DELETE FROM assets")
  await query(a, "INSERT INTO power VALUES ('2026-01-01T00:00:00Z','a',99,'changed')")
  await verified()
  // The second writer accepts rows, the catalog owner creates tables.
  await run(b, lab.dir, "import", ...files, "--existing", "replace")
  await run(a, lab.dir, "import", files[1], "--table", "power_copy")
  await verified()
  for (const n of [a, b]) {
    assert.deepEqual(await contents(n), expected)
    assert.deepEqual(await query(n, "SELECT * FROM power_copy ORDER BY time"), expected[1])
  }
  const again = await run(b, lab.dir, "import", ...files, "--existing", "skip")
  assert.equal(again.match(/0 rows written, 2 existing rows skipped/g)?.length, 2, again)
  await verified()
  success = true
} finally {
  await lab.close(!success)
}
console.info("PASS export and import between active-active writers")
