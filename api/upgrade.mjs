import { mkdir, writeFile } from "node:fs/promises"
// Check a complete stop/start upgrade with an existing on-disk database.
// Both the old and new binaries run only in fresh lab directories.
import assert from "node:assert/strict"
import { execFileSync } from "node:child_process"
import { resolve } from "node:path"
import { Lab, binary, fixture } from "./lab.mjs"

assert(process.env.MONSTERDB_BIN && process.env.MDB_PREVIOUS_BIN, "Select both releases")
const old = resolve(process.env.MDB_PREVIOUS_BIN)
const version = (path) =>
  execFileSync(path, ["--version"], { encoding: "utf8", windowsHide: true }).trim().split(/\s+/).at(-1)
const before = version(old),
  after = version(binary)
const supportsYaml = /^\s+config\s+/m.test(
  execFileSync(old, ["--help"], { encoding: "utf8", windowsHide: true })
)
assert(before !== after || !supportsYaml, "Select a previous release or a pre-YAML build")
const source = ' { "x" : null, "x" : 9007199254740993 } '
const sql = `SELECT id, raw::text AS original, payload->>'x' AS x, projected FROM equipment ORDER BY id`
const expected = [{ id: 1, original: source, x: "9007199254740993", projected: "9007199254740993" }]
for (const size of [1, 3]) {
  const lab = await Lab.create({
    size,
    controls: false,
    settings: { checkpoint_interval: 8, checkpoint_seconds: 1, retained_logs: 1 },
  })
  let ok = false
  try {
    // Only the historical executable consumes this fixture. New releases start with fresh YAML.
    for (const node of [...lab.initial.slice(1), lab.initial[0]]) {
      const legacy = !supportsYaml
      if (legacy) {
        await mkdir(node.dir, { recursive: true })
        await writeFile(resolve(node.dir, "previous-version.json"), JSON.stringify(node.config))
      }
      await node.start(node === lab.initial[0], {
        executable: old,
        preserveConfig: legacy,
        configFile: legacy ? "previous-version.json" : "node.yaml",
      })
    }
    const leader = await lab.ready()
    const pg = await leader.pg()
    await pg.query(`CREATE TABLE equipment (
       id INTEGER PRIMARY KEY, raw JSON, payload JSONB, projected BIGINT GENERATED ALWAYS AS
       (JSON_VALUE(payload,'$.x' RETURNING BIGINT NULL ON EMPTY ERROR ON ERROR)) STORED
    )`)
    await pg.query("INSERT INTO equipment(id,raw,payload) VALUES(1,$1,$2),(2,NULL,'{}')", [source, source])
    await pg.query("DELETE FROM equipment WHERE id=2")
    await leader.lp(await fixture("readings.lp"), "s", "lab", "upgrade-batch")
    await leader.lp("other v=1i", "ns", "lab", "implicit-time")
    for (const node of lab.live()) {
      assert.equal((await node.data("{localNode{version}}")).localNode.version, before)
      const c = await node.pg()
      assert.deepEqual((await c.query(sql)).rows, expected)
      await c.end()
      await node.persist()
    }
    // A final change must survive whether it remains in the log or makes
    // the next automatic checkpoint before the processes stop.
    await leader.lp("readings,machine=M7 temperature=28.0 1735689720")
    await lab.stop()
    for (const iteration of [1, 2]) {
      await Promise.all(lab.nodes.map((n) => n.start(false)))
      const current = await lab.ready()
      await current.lp("other v=1i", "ns", "lab", "implicit-time")
      if (iteration === 2) await current.lp("readings,machine=M7 temperature=30.0 1735689750")
      for (const node of lab.live()) {
        assert.equal((await node.data("{localNode{version}}")).localNode.version, after)
        const c = await node.pg()
        assert.deepEqual((await c.query(sql)).rows, expected)
        assert.deepEqual((await c.query("SELECT COUNT(*) AS n FROM other")).rows, [{ n: "1" }])
        assert.equal((await c.query("SELECT COUNT(*) AS n FROM readings")).rows[0].n, String(4 + iteration))
        assert.deepEqual((await c.query("SELECT payload->'x'->>0 AS x FROM equipment")).rows, [
          { x: "9007199254740993" },
        ])
        await c.end()
      }
      await lab.stop()
    }
    ok = true
    console.info(
      "PASS",
      before,
      "to",
      after,
      "on",
      size,
      "node(s), Parquet, log tail, schema, projections, retry history and restart"
    )
  } finally {
    await lab.close(!ok)
  }
}
