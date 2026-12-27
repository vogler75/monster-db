import { nodeYaml } from "./node-config.mjs"
// Online backup and isolated restore, with source traffic kept separate.
import assert from "node:assert/strict"
import { mkdir, readFile, writeFile } from "node:fs/promises"
import { join } from "node:path"
import { promisify } from "node:util"
import { execFile } from "node:child_process"
import { binary, Lab, fixture, testLab, until } from "./lab.mjs"

const cli = (...args) => promisify(execFile)(binary, args, { windowsHide: true, timeout: 60000 })
await testLab(async (source, leader) => {
  const pg = await leader.pg()
  await pg.query(
    "CREATE TABLE equipment (id TEXT PRIMARY KEY, payload JSONB, value DOUBLE PRECISION GENERATED ALWAYS AS (JSON_VALUE(payload, '$.t' RETURNING DOUBLE PRECISION NULL ON ERROR)) STORED)"
  )
  await pg.query("INSERT INTO equipment(id,payload) VALUES ('m','{\"t\":31.5,\"n\":9007199254740993}')")
  await leader.lp(await fixture("readings.lp"))
  await leader.lp("other,device=x counter=12i 1")
  await pg.query("CREATE TABLE machines (id TEXT PRIMARY KEY, site TEXT)")
  await pg.query("INSERT INTO machines VALUES ('M7','Hall 1')")
  await pg.query(
    "CREATE MEASUREMENT plant ON readings JOIN machines ON id = machine TAGS (site) FIELDS (temperature)"
  )
  await pg.query(
    `CREATE VIEW signals AS SELECT time, machine AS tag, 'temperature' AS type, temperature AS value FROM readings
     UNION ALL SELECT time, device, 'counter', CAST(counter AS DOUBLE PRECISION) FROM other`
  )
  await pg.query(
    "CREATE VIEW named_signals AS SELECT s.time, s.tag, m.site, s.value FROM signals s JOIN machines m ON m.id = s.tag"
  )
  await leader.persist()
  await pg.query("INSERT INTO equipment(id,payload) VALUES ('deleted','{}')")
  await pg.query("DELETE FROM equipment WHERE id='deleted'")
  const replica = source.nodes.find((n) => n !== leader)
  const response = await fetch(replica.admin + "/cluster/backup", {
    method: "POST",
    signal: AbortSignal.timeout(60000),
  })
  assert.equal(response.status, 200)
  const data = Buffer.from(await response.arrayBuffer())
  assert.equal(data.length, Number(response.headers.get("content-length")))
  const backup = join(source.dir, "backup.mdbpack")
  await writeFile(backup, data)
  const damaged = join(source.dir, "incomplete.mdbpack")
  await writeFile(damaged, data.subarray(0, data.length - 128))
  await assert.rejects(cli("verify", "--backup", damaged), /incomplete/)
  const verified = JSON.parse((await cli("verify", "--backup", backup)).stdout)
  assert(verified.verified)
  assert(verified.files >= 3)
  await pg.query("UPDATE equipment SET payload='{\"t\":42}'::jsonb")
  for (const size of [1, 3]) {
    const target = await Lab.create({ size })
    let success = false
    try {
      const primary = target.nodes[0]
      await mkdir(primary.dir, { recursive: true })
      const config = join(primary.dir, "node.yaml")
      const restore = () => cli("restore", "--config", config, "--backup", backup)
      await writeFile(config, nodeYaml({ ...primary.config, cluster_id: leader.config.cluster_id }))
      await assert.rejects(restore(), /isolated cluster ID/)
      await writeFile(config, nodeYaml(primary.config))
      await restore()
      await assert.rejects(restore(), /new data directory/)
      // No new --bootstrap here. Only node 1 has the restored files. Empty
      // peers receive their contents via the normal snapshot transfer path.
      await Promise.all(target.nodes.map((n) => n.start()))
      const restored = await target.ready()
      const checks = async () => {
        for (const n of target.nodes) {
          const c = await n.pg()
          const rows = (await c.query("SELECT id, value, payload->>'n' AS n FROM equipment")).rows
          assert.deepEqual(rows, [{ id: "m", value: 31.5, n: "9007199254740993" }])
          const joined = await c.query("SELECT site, count(temperature)::int AS n FROM plant GROUP BY site")
          assert.deepEqual(joined.rows, [{ site: "Hall 1", n: 3 }])
          const viewed = await c.query(
            "SELECT site, count(value)::int AS n FROM named_signals WHERE time < $1 GROUP BY site",
            ["2100-01-01T00:00:00Z"]
          )
          assert.deepEqual(viewed.rows, [{ site: "Hall 1", n: 3 }])
          const views = await c.query("SELECT table_name FROM information_schema.views ORDER BY 1")
          assert.deepEqual(
            views.rows.map((v) => v.table_name),
            ["named_signals", "plant", "signals"]
          )
          await c.end()
          assert.equal(
            (await n.influx((await fixture("rollup.influxql")).trim())).results[0].series[0].values[0][1],
            21
          )
        }
      }
      await checks()
      await restored.lp("other,device=x counter=13i 2")
      const writer = await restored.pg()
      await writer.query(
        "UPDATE equipment SET payload='{\"t\":31.5,\"n\":9007199254740993}'::jsonb WHERE id='m'"
      )
      await target.stop()
      await Promise.all(target.nodes.map((n) => n.start()))
      await target.ready()
      await checks()
      const original = await pg.query("SELECT value FROM equipment")
      assert.equal(original.rows[0].value, 42)
      const result = (await target.nodes.at(-1).influx("SELECT counter FROM other")).results[0].series[0]
        .values
      assert.deepEqual(result, [
        [1000, 12],
        [2000, 13],
      ])
      console.info("PASS restore into", size, "independent member(s), writes, restart and source isolation")
      success = true
    } finally {
      await target.close(!success)
    }
  }
})
