// Run once per test-controls binary. Optionally reopen the stopped lab with
// MDB_UPGRADE_BIN. Instrument the older binary with the same scan_stats counters.
import assert from "node:assert/strict"
import { readFile } from "node:fs/promises"
import { join, resolve } from "node:path"
import { setTimeout as delay } from "node:timers/promises"
import { testLab, until } from "./lab.mjs"
import { measure, now, publish, quick, resources, restart, round, timed } from "./bench-lab.mjs"

const points = quick ? 35000 : 100000
const rounds = quick ? 2 : 5
const wide = quick ? 200 : 20000
// Snapshot installation is confirmed from the receiving process log.
process.env.RUST_LOG = "warn,monsterdb::replication::install=info"
const settings = { checkpoint_interval: 10000, retained_logs: 1 }
const report = { points, rounds, wide, day: [], updates: [] }
async function load(node, start, batch = 5000) {
  for (let i = start; i < start + points; i += batch) {
    await node.lp(
      Array.from({ length: batch }, (_, j) => {
        const k = i + j
        return `m,k=t${k % 1000} v=${k}i ${Math.floor(k / 1000)}`
      }).join("\n")
    )
  }
}
async function checkpoint(lab, node, write) {
  const before = (await node.status()).checkpoint_index
  await write()
  assert.equal((await node.status()).checkpoint_index, before, "automatic checkpoint during load")
  const sample = await resources(lab, () => node.control("checkpoint", 135000), 20)
  const footprint = await node.control("footprint")
  const result = { ms: sample.ms, samples: sample.samples, ...sample.perNode[0], footprint }
  assert(result.parquetFilesPublished > 0, "missing publication counters")
  console.info("Checkpoint", result.ms, result.parquetFilesPublished, result.parquetBytesWritten)
  return result
}
const total = points * rounds
async function verify(pg) {
  assert.equal(Number((await pg.query("SELECT count(*) AS n FROM m")).rows[0].n), total)
  assert.equal(Number((await pg.query("SELECT count(*) AS n FROM docs")).rows[0].n), wide)
  assert.equal(
    Number((await pg.query("SELECT count(*) AS n FROM items WHERE v=" + rounds)).rows[0].n),
    points
  )
}
await testLab(
  async (lab, node) => {
    const { applySettings } = await node.data(`mutation { applySettings(input:{
    requestId:"flush",draft:{target:{scope:NODE,nodeId:"1"},expectedRevision:"1",
    changes:[{key:FLUSH_BATCH_BYTES,value:"134217728"}]}}){state issues{message}} }`)
    assert.equal(applySettings.state, "APPLIED", JSON.stringify(applySettings))
    await node.control("checkpoint")
    for (let i = 0; i < rounds; i++)
      report.day.push(await checkpoint(lab, node, () => load(node, i * points)))
    report.dayTotal = Object.fromEntries(
      ["parquetFilesPublished", "parquetSyncs", "parquetBytesWritten", "ioWriteBytes", "ms"].map((key) => [
        key,
        round(report.day.reduce((sum, c) => sum + c[key], 0)),
      ])
    )
    const pg = await node.pg()
    const read = async (sql) => Number((await pg.query(sql)).rows[0].n)
    const last = total / 1000 - 1
    const at = (s) => `TIMESTAMPTZ '${new Date(s * 1000).toISOString()}'`
    report.lookupMs = await measure(
      () => read(`SELECT v AS n FROM m WHERE k='t7' AND time=${at(last)}`),
      last * 1000 + 7
    )
    const recent = `time>=${at(last - 4)}`
    report.windowMs = await measure(
      () => read(`SELECT sum(v) AS n FROM m WHERE k='t7' AND ${recent}`),
      5 * ((last - 2) * 1000 + 7)
    )
    report.allSeriesMs = await measure(
      () => read(`SELECT sum(v) AS n FROM m WHERE ${recent}`),
      5000 * (total - 2500.5)
    )
    await pg.query("CREATE TABLE items (id INT PRIMARY KEY, v INT)")
    for (let i = 0; i < points; i += 1000)
      await pg.query(
        "INSERT INTO items VALUES " + Array.from({ length: 1000 }, (_, j) => `(${i + j},0)`).join(",")
      )
    await node.control("checkpoint")
    for (let i = 1; i <= rounds; i++)
      report.updates.push(
        await checkpoint(lab, node, async () => {
          for (let j = 0; j < points; j += 5000)
            await pg.query(`UPDATE items SET v=${i} WHERE id>=${j} AND id<${j + 5000}`)
        })
      )
    report.largeValues = await checkpoint(lab, node, async () => {
      await pg.query("CREATE TABLE docs (id INT PRIMARY KEY, label TEXT, payload JSONB)")
      let seed = 42
      const data = () => {
        const b = Buffer.alloc(2304)
        for (let j = 0; j < b.length; j++) {
          seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
          b[j] = seed >>> 24
        }
        return b.toString("base64")
      }
      for (let i = 0; i < wide; i += 50)
        await pg.query(
          "INSERT INTO docs VALUES " +
            Array.from({ length: 50 }, (_, j) => `(${i + j},'${data()}','{"x":"${data()}"}')`).join(",")
        )
    })
    const started = await restart(lab)
    report.startupMs = started.ms
    await verify(await node.pg())
    if (process.env.MDB_UPGRADE_BIN) {
      await lab.stop()
      const start = now()
      await node.start(false, { preserveConfig: true, executable: resolve(process.env.MDB_UPGRADE_BIN) })
      await lab.ready()
      report.upgradeMs = round(now() - start)
      await verify(await node.pg())
    }
  },
  { size: 1, settings }
)

await testLab(
  async (lab, node) => {
    const follower = lab.live().find((n) => n !== node)
    await follower.control("isolate")
    await load(node, 0, 500)
    await node.control("compact")
    const index = (await node.status()).checkpoint_index
    await delay(1000) // Allow Raft to purge the log before reconnecting.
    const transfer = await timed(async () => {
      await follower.control("connect")
      await until(
        async () => (await follower.status()).checkpoint_index >= index,
        60000,
        "installed checkpoint",
        20
      )
    })
    assert.match(await readFile(join(follower.dir, "server.log"), "utf8"), /snapshot installed/)
    assert.equal(Number((await (await follower.pg()).query("SELECT count(*) AS n FROM m")).rows[0].n), points)
    report.transfer = { ms: round(transfer.ms), footprint: await follower.control("footprint") }
  },
  // Keep the isolated follower from starting an election during the load.
  {
    settings: {
      ...settings,
      checkpoint_interval: 256,
      election: { heartbeat_ms: 150, timeout_min_ms: 15000, timeout_max_ms: 20000 },
    },
  }
)
await publish("bench-checkpoints", report)
