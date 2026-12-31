// Real processes only, built with --features test-controls.
import assert from "node:assert/strict"
import { execFile } from "node:child_process"
import { mkdir, readFile, readdir, writeFile } from "node:fs/promises"
import { join } from "node:path"
import { promisify } from "node:util"
import { Lab, binary, testLab, until } from "./lab.mjs"
import { nodeYaml } from "./node-config.mjs"
import { account, restart } from "./bench-lab.mjs"

// Snapshot installation is confirmed from the receiving process log.
process.env.RUST_LOG = "warn,monsterdb::replication::install=info"
const settings = { index_memory_bytes: 1 << 20 }
const size = 5000
const epoch = 1735689600
const batch = (minute) =>
  Array.from(
    { length: size },
    (_, i) => `m,k=t${i % 100} v=${i}i ${epoch + minute * 60 + Math.floor(i / 100)}`
  ).join("\n")
const log = (n) => readFile(join(n.dir, "server.log"), "utf8")
const moved = (n, rows) =>
  until(async () => (await n.control("footprint")).slicedRows >= rows, 30000, "published slice")
async function check(n, minutes) {
  const c = await n.pg()
  try {
    const sql = (await c.query("SELECT k,count(*) AS n,sum(v)::bigint AS s FROM m GROUP BY k ORDER BY k"))
      .rows
    assert.equal(sql.length, 100)
    for (const { k, n, s } of sql) {
      assert.equal(Number(n), 50 * minutes)
      assert.equal(Number(s), (Number(k.slice(1)) + 2450) * 50 * minutes)
    }
    const influx = (
      await n.influx(
        `SELECT sum(v) FROM m WHERE k='t7' AND time >= ${epoch}s AND time < ${epoch + minutes * 60}s GROUP BY time(1m)`
      )
    ).results[0]
    assert.deepEqual(
      influx.series[0].values,
      Array.from({ length: minutes }, (_, i) => [(epoch + i * 60) * 1000, 2457 * 50])
    )
    const params = new URLSearchParams({ query: 'm_v{k="t7"}', time: String(epoch + 49) })
    const prom = await (
      await fetch(n.http + "/api/v1/query?" + params, { signal: AbortSignal.timeout(10000) })
    ).json()
    assert.equal(Number(prom.data.result[0].value[1]), 4907)
    return { sql, influx, prom: prom.data }
  } finally {
    await c.end()
  }
}
async function restore(source, expected) {
  const res = await fetch(source.admin + "/cluster/backup", { method: "POST" })
  assert.equal(res.status, 200)
  const backup = join(source.dir, "backup.mdbpack")
  await writeFile(backup, Buffer.from(await res.arrayBuffer()))
  const lab = await Lab.create({ settings })
  try {
    const [first, ...peers] = lab.nodes
    await mkdir(first.dir, { recursive: true })
    const config = join(first.dir, "node.yaml")
    await writeFile(config, nodeYaml(first.config))
    await promisify(execFile)(binary, ["restore", "--config", config, "--backup", backup], {
      windowsHide: true,
    })
    await Promise.all(lab.nodes.map((n) => n.start()))
    await lab.ready()
    for (const peer of peers)
      await until(async () => /snapshot installed/.test(await log(peer)), 30000, "snapshot")
    for (const n of lab.nodes) {
      await moved(n, 2 * size)
      assert.deepEqual(await check(n, 2), expected)
    }
  } finally {
    await lab.close()
  }
}
// A new point and a correction in a minute already moved to a slice.
// Reading the newest point should need only its indexed key. A short
// window crossing the slice boundary should read pages, not an entire
// row group's dictionary of distinct floating point values.
await testLab(
  async (_, n) => {
    const rows = 60000
    let seed = 42
    const lines = Array.from({ length: rows }, (_, i) => {
      seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
      return `m,k=t${i % 1000} v=${seed / 2 ** 32} ${100 * Math.floor(i / 1000)}`
    })
    await n.lp(lines.join("\n"), "ms")
    await moved(n, rows)
    await n.lp("m,k=t7 v=2.0 6000\nm,k=t7 v=3.0 5900\nm,k=t8 v=4.0 100", "ms")
    const pg = await n.pg()
    const read = (sql) => account(n, async () => (await pg.query(sql)).rows)
    const newest = await read("SELECT time,v FROM m WHERE k='t7' ORDER BY time DESC LIMIT 1")
    assert.deepEqual(newest.value, [{ time: new Date(6000), v: 2 }])
    const recent = await read(
      "SELECT count(v) AS n, max(v) AS high FROM m WHERE k='t7' AND time >= TIMESTAMPTZ '1970-01-01T00:00:01.100Z'"
    )
    assert.deepEqual(recent.value, [{ n: "50", high: 3 }])
    assert.equal(newest.stats.files, 0)
    assert.equal(newest.stats.keysExamined, 1)
    assert.equal(recent.stats.files, 1)
    assert(recent.stats.parquetBytesRead < 128 * 1024, JSON.stringify(recent.stats))
    // A late indexed point alone cannot exclude newer stored rows.
    const late = await read("SELECT time FROM m WHERE k='t8' ORDER BY time DESC LIMIT 1")
    assert.deepEqual(late.value, [{ time: new Date(5900) }])
    const older = await read("SELECT time FROM m WHERE k='t7' ORDER BY time ASC LIMIT 1")
    assert.deepEqual(older.value, [{ time: new Date(0) }])
    const offset = await read("SELECT v FROM m WHERE k='t7' ORDER BY time DESC LIMIT 1 OFFSET 1")
    assert.deepEqual(offset.value, [{ v: 3 }])
    console.info("PASS recent single-tag reads across a slice boundary")
  },
  { size: 1, settings: { index_memory_bytes: 12 << 20 } }
)

let expected
await testLab(
  async (_, n) => {
    await n.lp(batch(0))
    await n.lp(batch(1))
    assert.equal((await n.control("footprint")).sliceCount, 0)
    expected = await check(n, 2)
  },
  { size: 1 }
)
await testLab(
  async (lab, n) => {
    await n.control("fail-slice-full")
    await n.lp(batch(0))
    await until(
      async () => /cannot move rows out of the memory index/.test(await log(n)),
      10000,
      "storage full"
    )
    await check(n, 1)
    await moved(n, size)
    await n.lp(batch(1))
    await moved(n, 2 * size)
    assert.deepEqual(await check(n, 2), expected)
    await restart(lab)
    assert.deepEqual(await check(n, 2), expected)
    await restore(n, expected)
    console.info("PASS disk-full retry, restart, restore and snapshot installation")
  },
  { size: 1, settings }
)

for (const active of [false, true]) {
  const profile = active
    ? { profile: "local-active-active", active_active: { catalog_owner: 1, ack_timeout_ms: 2000 } }
    : { profile: "local-pair", pair: { ack_timeout_ms: 2000 } }
  const lab = await Lab.create({ size: 2, settings: { ...settings, ...profile } })
  try {
    const [a, b] = lab.nodes
    const sync = () =>
      until(
        async () => {
          const states = await Promise.all(
            lab.nodes.map(async (n) =>
              active ? (await n.status()).activeActive : (await n.data("{redundancy{state}}")).redundancy
            )
          )
          return states.every((s) =>
            active ? s.state === "VERIFIED" && s.queuedBytes === "0" : s.state === "IN_SYNC"
          )
        },
        60000,
        "synchronized replicas",
        200
      )
    await a.start(true)
    if (!active) await until(async () => (await a.data("{redundancy{writable}}")).redundancy.writable)
    await b.start(active)
    await sync()
    if (active) {
      const owner = await a.pg()
      await owner.query(
        "CREATE TIMESERIES TABLE m(time TIMESTAMPTZ NOT NULL,k TEXT NOT NULL,v BIGINT) TIME time TAGS(k)"
      )
      await owner.end()
      await sync()
    }
    await a.lp(batch(0))
    await sync()
    await (active ? b : a).lp(batch(1))
    await sync()
    for (const n of lab.nodes) {
      await moved(n, 2 * size)
      assert.deepEqual(await check(n, 2), expected)
    }
    console.info("PASS", profile.profile)
  } finally {
    await lab.close()
  }
}

for (const fault of [
  ...Array.from({ length: 5 }, (_, i) => "crash-slice-file-" + (i + 1)),
  "crash-before-footer",
  "crash-before-manifest",
  "crash-after-manifest",
  "crash-slice-merge",
]) {
  await testLab(
    async (lab, n) => {
      const minutes = fault === "crash-slice-merge" ? 8 : 1
      await n.control(fault)
      for (let i = 0; i < minutes; i++) {
        await n.lp(batch(i))
        if (i + 1 < minutes) await moved(n, (i + 1) * size)
      }
      await until(() => n.child.exitCode !== null, 30000, fault)
      assert.equal((await n.done).code, 86)
      if (fault.startsWith("crash-slice-file-")) {
        const files = await readdir(join(n.dir, "data", "tables"))
        assert.equal(
          files.filter((name) => name.endsWith(".parquet")).length,
          Number(fault.split("-").at(-1))
        )
      }
      await restart(lab)
      await check(n, minutes)
      await moved(n, minutes * size)
      console.info("PASS", fault)
    },
    { size: 1, settings }
  )
}
