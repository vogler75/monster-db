// Failure tests require a binary built with --features test-controls.
// Each scenario uses fresh, dynamically allocated loopback listeners and disks.
import assert from "node:assert/strict"
import { readdir, readFile, writeFile, utimes } from "node:fs/promises"
import { setTimeout as delay } from "node:timers/promises"
import { join } from "node:path"
import { testLab, until, fixture } from "./lab.mjs"

async function exited(n, ms = 20000) {
  return until(() => n.child.exitCode !== null && n.done, ms, "injected failure on node " + n.id)
}
async function same(nodes) {
  return until(
    async () => {
      const all = await Promise.all(nodes.map((n) => n.control("fingerprint")))
      return all.every((s) => s.index === all[0].index && s.hash === all[0].hash) && all[0]
    },
    30000,
    "identical logical state at a common log index"
  )
}
async function restart(lab, nodes = lab.live()) {
  await Promise.all(nodes.map((n) => n.kill()))
  await Promise.all(nodes.map((n) => n.start()))
  return lab.ready(nodes)
}
async function seed(leader) {
  const c = await leader.pg()
  await c.query(
    "CREATE TABLE equipment (id TEXT PRIMARY KEY, payload JSONB, value DOUBLE PRECISION GENERATED ALWAYS AS (JSON_VALUE(payload, '$.t' RETURNING DOUBLE PRECISION NULL ON ERROR)) STORED)"
  )
  await c.query("CREATE TABLE audits (id TEXT PRIMARY KEY, raw JSON)")
  await leader.lp("points,device=other n=0i 1")
  return c
}
const original = '  { "n":2, "n":9007199254740993 } '
const payload = '{"t":31.5,"n":9007199254740993}'
const packet = "points,device=x n=7i 2\npoints,device=x n=9i 3"
async function stage(c, id = "m") {
  await c.query("BEGIN")
  await c.query("INSERT INTO equipment(id,payload) VALUES ($1,$2)", [id, payload])
  await c.query("INSERT INTO audits(id,raw) VALUES ($1,$2)", [id, original])
}
async function read(c, path, expected) {
  if (path === "SQL") {
    const rows = (
      await c.query(
        "SELECT e.id, e.value, e.payload->>'n' AS n, a.raw::text AS original FROM equipment e FULL OUTER JOIN audits a ON e.id=a.id"
      )
    ).rows
    if (expected === false) return assert.equal(rows.length, 0)
    if (expected === undefined && !rows.length) return
    assert.deepEqual(rows, [{ id: "m", value: 31.5, n: "9007199254740993", original }])
  } else {
    const rows = (await c.query("SELECT n FROM points WHERE device='x' ORDER BY time")).rows
    if (expected === false) return assert.equal(rows.length, 0)
    if (expected === undefined && !rows.length) return
    assert.deepEqual(rows, [{ n: "7" }, { n: "9" }])
  }
}
async function twoCopies(path, early) {
  await testLab(async (lab, leader) => {
    const [durable, held] = lab.live().filter((n) => n !== leader)
    const writer = await seed(leader)
    const observer = await leader.pg()
    if (path === "SQL") await stage(writer)
    const before = await same(lab.live())
    const prior = await leader.status()
    await Promise.all([durable, held].map((n) => n.control("pause-flush")))
    let answer
    const result = (path === "SQL" ? writer.query("COMMIT") : leader.lp(packet)).then(
      () => (answer = { success: true, time: performance.now() }),
      (error) => (answer = { success: false, time: performance.now(), error })
    )
    const blocked = await until(
      async () => {
        const statuses = await Promise.all([leader, durable, held].map((n) => n.status()))
        const pending = statuses[1].waiting_index
        if (
          pending <= before.index ||
          statuses[2].waiting_index !== pending ||
          statuses[0].durable_index < pending
        )
          return
        assert(statuses.every((s) => s.applied_index < pending))
        assert(statuses.slice(1).every((s) => s.durable_index < pending))
        return pending
      },
      4000,
      "both followers staged just before disk synchronization",
      10
    )
    // An independent read may wait for a read barrier. If it returns before
    // release it must still see the previous state.
    let readDone
    const inFlight = read(observer, path, false).then(
      () => (readDone = true),
      (e) => (readDone = e)
    )
    await delay(110)
    assert.equal(answer, undefined, "a single durable copy got a client response")
    assert.deepEqual(await leader.control("fingerprint"), before)
    if (readDone) assert.equal(readDone, true)
    if (early) {
      await leader.kill()
      await Promise.all([held.kill(), durable.kill()])
      assert.equal((await result).success, false)
      await Promise.all(lab.initial.map((n) => n.start()))
      await lab.ready()
    } else {
      const released = performance.now()
      await durable.control("resume-flush")
      const ack = await result
      const killedAt = performance.now()
      await leader.kill()
      assert(ack.success, ack.error?.stack)
      assert(ack.time >= released)
      assert((await durable.status()).durable_index >= blocked)
      // Destroy the third member's uncommitted transaction as well. After
      // restart it can recover the change only from the surviving disk.
      await held.kill()
      await held.start()
      const next = await lab.ready([held, durable], prior.term + 1)
      console.info(
        path,
        "ack after release",
        (ack.time - released).toFixed(1),
        "ms, leader killed, elected",
        next.id,
        "in",
        Math.round(performance.now() - killedAt),
        "ms"
      )
      await read(await next.pg(), path, true)
      await restart(lab, [durable, held])
      await read(await held.pg(), path, true)
      await leader.start()
      await lab.ready()
    }
    await inFlight
    await same(lab.live())
    for (const n of lab.live()) await read(await n.pg(), path, early ? undefined : true)
    console.info(
      "PASS",
      path,
      early
        ? "no false acknowledgment before second copy"
        : "two durable disks, immediate leader loss and restart"
    )
  })
}
async function checkpoints() {
  await testLab(
    async (lab, leader) => {
      const c = await seed(leader)
      await stage(c)
      await c.query("COMMIT")
      await leader.control("checkpoint")
      const table = "points"
      const cases = ["crash-before-footer", "crash-before-manifest", "crash-after-manifest"]
      let expected = 1
      for (const action of cases) {
        await leader.lp(table + ",device=x n=9i " + ++expected)
        await leader.control(action)
        await leader.control("compact").catch(() => {})
        assert.equal((await exited(leader)).code, 86)
        await restart(lab)
        assert.equal(
          (await readdir(join(leader.dir, "data", "tables"))).filter((s) => s.startsWith(".mdb-segment-"))
            .length,
          0
        )
        const current = await leader.pg()
        assert.equal((await current.query("SELECT COUNT(*) AS n FROM points")).rows[0].n, String(expected))
        await read(current, "SQL", true)
        console.info("PASS", action)
      }
      const tx = await leader.pg()
      await stage(tx, "not-committed")
      await restart(lab)
      await read(await leader.pg(), "SQL", true)
      await leader.control("fail-flush")
      await assert.rejects(leader.lp("points,device=bad n=99i 42"))
      await exited(leader)
      await restart(lab)
      assert.equal(
        (await (await leader.pg()).query("SELECT COUNT(*) AS n FROM points")).rows[0].n,
        String(expected)
      )
      console.info("PASS uncommitted transaction and storage-full injection")
      await leader.control("compact")
      await leader.kill()
      const files = join(leader.dir, "data", "tables")
      const names = (await readdir(files)).filter((n) => n.endsWith(".parquet"))
      assert(names.length >= 3)
      // Corrupt every segment in this disposable lab, including an active
      // checkpoint file. No valid catalog should be exposed on restart.
      for (const name of names) {
        const f = join(files, name)
        const bytes = await readFile(f)
        bytes[Math.floor(bytes.length / 2)] ^= 0x40
        await writeFile(f, bytes)
      }
      await leader.start()
      assert.notEqual((await exited(leader)).code, 0)
      assert.match(
        await readFile(join(leader.dir, "server.log"), "utf8"),
        /segment [a-f0-9]{64} failed integrity check/i
      )
      console.info("PASS startup rejected corrupt Parquet data")
    },
    { size: 1 }
  )
}
async function catchup() {
  await testLab(
    async (lab, leader) => {
      const follower = lab.live().find((n) => n !== leader)
      const c = await seed(leader)
      await same(lab.live())
      await follower.control("isolate")
      await stage(c)
      await c.query("COMMIT")
      await leader.lp(await fixture("readings.lp"))
      for (let i = 1; i <= 19; i++) {
        const rows = Array.from({ length: 200 }, (_, j) => "updates,device=y n=" + j + "i " + (i * 1000 + j))
        await leader.lp(rows.join("\n"))
      }
      await leader.control("compact")
      await follower.control("crash-in-snapshot")
      await follower.control("connect")
      assert.equal((await exited(follower, 30000)).code, 86)
      await leader.lp("updates,device=z n=98i 49999")
      await follower.kill()
      await follower.start()
      await leader.lp("updates,device=z n=99i 50000")
      await lab.ready()
      await same(lab.live())
      assert((await follower.status()).checkpoint_index > 0)
      await read(await follower.pg(), "SQL", true)
      assert.equal((await (await follower.pg()).query("SELECT COUNT(*) AS n FROM updates")).rows[0].n, "3802")
      console.info("PASS snapshot interruption after log purge, recovery and replay of concurrent writes")
    },
    { settings: { checkpoint_interval: 8, retained_logs: 1 } }
  )
}
async function commitPosition() {
  await testLab(async (lab, leader) => {
    const c = await seed(leader)
    await stage(c)
    await c.query("COMMIT")
    const { index } = await same(lab.live())
    await lab.stop()
    // The last transaction was acknowledged, but the next log append has
    // not yet carried its commit position to disk. An isolated voter can
    // neither assume the entire tail committed nor serve its earlier state.
    await leader.start()
    const status = await until(() => leader.status())
    assert.equal(status.durable_index, index)
    assert(status.applied_index < index)
    assert(!status.ready)
    await assert.rejects(leader.influx("SELECT n FROM points"), /recovering Raft log/)
    await Promise.all(lab.nodes.filter((n) => n !== leader).map((n) => n.start()))
    await lab.ready()
    await same(lab.live())
    for (const n of lab.live()) await read(await n.pg(), "SQL", true)
    console.info("PASS isolated restart withheld reads until quorum recovered the acknowledged tail")
  })
}
async function conflictingTail() {
  await testLab(async (lab, leader) => {
    const peers = lab.live().filter((n) => n !== leader)
    const writer = await leader.pg()
    await writer.query("CREATE TABLE staged (id INTEGER PRIMARY KEY)")
    const clients = await Promise.all(Array.from({ length: 5 }, () => leader.pg()))
    await Promise.all(clients.map((c, i) => c.query("BEGIN; INSERT INTO staged VALUES (" + i + ")")))
    const before = await same(lab.live())
    const prior = await leader.status()
    await Promise.all(peers.map((n) => n.control("pause-flush")))
    const results = Promise.allSettled(clients.map((c) => c.query("COMMIT")))
    const tail = await until(
      async () => {
        const current = await leader.status()
        if (current.durable_index >= before.index + clients.length) return current.durable_index
      },
      4000,
      "durable suffix on only the leader",
      10
    )
    await leader.kill()
    await Promise.all(peers.map((n) => n.kill()))
    assert((await results).every((r) => r.status === "rejected"))
    // The other two disks elect a leader with a shorter log. The old
    // leader must accept the higher term without waiting for more writes.
    await Promise.all(peers.map((n) => n.start()))
    await lab.ready(peers, prior.term + 1)
    await leader.start()
    await lab.ready()
    assert((await same(lab.live())).index < tail)
    await restart(lab)
    for (const n of lab.live()) {
      const { rows } = await (await n.pg()).query("SELECT id FROM staged")
      assert.deepEqual(rows, [])
    }
    console.info("PASS higher term replaced a longer uncommitted suffix, including after restart")
  })
}
async function lostResponse() {
  await testLab(async (lab, leader) => {
    const body = "retries,device=anon t=1.5"
    const token = "lost-response"
    await leader.control("crash-before-response")
    await assert.rejects(leader.lp(body, "ns", "lab", token))
    assert.equal((await exited(leader)).code, 86)
    await leader.kill()
    const active = await lab.ready()
    await active.lp(body, "ns", "lab", token)
    await assert.rejects(active.lp(body + "5", "ns", "lab", token), /request ID/)
    await leader.start()
    await lab.ready()
    await same(lab.live())
    assert.equal((await (await leader.pg()).query("SELECT COUNT(*) AS n FROM retries")).rows[0].n, "1")
    console.info("PASS commit lost its HTTP response, retry and mismatched replay after failover")
  })
}
async function partition() {
  await testLab(async (lab, leader) => {
    const c = await seed(leader)
    await stage(c)
    await c.query("COMMIT")
    await same(lab.live())
    const prior = (await leader.status()).term
    await leader.control("isolate")
    const majority = lab.live().filter((n) => n !== leader)
    const next = await lab.ready(majority, prior + 1)
    await next.lp(packet)
    await assert.rejects(leader.lp("points,device=x n=99i 99"))
    await assert.rejects(c.query("SELECT COUNT(*) FROM points"))
    await assert.rejects(leader.influx("SELECT n FROM points"))
    await leader.control("connect")
    await lab.ready()
    await same(lab.live())
    await read(c, "LP", true)
    console.info("PASS isolated former leader rejected current reads and writes")
  })
}
async function online() {
  const damage = async (n) => {
    const dir = join(n.dir, "data", "tables")
    const files = (await readdir(dir)).filter((f) => f.endsWith(".parquet"))
    assert.equal(files.length, 1)
    const path = join(dir, files[0])
    const b = await readFile(path)
    b[Math.floor(b.length / 2)] ^= 0x40
    await writeFile(path, b)
    // Keep length unchanged. Use a distinct modification time even on
    // filesystems with coarse timestamp resolution.
    await utimes(path, new Date(), "1234567890")
  }
  await testLab(async (lab, leader) => {
    await leader.lp(await fixture("readings.lp"))
    await leader.control("compact")
    const c = await leader.pg()
    const check = "SELECT count(*) n,sum(temperature) total FROM readings"
    const expected = (await c.query(check)).rows
    assert.equal(expected[0].n, "4")
    await damage(leader)
    await assert.rejects(c.query(check))
    assert.notEqual((await exited(leader)).code, 0)
    await leader.kill()
    const next = await lab.ready()
    assert.deepEqual((await (await next.pg()).query(check)).rows, expected)
    await next.lp("readings,machine=M7 temperature=26.0 1735689790")
    console.info("PASS checksum before live read, damaged leader stopped and survivors remained available")
  })
  await testLab(
    async (_, node) => {
      await node.lp(await fixture("readings.lp"))
      await node.control("compact")
      await damage(node)
      assert.notEqual((await exited(node)).code, 0)
      assert.match(
        await readFile(join(node.dir, "server.log"), "utf8"),
        /published Parquet segment failed integrity check/
      )
      console.info("PASS background checksum sweep detected damage without a reader")
    },
    { size: 1, settings: { scrub_seconds: 1 } }
  )
}
async function quick() {
  await testLab(
    async (_, node) => {
      const log = () => readFile(join(node.dir, "server.log"), "utf8")
      await node.lp(await fixture("readings.lp"))
      await node.control("compact")
      await node.kill()
      await node.start()
      await until(
        async () => / verified the checksums of 1 Parquet files/.test(await log()),
        20000,
        "first sweep"
      )
      assert.match(await log(), /monsterdb::storage: loaded and checked only the size of 1 Parquet files/)
      assert.doesNotMatch(await log(), /replication::machine: .*(Parquet|leftover)/)
      await node.kill()
      // Damage the writer name in the footer. The file stays readable with the
      // same size, so only the checksum can tell.
      const dir = join(node.dir, "data", "tables")
      const files = (await readdir(dir)).filter((f) => f.endsWith(".parquet"))
      assert.equal(files.length, 1)
      const path = join(dir, files[0])
      const bytes = await readFile(path)
      const at = bytes.lastIndexOf("parquet-rs")
      assert(at > 0)
      bytes[at] ^= 1
      await writeFile(path, bytes)
      await node.start()
      assert.notEqual((await exited(node)).code, 0)
      assert.match(await log(), /published Parquet segment failed integrity check/)
      // Without the same size not even a quick start succeeds.
      await node.kill()
      await writeFile(path, bytes.subarray(1))
      await node.start()
      assert.notEqual((await exited(node)).code, 0)
      assert.match(await log(), /segment [a-f0-9]{64} has \d+ bytes instead of \d+/)
      console.info("PASS quick start verified checksums in the background and rejected a changed size")
    },
    { size: 1, settings: { startup_verification: "quick" } }
  )
}
const cases = {
  sql: () => twoCopies("SQL", false),
  lp: () => twoCopies("LP", false),
  earlySQL: () => twoCopies("SQL", true),
  earlyLP: () => twoCopies("LP", true),
  checkpoints,
  catchup,
  commitPosition,
  conflictingTail,
  lostResponse,
  partition,
  online,
  quick,
}
const names = process.argv.slice(2)
for (const name of names.length ? names : Object.keys(cases)) {
  console.info("Running", name)
  await cases[name]()
}
