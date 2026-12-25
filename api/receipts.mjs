import { nodeYaml } from "./node-config.mjs"
// Retain a large enough ID history to require Parquet retry files, then
// transfer it to a new voter, restart and restore into a different cluster.
import assert from "node:assert/strict"
import { execFile } from "node:child_process"
import { mkdir, writeFile } from "node:fs/promises"
import { join } from "node:path"
import { promisify } from "node:util"
import { Lab, binary, testLab, until } from "./lab.mjs"

await testLab(
  async (lab, leader) => {
    const learner = lab.nodes[3]
    const write = (n, i) => n.lp(`meter,machine=m watts=${i}i ${1735689600 + i}`, "s", "lab", "key-" + i)
    const check = async (n) => {
      const start = await n.status()
      await write(n, 0)
      await write(n, 1000)
      await write(n, 1100)
      assert.equal((await n.status()).commit_index, start.commit_index)
      const changed = await fetch(n.http + "/write?db=lab&precision=s", {
        method: "POST",
        headers: { "Idempotency-Key": "key-0" },
        body: "meter,machine=m watts=42i 1735689600",
      })
      assert.equal(changed.status, 409, await changed.text())
      const c = await n.pg()
      assert.equal((await c.query("SELECT count(*) n FROM meter")).rows[0].n, "1101")
      await c.end()
    }
    for (let i = 0; i < 1100; i += 10) {
      await Promise.all(Array.from({ length: 10 }, (_, k) => write(leader, i + k)))
    }
    await leader.control("checkpoint")
    const footprint = await leader.control("footprint")
    assert.equal(footprint.retryRows, 1100)
    assert(footprint.retryParquetBytes > 0)
    await write(leader, 1100)
    await leader.control("checkpoint")
    await check(leader)
    await learner.start()
    await until(() => learner.status())
    let voters = [1, 2, 3]
    const change = async (action, node = learner) => {
      const r = await fetch(leader.admin + "/cluster/membership", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          cluster_id: leader.config.cluster_id,
          expected_voters: voters,
          node_id: node.id,
          action,
        }),
        signal: AbortSignal.timeout(60000),
      })
      const body = await r.json()
      assert.equal(r.status, 200, JSON.stringify(body))
      voters = body.voters
      return body
    }
    await change("learn")
    await until(
      async () => (await learner.status()).checkpoint_index >= footprint.index,
      30000,
      "receipt snapshot"
    )
    const promoted = await change("promote")
    assert(promoted.fingerprint)
    assert.deepEqual(voters, [1, 2, 3, 4])
    await lab.ready()
    assert.equal((await learner.control("footprint")).retryRows, 1101)
    await check(learner)
    const removed = lab.live().find((n) => n !== leader && n !== learner)
    await change("remove", removed)
    assert.equal(voters.length, 3)
    await removed.kill()
    await lab.ready()
    const survivors = lab.live()
    await lab.stop()
    await Promise.all(survivors.map((n) => n.start()))
    await lab.ready()
    for (const n of survivors) await check(n)
    console.info(
      "PASS 1,101 retry IDs from Parquet and manifest after learner transfer, four-voter expansion, removal and restart"
    )
    const backupPath = join(lab.dir, "retry.mdbpack")
    const res = await fetch(learner.admin + "/cluster/backup", { method: "POST" })
    assert.equal(res.status, 200)
    await writeFile(backupPath, Buffer.from(await res.arrayBuffer()))
    const target = await Lab.create({ size: 1 })
    let ok = false
    try {
      const single = target.nodes[0]
      await mkdir(single.dir, { recursive: true })
      const path = join(single.dir, "node.yaml")
      await writeFile(path, nodeYaml(single.config))
      await promisify(execFile)(binary, ["restore", "--backup", backupPath, "--config", path], {
        windowsHide: true,
        timeout: 60000,
      })
      await single.start()
      await target.ready()
      const fp = await single.control("footprint")
      assert.equal(fp.retryRows, 0)
      assert.equal(fp.retryParquetBytes, 0)
      assert.equal(fp.liveRows, 1101)
      await single.lp("meter,machine=m watts=42i 1735689600", "s", "lab", "key-0")
      assert.equal((await single.control("footprint")).retryRows, 1)
      ok = true
      console.info("PASS isolated restore retains data and excludes all source retry receipts")
    } finally {
      await target.close(!ok)
    }
  },
  { extras: 1, settings: { checkpoint_interval: 10000, retained_logs: 2 } }
)
