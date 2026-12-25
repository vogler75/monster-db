// Admit a fourth process while writes continue, then replace a failed member.
import assert from "node:assert/strict"
import { fixture, testLab, until } from "./lab.mjs"

await testLab(
  async (lab, leader) => {
    const [admin, old, learner, aborted] = lab.nodes.filter((n) => n !== leader)
    let voters = [1, 2, 3]
    const change = async (action, node = learner, options = {}, status = 200) => {
      const edit = {
        cluster_id: leader.config.cluster_id,
        action,
        node_id: node.id,
        expected_voters: voters,
        ...options,
      }
      const res = await fetch(admin.admin + "/cluster/membership", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(edit),
        signal: AbortSignal.timeout(60000),
      })
      const data = await res.json()
      assert.equal(res.status, status, JSON.stringify(data))
      if (res.ok) voters = data.voters
      return data
    }
    const writer = await leader.pg()
    await writer.query(
      "CREATE TABLE documents (id BIGINT PRIMARY KEY, payload JSONB, value DOUBLE PRECISION GENERATED ALWAYS AS (JSON_VALUE(payload,'$.temperature' RETURNING DOUBLE PRECISION NULL ON ERROR)) STORED)"
    )
    await writer.query(
      "INSERT INTO documents (id,payload) VALUES(7,'{\"n\":9007199254740993,\"temperature\":18.25}'),(8,'{}')"
    )
    await writer.query("DELETE FROM documents WHERE id=8")
    await leader.lp(await fixture("readings.lp"))
    for (let i = 1; i <= 16; i++) await leader.lp("other,device=x counter=" + i + "i " + i)
    const checkpoint = await leader.control("compact")
    await learner.start()
    await until(async () => !!(await learner.status()), 10000, "learner socket")
    await change("learn", learner, { cluster_id: "unrelated" }, 403)
    await change("promote", learner, {}, 400)
    await change("remove", old, {}, 400)
    await aborted.start()
    await until(async () => !!(await aborted.status()), 10000, "second learner socket")
    await change("learn", aborted)
    await aborted.kill()
    const removed = await change("remove", aborted)
    assert.deepEqual(removed.voters, [1, 2, 3])
    await change("remove", aborted, {}, 400)
    console.info("PASS abandoned learner removed while offline, original quorum unchanged")
    const admitted = await change("learn")
    assert.equal(admitted.node_id, 4)
    assert.deepEqual(admitted.voters, [1, 2, 3])
    for (let i = 17; i <= 22; i++) await leader.lp("other,device=x counter=" + i + "i " + i)
    await until(
      async () => {
        const s = await learner.status()
        return (
          s.checkpoint_index >= checkpoint.checkpoint_index &&
          s.applied_index >= admitted.committed_index &&
          !s.ready
        )
      },
      30000,
      "learner snapshot"
    )
    await assert.rejects(learner.lp("other,device=x counter=999i 999"))
    await assert.rejects(learner.influx("SHOW MEASUREMENTS"))
    const checked = await change("verify")
    assert(checked.comparison_index >= admitted.committed_index)
    assert.equal(checked.fingerprint, (await learner.control("fingerprint")).hash)
    console.info("Snapshot and tail verified at", checked.comparison_index)
    await old.kill()
    await leader.lp("other,device=x counter=23i 23")
    const promotion = await change("promote", learner, { replace_id: old.id })
    assert.equal(promotion.voters.length, 3)
    assert(!promotion.voters.includes(old.id))
    assert(promotion.voters.includes(4))
    assert(promotion.comparison_index > checked.comparison_index)
    await lab.ready()
    const check = async () => {
      const pg = await learner.pg()
      const rows = (await pg.query("SELECT id, payload->>'n' AS n, value FROM documents")).rows
      assert.deepEqual(rows, [{ id: "7", n: "9007199254740993", value: 18.25 }])
      const count = (await pg.query("SELECT COUNT(*) AS n FROM other")).rows[0].n
      assert.equal(count, "23")
      assert.equal(
        (await learner.influx((await fixture("rollup.influxql")).trim())).results[0].series[0].values[0][1],
        21
      )
      await pg.end()
    }
    await check()
    await leader.kill()
    await lab.ready()
    await learner.lp("after,device=x v=4i 42")
    await check()
    await lab.stop()
    const active = lab.nodes.filter((n) => n !== old && n !== aborted)
    await Promise.all(active.map((n) => n.start()))
    await lab.ready()
    for (const node of active) {
      assert.deepEqual((await node.status()).voters, voters)
      assert.equal((await node.influx("SELECT v FROM after")).results[0].series[0].values[0][1], 4)
    }
    await check()
    console.info("PASS non-voting learner, separate verification, voter replacement, failover and restart")
  },
  { extras: 2, settings: { checkpoint_interval: 8, retained_logs: 1 } }
)
