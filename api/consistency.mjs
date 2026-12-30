// Compare every visible key, measurement field and generated value against an
// independent model under mixed traffic. Only successful COMMITs enter the
// oracle. Ambiguous writes are tested separately in recovery and bench-ledger.
import assert from "node:assert/strict"
import { testLab, until } from "./lab.mjs"
import { align, persist, restart } from "./bench-lab.mjs"

let seed = Number(process.env.MDB_SEED ?? 19781210) >>> 0
const rounds = Number(process.env.MDB_ROUNDS ?? 24)
assert(Number.isInteger(rounds) && rounds >= 6 && rounds <= 600)
const random = (n) => {
  seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
  return Math.floor((seed * n) / 2 ** 32)
}
console.info("Mixed workload seed", seed, "rounds", rounds)
const baseline = 1735689600
const model = {
  balances: Array(12).fill(10000),
  transfers: new Map(),
  points: new Map(),
  conflicts: 0,
  rolledBack: 0,
  lines: 0,
}
async function initialize(c) {
  await c.query("CREATE TABLE balances(id INT PRIMARY KEY, balance BIGINT NOT NULL)")
  await c.query(
    "CREATE TABLE ledger(id INT PRIMARY KEY, debit INT, credit INT, details JSONB NOT NULL, amount INT GENERATED ALWAYS AS (JSON_VALUE(details,'$.amount' RETURNING INTEGER ERROR ON EMPTY ERROR ON ERROR)) STORED)"
  )
  await c.query("INSERT INTO balances VALUES " + model.balances.map((x, i) => `(${i},${x})`).join(","))
  await c.query(`CREATE TIMESERIES TABLE sensor(
    measured TIMESTAMPTZ NOT NULL, machine TEXT NOT NULL, zone TEXT,
    payload JSONB, rpm BIGINT, temp INT GENERATED ALWAYS AS
      (JSON_VALUE(payload,'$.temp' RETURNING INTEGER NULL ON EMPTY ERROR ON ERROR)) STORED
    ) TIME measured TAGS(machine,zone)`)
}
function packet(round, worker) {
  const updates = [],
    lines = []
  for (let j = 0; j < 64; j++) {
    const machine = "m" + (worker * 3 + random(3)),
      zone = random(3) === 0 ? null : "r" + random(2)
    const sec = [-86401, -1, 0, baseline, baseline + 86400][random(5)] + random(5)
    const fields = [],
      change = {}
    if (random(3) !== 0) {
      const temp = random(500) - 100,
        id = (9007199254740993n + BigInt(round * 1000 + worker * 100 + j)).toString()
      fields.push("payload=" + JSON.stringify(`{"temp":${temp},"deviceId":${id}}`))
      Object.assign(change, { temp, id })
    }
    if (!fields.length || random(2)) {
      change.rpm = String(random(9000))
      fields.push("rpm=" + change.rpm + "i")
    }
    const tags = ["machine=" + machine]
    if (zone) tags.push("zone=" + zone)
    if (random(2)) tags.reverse()
    lines.push("sensor," + tags.join(",") + " " + fields.join(",") + " " + sec)
    updates.push({ key: JSON.stringify([machine, zone, sec]), change })
  }
  return { body: lines.join("\n"), updates }
}
async function ingest(n, round, worker, p) {
  const id = "pack-" + round + "-" + worker
  await n.lp(p.body, "s", "lab", id)
  for (const { key, change } of p.updates) {
    if (!model.points.has(key)) model.points.set(key, { temp: null, id: null, rpm: null })
    Object.assign(model.points.get(key), change)
  }
  model.lines += p.updates.length
  if (round % 4 === 0) await n.lp(p.body, "s", "lab", id)
}
async function stage(c, t) {
  await c.query("BEGIN ISOLATION LEVEL REPEATABLE READ")
  await c.query(`UPDATE balances SET balance=balance-${t.amount} WHERE id=${t.debit}`)
  await c.query(`UPDATE balances SET balance=balance+${t.amount} WHERE id=${t.credit}`)
  await c.query("INSERT INTO ledger(id,debit,credit,details) VALUES($1,$2,$3,$4)", [
    t.id,
    t.debit,
    t.credit,
    JSON.stringify({ amount: t.amount, memo: "transaction-" + t.id }),
  ])
}
async function end(c, t) {
  if (t.rollback) {
    await c.query("ROLLBACK")
    model.rolledBack++
    return "rolled back"
  }
  try {
    await c.query("COMMIT")
    model.balances[t.debit] -= t.amount
    model.balances[t.credit] += t.amount
    model.transfers.set(t.id, [t.id, t.debit, t.credit, t.amount, "transaction-" + t.id])
    return "applied"
  } catch (e) {
    assert.equal(e.code, "40001", e.message)
    model.conflicts++
    return "conflict"
  }
}
async function inspect(c) {
  const balances = await c.query("SELECT id,balance FROM balances ORDER BY id")
  const transfers = await c.query(
    "SELECT id,debit,credit,amount,details->>'memo' AS memo FROM ledger ORDER BY id"
  )
  const sensor = await c.query(
    "SELECT machine,zone,measured,temp,rpm,payload->>'deviceId' AS device_id FROM sensor"
  )
  const points = new Map()
  for (const { machine, zone, measured, temp, rpm, device_id: id } of sensor.rows) {
    const key = JSON.stringify([machine, zone, measured.getTime() / 1000])
    assert(!points.has(key), "duplicate logical point")
    points.set(key, { temp, rpm, id })
  }
  return {
    balances: balances.rows.map(({ id, balance }) => [id, Number(balance)]),
    transfers: transfers.rows.map(({ id, debit, credit, amount, memo }) => [id, debit, credit, amount, memo]),
    points,
  }
}
function expected() {
  return {
    balances: model.balances.map((x, i) => [i, x]),
    transfers: [...model.transfers.values()].sort((a, b) => a[0] - b[0]),
    points: model.points,
  }
}
async function verify(lab, clients) {
  assert.equal(
    model.balances.reduce((a, b) => a + b),
    120000
  )
  const expectedState = expected()
  for (const c of clients) assert.deepEqual(await inspect(c), expectedState)
  await until(
    async () => {
      const all = await Promise.all(lab.live().map((n) => n.control("fingerprint")))
      return all.every((x) => x.index === all[0].index && x.hash === all[0].hash)
    },
    30000,
    "replicas agree including metadata, deleted keys and receipts"
  )
}
await testLab(
  async (lab, leader) => {
    let sessions = await Promise.all(lab.live().map((n) => n.pg()))
    await initialize(sessions[0])
    for (let round = 0; round < rounds; round++) {
      const all = lab.live(),
        race = round % 3 === 0
      const tx = all.map((_, i) => ({
        id: 1 + 3 * round + i,
        debit: race ? 0 : 4 * i + random(2),
        credit: 4 * i + 2 + random(2),
        amount: random(150) + 1,
        rollback: !race && i === 2 && round % 2 === 0,
      }))
      const batches = all.map((_, i) => packet(round, i))
      const snapshot = round % 6 === 1 ? await all[2].pg() : null
      let before
      if (snapshot) {
        await snapshot.query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        before = await inspect(snapshot)
        assert.deepEqual(before, expected())
      }
      await Promise.all(sessions.map((c, i) => stage(c, tx[i])))
      const [results] = await Promise.all([
        Promise.all(sessions.map((c, i) => end(c, tx[i]))),
        Promise.all(all.map((n, i) => ingest(n, round, i, batches[i]))),
        round % 4 === 0 ? all[round % 3].control("compact") : Promise.resolve(),
      ])
      assert.equal(results.filter((x) => x === "conflict").length, race ? 2 : 0)
      if (snapshot) {
        await persist(lab, leader, "compact")
        assert.deepEqual(await inspect(snapshot), before)
        await snapshot.query("COMMIT")
        await snapshot.end()
      }
      if (round % 6 === 5 || round === rounds - 1) {
        await align(lab, leader)
        await verify(lab, sessions)
        console.info(
          "Verified round",
          round + 1,
          "all three replicas,",
          model.points.size,
          "logical points and",
          model.transfers.size,
          "committed transfers"
        )
        if (round !== rounds - 1) {
          await Promise.all(sessions.map((c) => c.end()))
          await leader.kill()
          const next = await lab.ready()
          await leader.start()
          leader = await lab.ready()
          assert.equal(leader.id, next.id)
          sessions = await Promise.all(lab.live().map((n) => n.pg()))
        }
      }
    }
    await persist(lab, leader, "compact")
    await restart(lab)
    await verify(lab, await Promise.all(lab.live().map((n) => n.pg())))
    console.info(
      "PASS after full restart,",
      model.lines,
      "input points,",
      model.transfers.size,
      "successful transfers,",
      model.conflicts,
      "conflicts,",
      model.rolledBack,
      "rollbacks"
    )
  },
  { settings: { checkpoint_interval: 32, retained_logs: 6 } }
)
