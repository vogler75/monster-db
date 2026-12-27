// Planned handover, slow snapshots, mixed versions and election timing of a
// majority cluster. Requires a server built with --features test-controls.
import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { readFile } from "node:fs/promises"
import { join } from "node:path"
import { setTimeout as delay } from "node:timers/promises"
import { testLab, until } from "./lab.mjs"

const only = process.argv.slice(2)
const names = ["--handover", "--snapshot", "--version", "--election"]
assert(only.every((s) => names.includes(s)))
const enabled = (name) => !only.length || only.includes(name)
const log = (n) => readFile(join(n.dir, "server.log"), "utf8")
const matches = async (n, expr) => [...(await log(n)).matchAll(expr)].length
const TRANSFER =
  "mutation Move($input:TransferLeadership!){transferLeadership(input:$input){leaderId previousLeaderId term}}"
const move = (n, from, to) =>
  n.graphql(TRANSFER, {
    input: {
      clusterId: n.config.cluster_id,
      expectedLeaderId: String(from.id),
      targetNodeId: String(to.id),
    },
  })
const same = (nodes) =>
  until(
    async () => {
      const all = await Promise.all(nodes.map((n) => n.control("fingerprint")))
      return all.every((x) => x.index === all[0].index && x.hash === all[0].hash)
    },
    30000,
    "equal replicas",
    250
  )

async function handover(lab, leader) {
  const nodes = lab.initial
  const other = nodes.filter((n) => n !== leader)
  // Requests that must not move anything.
  const denied = async (from, to, code, cluster = leader.config.cluster_id) => {
    const input = {
      clusterId: cluster,
      expectedLeaderId: String(from),
      targetNodeId: String(to),
    }
    const answer = await other[0].graphql(TRANSFER, { input })
    assert.equal(answer.errors?.[0].extensions.code, code, JSON.stringify(answer))
  }
  await denied(leader.id, 9, "22023")
  await denied(other[0].id, other[1].id, "REVISION_CONFLICT")
  await denied(leader.id, other[0].id, "22023", "unrelated")

  // Write through every node during the handovers. Only count acknowledged rows.
  const setup = await leader.pg()
  await setup.query("CREATE TABLE moved (id TEXT PRIMARY KEY)")
  await setup.end()
  const acknowledged = []
  const failures = []
  let slowest = 0
  let running = true
  const writers = nodes.flatMap((n) =>
    [1, 2, 3].map(async (w) => {
      const c = await n.pg()
      for (let i = 0; running; i++) {
        const id = [n.id, w, i].join("-")
        const begun = performance.now()
        try {
          await c.query("INSERT INTO moved VALUES ($1)", [id])
          acknowledged.push(id)
        } catch (e) {
          failures.push(e.code + " " + e.message)
        }
        slowest = Math.max(slowest, performance.now() - begun)
      }
      await c.end()
    })
  )
  const rounds = 6
  let current = leader
  try {
    for (let i = 0; i < rounds; i++) {
      await delay(400)
      const next = nodes[nodes.indexOf(current) === 2 ? 0 : nodes.indexOf(current) + 1]
      // Alternate between asking the leader and another voter.
      const answer = await move(i % 2 ? current : next, current, next)
      assert(!answer.errors, JSON.stringify(answer.errors))
      assert.equal(answer.data.transferLeadership.leaderId, String(next.id))
      // Repeating a request after a lost answer changes nothing.
      if (i === 0) {
        const again = await until(
          async () => {
            const repeated = await move(next, current, next)
            return !repeated.errors && repeated
          },
          3000,
          "repeated request"
        )
        assert.equal(again.data.transferLeadership.leaderId, String(next.id))
      }
      current = next
    }
    await delay(400)
  } finally {
    running = false
    await Promise.all(writers)
  }
  await same(nodes)
  const c = await current.pg()
  const stored = new Set((await c.query("SELECT id FROM moved")).rows.map((r) => r.id))
  await c.end()
  assert.deepEqual(
    acknowledged.filter((id) => !stored.has(id)),
    [],
    "lost acknowledged writes"
  )
  assert(acknowledged.length > 200)
  console.info("PASS handover under load", {
    rounds,
    acknowledged: acknowledged.length,
    failed: failures.length,
    slowest: Math.round(slowest),
    reasons: [...new Set(failures)],
  })

  // A target that cannot follow is refused, and the leader stays.
  const target = nodes.find((n) => n !== current)
  await target.control("isolate")
  const refused = await move(current, current, target)
  assert.equal(refused.errors?.[0].extensions.code, "UNAVAILABLE")
  await current.lp("after,device=x v=1i 1")
  await target.control("connect")
  await lab.ready()
  console.info("PASS unreachable voter refused")
}

async function snapshot(lab, leader) {
  const lagging = lab.initial.find((n) => n !== leader)
  await leader.lp("m,k=a v=0i 1")
  await lab.ready()
  await lagging.control("slow-verify")
  const installs = /installing a snapshot from the leader/g
  // Raft purges its log in the background. Repeat the outage if the node could
  // still catch up from the log. Write one file per day of a time series.
  const days = 10
  for (let round = 0; !(await matches(lagging, installs)); round++) {
    assert(round < 4, "the leader kept its log")
    await lagging.control("isolate")
    for (let i = 0; i < 20; i++)
      await leader.lp(
        Array.from({ length: days }, (_, d) => "m,k=a v=" + i + "i " + (d * 86400 + i)).join("\n")
      )
    await leader.control("compact")
    await delay(1000)
    await lagging.control("connect")
    await until(async () => await matches(lagging, installs), 5000, "snapshot").catch(() => {})
  }
  const begun = performance.now()
  // Lose the link for longer than the leader tolerates. The work goes on.
  await delay(1500)
  await lagging.control("isolate")
  await delay(6500)
  await lagging.control("connect")
  await until(async () => /snapshot installed/.test(await log(lagging)), 40000, "slow installation")
  const elapsed = Math.round(performance.now() - begun)
  assert(elapsed > 8000, "faster than the stall limit of the test build: " + elapsed)
  await lagging.control("fast-verify")
  await lab.ready()
  await same(lab.initial)
  // A new leader may send its own snapshot later. The first one ran only once.
  const [first] = (await log(lagging)).split("snapshot installed")
  assert.equal([...first.matchAll(installs)].length, 1, "the installation started again")
  assert.equal(await matches(lagging, /snapshot installation failed/g), 0)
  console.info("PASS slow snapshot installation survives a lost link", { elapsed })
}

async function versions(lab, leader) {
  const nodes = lab.initial
  const odd = nodes.find((n) => n !== leader)
  const rest = nodes.filter((n) => n !== odd)
  await odd.control("other-version")
  const listed = async (n) => (await n.status()).incompatible_peers
  await until(
    async () => (await listed(leader))[odd.id] === "0.0.0-test" && Object.keys(await listed(odd)).length > 0,
    10000,
    "refused peer"
  )
  // The matching majority continues, the other voter receives nothing.
  await until(
    async () => {
      const r = await fetch(leader.http + "/write?db=lab&precision=s", {
        method: "POST",
        body: "mixed,device=x v=1i 1",
      })
      return r.status === 204
    },
    10000,
    "majority of one version"
  )
  const { applied_index } = await leader.status()
  await delay(1500)
  assert((await odd.status()).applied_index < applied_index)
  await assert.rejects(odd.lp("mixed,device=x v=2i 2"))
  const { cluster } = await leader.data("{cluster{quorum nodes{id health version}}}")
  assert.equal(cluster.quorum, "AVAILABLE")
  const shown = cluster.nodes.find((n) => n.id === String(odd.id))
  assert.equal(shown.health, "INCOMPATIBLE")
  assert.equal(shown.version, "0.0.0-test")
  const refusals = /ERROR .*refusing a peer with another MonsterDB version.*peer_version="?0\.0\.0-test/g
  assert.equal(await matches(leader, refusals), 1, "one log message per change")
  if (process.env.MDB_CLUSTER_UI) await dashboard(leader, odd)

  // The coordinated restart with one version brings everything back.
  await Promise.all(nodes.map((n) => n.kill()))
  await Promise.all(nodes.map((n) => n.start()))
  await lab.ready()
  await same(nodes)
  for (const n of nodes) assert.deepEqual(await listed(n), {})
  assert.equal(rest.length, 2)
  console.info("PASS another version refused, reported and replaced")
}
async function openPage(n, run) {
  const { chromium } = await import("playwright-core")
  const browser = await chromium.launch({
    executablePath: process.env.CHROME_PATH || "C:/Program Files/Google/Chrome/Application/chrome.exe",
    headless: true,
  })
  try {
    const page = await browser.newPage()
    const errors = []
    page.on("pageerror", (e) => errors.push(e.message))
    await page.goto(n.admin + "/ui/")
    await run(page)
    assert.deepEqual(errors, [])
  } finally {
    await browser.close()
  }
}
const dashboard = (n, odd) =>
  openPage(n, async (page) => {
    await page
      .locator("#notice")
      .getByText("Node " + odd.id + " runs MonsterDB 0.0.0-test", { exact: false })
      .waitFor({ timeout: 15000 })
    console.info("PASS dashboard names the refused version")
  })

async function election(lab, leader) {
  const nodes = lab.initial
  if (process.env.MDB_CLUSTER_UI) {
    const next = nodes.find((n) => n !== leader)
    await openPage(leader, async (page) => {
      await page.getByRole("button", { name: "Move leadership", exact: true }).click({ timeout: 15000 })
      const dialog = page.locator("#dialog")
      await dialog.getByRole("combobox").selectOption(String(next.id))
      await dialog.getByRole("button", { name: "Move leadership", exact: true }).click()
      await dialog.waitFor({ state: "hidden", timeout: 15000 })
    })
    leader = await lab.ready()
    assert.equal(leader, next)
    console.info("PASS dashboard moves the leadership")
  }
  // A pause above the default election timeout must not cause an election.
  const { term } = await leader.status()
  await leader.control("isolate")
  await delay(1400)
  await leader.control("connect")
  await delay(1000)
  assert.equal((await lab.ready()).id, leader.id)
  assert.equal((await leader.status()).term, term)
  await leader.kill()
  const begun = performance.now()
  const next = await lab.ready(lab.live(), term + 1)
  const elapsed = Math.round(performance.now() - begun)
  assert(elapsed > 1500, "election before the configured timeout: " + elapsed)
  await next.lp("slow,device=x v=1i 1", "s", "lab", randomUUID())
  console.info("PASS configured election timing", { elapsed })
}

const settings = { checkpoint_interval: 8, retained_logs: 1 }
await Promise.all([
  enabled("--handover") && testLab(handover),
  enabled("--snapshot") && testLab(snapshot, { settings }),
  enabled("--version") && testLab(versions),
  enabled("--election") &&
    testLab(election, {
      settings: { election: { heartbeat_ms: 400, timeout_min_ms: 2400, timeout_max_ms: 4000 } },
    }),
])
