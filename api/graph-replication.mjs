// Real node processes. No storage paths or credentials from the host.
import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { execFile } from "node:child_process"
import { promisify } from "node:util"
import { mkdir, writeFile } from "node:fs/promises"
import { join } from "node:path"
import { nodeYaml } from "./node-config.mjs"
import { binary, Lab, until } from "./lab.mjs"
import {
  asInput,
  asOf,
  cutoff,
  minute,
  gql,
  read,
  fixture,
  home,
  ids,
  living,
  temp,
  replay,
  averages,
  script,
  setup,
} from "./graph-lab.mjs"

const edit = (n, changes) => read(n, "ApplyGraph", { requestId: randomUUID(), ...asInput(changes) })
const commit = async (n, changes) => {
  const result = await edit(n, changes)
  assert.equal(result.state, "APPLIED", JSON.stringify(result))
  return result.graph
}
const info = (n, graphId = "home") => gql(n, "Graph", { databaseId: "db-lab", graphId })
const selected = async (n, at, selectors = [living]) =>
  ids(await read(n, "ResolveGraph", { selectors, asOf: at }))
const move = () => fixture("move")
async function check(n) {
  assert.deepEqual(await selected(n, asOf), ["h1", "p3", "t1"])
  assert.deepEqual(await selected(n, cutoff), ["p3"])
  const result = await read(n, "ResolveGraph", { selectors: [living, temp], combine: "ALL", ...minute })
  const pg = await n.pg()
  assert.deepEqual(averages(await replay(pg, result.templates[1])), [["t1", 1, 20]])
  await pg.end()
}
async function deny(n, changes) {
  try {
    const r = await edit(n, changes)
    assert.equal(r.state, "REJECTED", JSON.stringify(r))
  } catch (e) {
    assert.match(
      e.message,
      /forbidden|passive|unavailable|writable|catalog owner|read.only|leader|25006|42501|write.*denied|writer|NOT_WRITABLE/i
    )
  }
}
async function run(size, settings, test) {
  const lab = await Lab.create({
    size,
    controls: true,
    settings: { checkpoint_interval: 8, retained_logs: 1, ...settings },
  })
  try {
    await test(lab, ...lab.nodes)
  } finally {
    await lab.close()
  }
}
async function majority(lab) {
  const leader = await lab.start()
  const pg = await setup(leader)
  await pg.end()
  const b = lab.nodes.find((n) => n !== leader)
  // GraphQL on any healthy voter routes writes through the elected leader.
  await commit(b, {
    graphId: "functions",
    expectedRevision: "1",
    renames: [{ id: "temp", name: "Temperature" }],
  })
  assert.notEqual((await info(leader, "functions")).revision, "1")
  await leader.persist()
  await leader.kill()
  const next = await lab.ready()
  assert.deepEqual(await selected(next, cutoff), ["h1", "p3", "t1"])
  await commit(next, await move())
  for (let i = 0; i < 9; i++) {
    const d = await info(next)
    await commit(next, {
      graphId: "home",
      expectedRevision: d.revision,
      renames: [{ id: "house", name: "Location " + i }],
    })
  }
  await next.persist()
  await check(next)
  await leader.start()
  await lab.ready()
  for (const n of lab.nodes) await check(n)
  console.log("PASS three-voter failover, writer routing and snapshot catch-up")
  const backup = join(lab.dir, "graphs.mdbpack")
  const response = await fetch(leader.admin + "/cluster/backup", { method: "POST" })
  assert.equal(response.status, 200)
  await writeFile(backup, Buffer.from(await response.arrayBuffer()))
  const cli = (...args) => promisify(execFile)(binary, args, { windowsHide: true, timeout: 60000 })
  assert(JSON.parse((await cli("verify", "--backup", backup)).stdout).verified)
  await run(3, {}, async (target, first) => {
    const config = join(first.dir, "node.yaml")
    await mkdir(first.dir, { recursive: true })
    await writeFile(config, nodeYaml(first.config))
    await cli("restore", "--config", config, "--backup", backup)
    await Promise.all(target.nodes.map((n) => n.start()))
    await target.ready()
    for (const n of target.nodes) await check(n)
  })
  console.log(
    "PASS verified graph backup, restore under a fresh identity and installation into empty followers"
  )
}
async function pair(lab, a, b) {
  const sync = () =>
    until(
      async () => {
        const [x, y] = await Promise.all(
          lab.nodes.map((n) =>
            n.data("{redundancy { state role localAppliedIndex }}").then((s) => s.redundancy)
          )
        )
        return (
          x.state === "IN_SYNC" &&
          y.state === "IN_SYNC" &&
          x.role === "ACTIVE" &&
          y.role === "PASSIVE" &&
          x.localAppliedIndex === y.localAppliedIndex
        )
      },
      30000,
      "graph replica catch-up",
      150
    )
  await a.start(true)
  await until(async () => (await a.status()).applied_index > 0)
  await b.start()
  await sync()
  await (await setup(a)).end()
  await sync()
  assert.deepEqual(await selected(b, cutoff), ["h1", "p3", "t1"])
  await deny(b, await move())
  await b.kill()
  await commit(a, await move())
  await a.persist()
  await b.start()
  await sync()
  await check(b)
  console.log("PASS passive graph reads, refused writes and offline catch-up")
}
async function dual(lab, a, b) {
  const sync = () =>
    until(
      async () => {
        const states = await Promise.all(lab.nodes.map((n) => n.status().then((s) => s.activeActive)))
        return (
          states.every((s) => s?.state === "VERIFIED" && s.connected && s.queuedBytes === "0") &&
          states[0].verifiedDigest === states[1].verifiedDigest
        )
      },
      45000,
      "equal graph digests and drained journals",
      150
    )
  const pause = async (paused) => {
    await a.data("mutation Toggle($paused:Boolean!){setActiveActivePaused(paused:$paused){paused}}", {
      paused,
    })
    if (paused)
      await until(
        async () => !(await a.status()).activeActive.connected && !(await b.status()).activeActive.connected
      )
    else await sync()
  }
  await Promise.all(lab.nodes.map((n) => n.start(true)))
  await sync()
  await deny(b, { graph: "blocked", createIfMissing: true, expectedRevision: "ABSENT", mode: "NETWORK" })
  await (await setup(a)).end()
  await sync()
  // A generated query can travel between writers. Membership, projections
  // and bindings decide whether to accept it, even with different local logs.
  const window = { selectors: [living, temp], combine: "ALL", ...minute }
  const exportPlan = async (n) => (await read(n, "ResolveGraph", window)).templates[1]
  const onPeer = async (n, plan) => {
    const pg = await n.pg()
    try {
      return averages(await replay(pg, plan))
    } finally {
      await pg.end()
    }
  }
  assert.deepEqual(await onPeer(b, await exportPlan(a)), [["t1", 2, 21]])
  const update = (expectedRevision, changes) => ({
    graphId: "home",
    expectedRevision,
    effectiveAt: cutoff,
    ...changes,
  })
  const relocate = (newParent, id) => ({ moves: [{ linkId: "lt", newParent, id }] })
  await pause(true)
  await Promise.all([
    commit(a, update("1", relocate("kitchen", "k"))),
    commit(b, update("1", relocate("bedroom", "b"))),
  ])
  assert.deepEqual(await selected(a, cutoff, [{ ...living, nodeId: "kitchen" }]), ["t1", "t2"])
  assert.deepEqual(await selected(b, cutoff, [{ ...living, nodeId: "bedroom" }]), ["t1", "t4"])
  await assert.rejects(onPeer(b, await exportPlan(a)), /revision changed/)
  await pause(false)
  const [x, y] = await Promise.all(lab.nodes.map((n) => info(n)))
  assert.deepEqual(x.warnings, y.warnings)
  assert.equal(x.revision, y.revision)
  assert.match(x.warnings.join(" "), /multiple parents/)
  for (const n of lab.nodes) {
    await assert.rejects(selected(n, cutoff), /multiple parents/)
    assert.deepEqual(await selected(n, asOf), ["h1", "p3", "t1"])
  }
  const repaired = await commit(b, update(y.revision, { unlinks: ["b"] }))
  await sync()
  for (const n of lab.nodes) {
    assert.deepEqual((await info(n)).warnings, [])
    assert.deepEqual(await selected(n, cutoff), ["h1", "p3"])
    assert.deepEqual(await selected(n, cutoff, [{ ...living, nodeId: "kitchen" }]), ["t1", "t2"])
  }
  await pause(true)
  const rev = repaired.revision
  // Conflicting close of one edge ID, independent renames and an equal-start
  // unlink (a true tombstone). Neither peer compares the other's Raft index.
  await commit(a, update(rev, { unlinks: ["k"], renames: [{ id: "living", name: "Lounge" }] }))
  await commit(
    b,
    update(rev, {
      effectiveAt: "2026-01-01T12:00:40Z",
      unlinks: ["k"],
      renames: [{ id: "bedroom", name: "Sleeping" }],
    })
  )
  await pause(false)
  const after = await Promise.all(lab.nodes.map((n) => info(n)))
  assert.equal(after[0].revision, after[1].revision)
  const answers = []
  for (const n of lab.nodes) {
    const members = (await read(n, "GraphNodes", { graphId: "home", asOf })).items.map((m) => m.name)
    assert(members.includes("Lounge") && members.includes("Sleeping"))
    answers.push(await selected(n, cutoff, [{ ...living, nodeId: "kitchen" }]))
    const result = await read(n, "ResolveGraph", { selectors: [living, temp], combine: "ALL", ...minute })
    const pg = await n.pg()
    assert.deepEqual(averages(await replay(pg, result.templates[1])), [["t1", 1, 20]])
    await pg.end()
  }
  assert.deepEqual(...answers)
  const convergedPlan = await exportPlan(b)
  assert.deepEqual(await onPeer(a, convergedPlan), [["t1", 1, 20]])
  await Promise.all(lab.nodes.map((n) => n.persist(true)))
  await lab.stop()
  await Promise.all(lab.nodes.map((n) => n.start()))
  await sync()
  assert.equal((await info(a)).revision, after[0].revision)
  assert.equal((await info(b)).revision, after[1].revision)
  assert.deepEqual(await onPeer(a, convergedPlan), [["t1", 1, 20]])
  console.log("PASS portable selection SQL after convergence and restart, refusal across divergent writers")
  console.log(
    "PASS active/active offline moves, conflict diagnosis, repair, row merge, delete, restart and digest equality"
  )
  // Independent rows can each be valid offline and conflict after merge.
  // Use one signal with two new device bindings and a second signal claiming
  // the same physical channel. Both replicas must diagnose the same ranges.
  // The preceding deletion can detach t1 from Home. Its functional
  // classification remains and must surface the shared binding conflict.
  const scopes = [{ graphId: "functions", nodeId: "groups" }]
  const at = "2026-01-02T00:00:00Z"
  const binding = (id) => ({
    source: "climate",
    field: "temperature",
    deviceId: id,
    tags: [{ name: "device", value: id }],
  })
  const rebind = (g, changes) => ({
    graphId: "home",
    expectedRevision: g.revision,
    expectedRegistryRevision: g.registryRevision,
    effectiveAt: at,
    rebind: changes,
  })
  const before = await info(a)
  await pause(true)
  await Promise.all([
    commit(a, rebind(before, [{ signalId: "t1", binding: binding("D5") }])),
    commit(
      b,
      rebind(before, [
        { signalId: "t1", binding: binding("D6") },
        { signalId: "t2", binding: binding("D5") },
      ])
    ),
  ])
  await pause(false)
  const reports = []
  for (const n of lab.nodes) {
    const original = await read(n, "ResolveGraph", { selectors: scopes, asOf })
    assert.equal(original.warnings.length, 0)
    const page = await read(n, "ResolveGraph", { selectors: scopes, asOf: at })
    assert.equal(page.templates.length, 0)
    assert.deepEqual(
      page.items.filter((s) => s.status === "INVALID").map((s) => s.id),
      ["t1", "t2"]
    )
    assert(page.warnings.some((w) => w.includes(at) && w.includes("overlapping bindings")))
    reports.push(page)
  }
  assert.deepEqual(reports[0].warnings, reports[1].warnings)
  const g = await info(b)
  const ambiguity = await edit(b, rebind(g, [{ signalId: "t1" }]))
  assert.equal(ambiguity.state, "REJECTED")
  assert.match(ambiguity.issues[0].message, /bindingId/)
  const conflict = reports[0].items.find((s) => s.id === "t1").bindings.find((v) => v.deviceId === "D5")
  await commit(b, rebind(g, [{ signalId: "t1", bindingId: conflict.id }]))
  await sync()
  for (const n of lab.nodes) {
    const repaired = await read(n, "ResolveGraph", { selectors: scopes, asOf: at })
    assert.equal(repaired.warnings.length, 0)
    assert.deepEqual(repaired.items.find((s) => s.id === "t1").deviceIds, ["D6"])
    assert.deepEqual(repaired.items.find((s) => s.id === "t2").deviceIds, ["D5"])
  }
  console.info(
    "PASS overlapping bindings and duplicate physical coverage, pre-conflict history, explicit repair by binding ID"
  )
  const detached = await commit(a, {
    graphId: "functions",
    expectedRevision: (await info(a, "functions")).revision,
    nodes: [
      { id: "A", name: "Branch A" },
      { id: "B", name: "Branch B" },
    ],
    effectiveAt: at,
  })
  await sync()
  const link = (from, to, id) => ({
    graphId: "functions",
    expectedRevision: detached.revision,
    effectiveAt: at,
    edges: [{ from, to, id }],
  })
  await pause(true)
  await Promise.all([commit(a, link("A", "B", "ab")), commit(b, link("B", "A", "ba"))])
  await pause(false)
  const warnings = await Promise.all(lab.nodes.map((n) => info(n, "functions")))
  assert.deepEqual(warnings[0].warnings, warnings[1].warnings)
  assert.match(warnings[0].warnings.join(" "), /cycle/)
  await commit(a, {
    graphId: "functions",
    expectedRevision: warnings[0].revision,
    effectiveAt: at,
    unlinks: ["ba"],
  })
  await sync()
  for (const n of lab.nodes) assert.deepEqual((await info(n, "functions")).warnings, [])
  console.log("PASS disconnected cycle detected and repaired on both nodes")
}
async function crash(lab, n) {
  await lab.start()
  const pg = await n.pg()
  await script(pg, "sources")
  await pg.end()
  async function inject(fault, payload) {
    await n.control(fault)
    const lost = edit(n, payload).then(
      () => false,
      () => true
    )
    const code = await until(async () => n.child.exitCode, 10000, "armed crash " + fault)
    assert.equal(code, 86)
    assert(await lost)
    await n.kill()
    await n.start()
    await lab.ready()
    const original = await commit(n, payload)
    assert.equal(original.definitionId, (await info(n)).id)
  }
  await inject("crash-graph-catalog", await home())
  assert.deepEqual(await selected(n, asOf), ["h1", "p3", "t1"])
  await commit(n, await fixture("functions"))
  await n.persist()
  await inject("crash-graph-row", await move())
  await check(n)
  console.log(
    "PASS process crash between graph definition and rows and after the first row of a two-link move"
  )
}
const cases = {
  majority: () => run(3, {}, majority),
  pair: () => run(2, { profile: "local-pair", pair: { ack_timeout_ms: 1500 } }, pair),
  dual: () => run(2, { profile: "local-active-active", active_active: { catalog_owner: 1 } }, dual),
  crash: () => run(1, {}, crash),
}
for (const [name, test] of Object.entries(cases))
  if (process.argv.length === 2 || process.argv.slice(2).includes(name)) await test()
