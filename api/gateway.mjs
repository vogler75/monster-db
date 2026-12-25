// Exercise the actual sample configuration with a temporary HAProxy instance.
// Only the isolated Docker network sees the container's internal bind addresses.
// The three published sockets and every MonsterDB port stay on host loopback.
import assert from "node:assert/strict"
import { readFile, writeFile } from "node:fs/promises"
import { join } from "node:path"
import { testLab, until, root, Server } from "./lab.mjs"
import { temporary } from "./reference-lab.mjs"

const local = (port) => "127.0.0.1:" + port
async function start(lab) {
  const path = join(lab.dir, "haproxy.cfg")
  let config = await readFile(join(root, "examples", "haproxy.cfg"), "utf8")
  for (const [i, n] of lab.initial.entries()) {
    const base = 18080 + 10 * i
    for (const [key, offset] of [
      ["http", 0],
      ["postgres", 1],
      ["admin", 3],
    ]) {
      const port = Number(n.config[key].split(":").at(-1))
      config = config.replaceAll(local(base + offset), "host.docker.internal:" + port)
      if (key === "admin") config = config.replaceAll("check port " + (base + offset), "check port " + port)
    }
  }
  config = config.replaceAll("bind 127.0.0.1:", "bind 0.0.0.0:")
  assert(!config.includes("server node1 127.0.0.1:"), "missing port substitution")
  await writeFile(path, config)
  return temporary("haproxy:3.2-alpine", 28083, [
    "-p",
    "127.0.0.1::28080",
    "-p",
    "127.0.0.1::28081",
    "--mount",
    `type=bind,source=${path},target=/usr/local/etc/haproxy/haproxy.cfg,readonly`,
  ])
}
async function probe(n, key, status) {
  const r = await fetch(n.admin + "/health/" + key, { signal: AbortSignal.timeout(6000) })
  assert.equal(r.status, status)
  assert.equal(r.headers.get("cache-control"), "no-store")
  assert.equal(await r.text(), "")
}
async function endpoint(vip, leader, count) {
  const view = await until(
    async () => {
      const r = await vip.data("{localNode{id} cluster{leaderId}}")
      return Number(r.localNode.id) === leader.id && r
    },
    30000,
    "leader traffic through HAProxy",
    200
  )
  assert.equal(view.localNode.id, view.cluster.leaderId)
  assert.equal((await fetch(vip.admin + "/ui/")).status, 200)
  // Connect using the same address each time. The connection to an old
  // leader is invalid after partition or termination.
  const c = await until(
    async () => {
      const c = await vip.pg()
      try {
        await c.query("SELECT 1")
        return c
      } catch (e) {
        await c.end()
        throw e
      }
    },
    20000,
    "PGWire via the stable address",
    200
  )
  try {
    await until(async () => (await fetch(vip.http + "/ping")).status === 204)
    const key = "point-" + count
    const point = `power,machine=M1 watts=${count}i ${1735689600 + count}`
    await vip.lp(point, "s", "lab", key)
    await vip.lp(point, "s", "lab", key)
    const row = (await c.query("SELECT count(*) n, sum(watts) total FROM power")).rows[0]
    assert.equal(Number(row.n), count)
    const result = await vip.influx("SELECT sum(watts) FROM power")
    assert.equal(Number(row.total), (count * (count + 1)) / 2)
    assert.equal(result.results[0].series[0].values[0][1], Number(row.total))
    console.info(
      "PASS stable address through HAProxy for UI, GraphQL, PGWire and Influx, leader",
      leader.id,
      "points",
      count
    )
  } finally {
    await c.end()
  }
}
await testLab(async (lab, first) => {
  const service = await start(lab)
  try {
    const vip = new Server(
      lab.dir,
      {
        node_id: 0,
        admin: local(service.port),
        http: local(await service.mappedPort(28080)),
        postgres: local(await service.mappedPort(28081)),
      },
      lab
    )
    for (const n of lab.live()) {
      await probe(n, "ready", 200)
      await probe(n, "leader", n === first ? 200 : 503)
    }
    await endpoint(vip, first, 1)
    if (first.config.test_controls) {
      await first.control("isolate")
      await probe(first, "ready", 503)
      await probe(first, "leader", 503)
    } else await first.kill()
    const next = await lab.ready(lab.live().filter((n) => n !== first))
    await endpoint(vip, next, 2)
    if (first.config.test_controls) await first.control("connect")
    else await first.start()
    const recovered = await lab.ready()
    await recovered.kill()
    const third = await lab.ready()
    await endpoint(vip, third, 3)
    await recovered.start()
    await lab.ready()
    for (const n of lab.live()) await probe(n, "ready", 200)
  } finally {
    await service.stop()
  }
})
