// Opt-in. Use a private IPv4 address of this host and grant only that host access.
import assert from "node:assert/strict"
import { networkInterfaces } from "node:os"
import { Lab, until } from "./lab.mjs"

const address = process.argv[2]
assert(
  Object.values(networkInterfaces())
    .flat()
    .some((i) => !i.internal && i.family === "IPv4" && i.address === address),
  "Supply the test host's private IPv4 address"
)
const grant = { allowed_cidrs: [address + "/32"], database: "lab" }
const lab = await Lab.create({
  size: 2,
  controls: false,
  settings: {
    profile: "local-active-active",
    active_active: { catalog_owner: 1 },
    advertise_address: "127.0.0.1",
    anonymous_read_access: grant,
    anonymous_write_access: structuredClone(grant),
  },
})
const [a, b] = lab.nodes
const status = async (n) => (await n.status()).activeActive
const verified = () =>
  until(
    async () => {
      const states = await Promise.all(lab.nodes.map(status))
      return (
        states.every((s) => s.state === "VERIFIED" && s.queuedBatches === "0") &&
        states[0].verifiedDigest === states[1].verifiedDigest
      )
    },
    30000,
    "both writers verified"
  )
const pause = (paused) =>
  a.data("mutation Toggle($paused:Boolean!){setActiveActivePaused(paused:$paused){paused}}", { paused })
const url = (node) => node.http.replace("127.0.0.1", address)
const write = (node, db) =>
  fetch(url(node) + "/write?precision=s&db=" + db, {
    method: "POST",
    body: "meter watts=" + node.id + ".0 " + (1735689600 + node.id),
    signal: AbortSignal.timeout(10000),
  })
const read = (node, db) =>
  fetch(url(node) + "/query?" + new URLSearchParams({ db, q: "SELECT watts FROM meter", epoch: "s" }), {
    signal: AbortSignal.timeout(10000),
  })
try {
  for (const n of lab.nodes) {
    n.config.http = n.config.http.replace("127.0.0.1", "0.0.0.0")
    await n.start(true)
  }
  await verified()
  const c = await a.pg()
  await c.query("CREATE DATABASE other")
  await c.query("CREATE TIMESERIES TABLE meter(time TIMESTAMPTZ NOT NULL,watts DOUBLE PRECISION) TIME time")
  await verified()
  await pause(true)
  await until(async () => !(await status(a)).connected && !(await status(b)).connected, 30000, "split")
  for (const n of lab.nodes) {
    assert.equal((await write(n, "other")).status, 403)
    assert.equal((await read(n, "other")).status, 403)
    const result = await write(n, "lab")
    assert.equal(result.status, 204, await result.text())
    assert.equal(result.headers.get("X-MonsterDB-Copies"), "1")
  }
  await pause(false)
  await verified()
  for (const n of lab.nodes) {
    const result = await read(n, "lab")
    assert.equal(result.status, 200)
    assert.deepEqual((await result.json()).results[0].series[0].values, [
      [1735689601, 1],
      [1735689602, 2],
    ])
  }
  console.info("PASS scoped LAN access on both writers, denied second database, offline writes and replay")
} finally {
  await lab.close()
}
