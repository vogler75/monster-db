// Support for repeatable measurements on private, loopback-only process labs.
import assert from "node:assert/strict"
import { createHash } from "node:crypto"
import { execFileSync } from "node:child_process"
import { createReadStream } from "node:fs"
import { cpus, arch, platform, release, totalmem } from "node:os"
import { basename, join } from "node:path"
import { readdir, stat, writeFile } from "node:fs/promises"
import { performance } from "node:perf_hooks"
import { setTimeout as delay } from "node:timers/promises"
import { root, binary, until } from "./lab.mjs"

export const now = () => performance.now()
export const round = (n) => Number(n.toFixed(3))
export const quick = process.argv.includes("--quick")
export const runs = quick ? 5 : Math.max(5, Number(process.env.MDB_REPEATS ?? 25))
export const pathFor = (name) => join(root, ".local", name + (quick ? "-quick" : "") + ".json")
export async function publish(name, data) {
  const hash = createHash("sha256")
  for await (const chunk of createReadStream(binary)) hash.update(chunk)
  const host = {
    os: platform() + " " + release(),
    arch: arch(),
    cpu: cpus()[0]?.model,
    threads: cpus().length,
    ramBytes: totalmem(),
  }
  const report = {
    generatedAt: new Date().toISOString(),
    host,
    client: process.version,
    binary: basename(binary),
    version: execFileSync(binary, ["--version"], { encoding: "utf8", windowsHide: true })
      .trim()
      .split(/\s+/)
      .at(-1),
    binaryBytes: (await stat(binary)).size,
    binarySha256: hash.digest("hex"),
    quick,
    runs,
    ...data,
  }
  await writeFile(pathFor(name), JSON.stringify(report, null, 2) + "\n")
  console.info("Report", pathFor(name))
}
export function summary(data) {
  assert(data.length > 0 && data.every(Number.isFinite))
  const sorted = [...data].sort((a, b) => a - b)
  const q = (p) => round(sorted[Math.ceil(sorted.length * p) - 1])
  return { samples: data.length, min: round(sorted[0]), p50: q(0.5), p95: q(0.95), p99: q(0.99), max: q(1) }
}
export async function timed(fn) {
  const t = now()
  const value = await fn()
  return { value, ms: now() - t }
}
export async function account(node, fn, full = false) {
  await node.control(full ? "scan-full" : "scan-start")
  let stats, result
  try {
    result = await timed(fn)
  } finally {
    stats = await node.control("scan-finish")
  }
  assert.equal(stats.forced, full)
  return { ...result, stats }
}
export async function compare(node, fn, verify) {
  const indexed = await account(node, fn)
  verify?.(indexed.value)
  const forced = await account(node, fn, true)
  assert.deepEqual(forced.value, indexed.value)
  return {
    indexed: { ms: round(indexed.ms), ...indexed.stats },
    full: { ms: round(forced.ms), ...forced.stats },
  }
}
export async function measure(fn, expected, n = runs) {
  const series = []
  for (let i = 0; i < n; i++) {
    const { value, ms } = await timed(fn)
    assert.deepEqual(value, expected)
    series.push(ms)
  }
  return summary(series)
}
export async function align(lab, leader) {
  const index = (await leader.status()).applied_index
  await until(
    async () => (await Promise.all(lab.live().map((n) => n.status()))).every((s) => s.applied_index >= index),
    60000,
    "all nodes at read index " + index
  )
  return index
}
export async function persist(lab, leader, operation = "checkpoint") {
  const index = await align(lab, leader)
  await Promise.all(lab.live().map((n) => n.control(operation, 135000)))
  const sizes = await Promise.all(lab.live().map((n) => n.control("footprint")))
  for (const s of sizes) assert(s.index >= index)
  return sizes
}
export async function restart(lab) {
  await lab.stop()
  const start = now()
  await Promise.all(lab.initial.map((n) => n.start()))
  const node = await lab.ready()
  return { node, ms: round(now() - start) }
}
async function disk(path) {
  const entries = await readdir(path, { withFileTypes: true })
  const sizes = await Promise.all(
    entries.map((e) => {
      const child = join(path, e.name)
      if (e.isDirectory()) return disk(child)
      return stat(child)
        .then((s) => s.size)
        .catch((err) => {
          if (err.code === "ENOENT") return 0 // removed by concurrent manifest switch
          throw err
        })
    })
  )
  return sizes.reduce((a, b) => a + b, 0)
}
// Sampling in a separate loop keeps filesystem walks off of the request path.
// Report logical file sizes and process counters, not SSD device statistics.
export async function resources(lab, fn, intervalMs = 200) {
  const nodes = lab.live()
  const get = async () =>
    Promise.all(
      nodes.map(async (n) => {
        const [usage, diskBytes] = await Promise.all([n.control("usage"), disk(join(n.dir, "data"))])
        return { ...usage, diskBytes, node: n.id }
      })
    )
  const baseline = await get()
  let samples = 1,
    peak = baseline.map((v) => ({ ...v })),
    clusterDisk = 0,
    clusterRss = 0
  const tally = (values) => {
    samples++
    clusterDisk = Math.max(
      clusterDisk,
      values.reduce((s, n) => s + n.diskBytes, 0)
    )
    clusterRss = Math.max(
      clusterRss,
      values.reduce((s, n) => s + n.rssBytes, 0)
    )
    values.forEach((v, i) => {
      for (const field of ["diskBytes", "rssBytes"]) peak[i][field] = Math.max(peak[i][field], v[field])
    })
    return values
  }
  let active = true,
    problem
  const poll = (async () => {
    while (active) {
      await delay(intervalMs)
      if (active) tally(await get())
    }
  })().catch((e) => {
    problem = e
  })
  let value, ms
  try {
    ;({ value, ms } = await timed(fn))
  } finally {
    active = false
    await poll
  }
  if (problem) throw problem
  const final = tally(await get())
  const perNode = final.map((v, i) => {
    const delta = Object.fromEntries(
      [
        "ioReadBytes",
        "ioWriteBytes",
        "cpuMs",
        "logBytesAppended",
        "parquetBytesWritten",
        "parquetFilesPublished",
        "parquetSyncs",
      ].map((f) => [f, v[f] - baseline[i][f]])
    )
    return {
      node: v.node,
      ...delta,
      rssPeakBytes: peak[i].rssBytes,
      diskPeakBytes: peak[i].diskBytes,
      diskStartBytes: baseline[i].diskBytes,
      diskFinalBytes: v.diskBytes,
    }
  })
  return {
    ms: round(ms),
    samples,
    clusterDiskPeakBytes: clusterDisk,
    clusterRssPeakBytes: clusterRss,
    perNode,
    value,
  }
}
