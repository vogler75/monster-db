// An explicit disposable restore only. Credentials and listeners are created by
// the harness. Never start, attach to, or import into a pre-existing server.
import assert from "node:assert/strict"
import { copyFile, lstat, readFile, realpath } from "node:fs/promises"
import { join, resolve } from "node:path"
import { binary, Lab, until } from "./lab.mjs"
import { parseNode } from "./node-config.mjs"
import { connect, discover, grant, listener, secret, writer } from "./mcp-client.mjs"
import { benchmark, peakMiB, synthetic } from "./graph-bench.mjs"

async function restart(n, executable) {
  const started = performance.now()
  await n.start(false, { executable })
  await Promise.race([
    until(
      async () => (await n.status()).ready,
      1800000,
      "full verification of disposable SCADA snapshot",
      250
    ),
    n.done.then((r) => {
      throw Error("SCADA test server exited " + JSON.stringify(r))
    }),
  ])
  return Math.round(performance.now() - started)
}

// Measure the first SQL query of a fresh server for each variant. Keep
// startup separate. Do not evict the host's caches or log the returned data.
async function processCold(n, database, cases, executable = binary) {
  const first = async (execute) => {
    await n.lab.stop()
    const startupMs = await restart(n, executable)
    const pg = await n.pg(database)
    try {
      const { rows, ms, scan } = await execute(pg)
      return { rows, stats: { startupMs, ms, scan, peakMiB: peakMiB(n) } }
    } finally {
      await pg.end()
    }
  }
  for (const [i, test] of cases.entries()) {
    const gFirst = i % 2 === 0
    const a = await first(gFirst ? test.graph : test.direct)
    const b = await first(gFirst ? test.direct : test.graph)
    const [g, d] = gFirst ? [a, b] : [b, a]
    test.verify(g, d)
    console.info(
      "Graph cold",
      JSON.stringify({
        layout: test.layout,
        span: test.span,
        name: test.name,
        rows: g.rows.length,
        graph: g.stats,
        direct: d.stats,
      })
    )
  }
  console.info("PASS", cases[0].layout, "process-cold equality and pruning", 2 * cases.length, "restarts")
}

const [flag, dir, clusterId, mode] = process.argv.slice(2)
if (flag === "--sample") {
  for (const layout of ["tables", "readings"]) {
    const lab = await Lab.create({ size: 1, controls: true })
    try {
      const n = await lab.start(),
        pg = await n.pg()
      await synthetic(pg, layout)
      await n.persist()
      const cold = []
      await benchmark(n, pg, "lab", layout, null, Number(process.env.GRAPH_REPEATS ?? 2), cold)
      if (cold.length) await processCold(n, "lab", cold)
    } finally {
      await lab.close()
    }
  }
} else {
  assert(
    flag === "--disposable-restore" &&
      dir &&
      clusterId &&
      (!mode || mode === "--inventory" || mode === "--ui"),
    "Usage: node api/graph-scada.mjs --sample | --disposable-restore PATH NEW_CLUSTER_ID [--inventory | --ui]"
  )
  const path = await realpath(dir)
  assert.match(clusterId, /^local-[a-f0-9-]{36}$/)
  const config = parseNode(await readFile(join(path, "node.yaml"), "utf8"))
  assert.equal(config.cluster_id, clusterId)
  assert.equal(config.profile, "standalone")
  assert.equal(config.database, "scada")
  assert.equal(config.node_id, 1)
  assert(
    !config.mcp &&
      !config.accounts &&
      !config.password_access &&
      !config.anonymous_read_access &&
      !config.anonymous_write_access
  )
  assert.equal(config.data_dir, "data")
  const data = resolve(path, "data")
  assert.equal(await realpath(data), data)
  assert(!(await lstat(data)).isSymbolicLink())
  assert((await readFile(join(data, "storage.identity"))).includes(clusterId))
  for (const name of ["http", "admin", "postgres", "raft"]) assert.match(config[name], /^127\.0\.0\.1:\d+$/)
  const lab = await Lab.create({ size: 1, controls: true })
  const [n] = lab.nodes
  const database = "scada"
  let c
  try {
    const token = secret()
    const endpoint = await listener(n, [grant("lab_graph", token, writer, [database])])
    const executable = join(lab.dir, process.platform === "win32" ? "graph-benchmark.exe" : "graph-benchmark")
    await copyFile(binary, executable)
    Object.assign(n.config, { cluster_id: clusterId, database, data_dir: data, checkpoint_seconds: 600 })
    console.info("Disposable SCADA startup ms", await restart(n, executable))
    c = await connect(endpoint, token)
    const series = await discover(c, database, "TIME_SERIES")
    const regular = await discover(c, database, "RELATIONAL")
    console.info(
      "Restored catalog",
      JSON.stringify({
        timeSeries: series.length,
        relational: regular.length,
        estimatedRows: series.reduce((a, t) => a + Number(t.estimatedRows), 0),
      })
    )
    const layouts = [
      ["tables", "Meter_Input.Watt", ["time", "Type", "value"]],
      ["readings", "readings", ["time", "tag", "type", "occurrence", "value"]],
      ["events", "events", ["time", "measurement", "Type", "value"]],
    ]
    const available = []
    for (const [layout, name, columns] of layouts) {
      const item = series.find((s) => s.name === name)
      const ok = item && columns.every((col) => item.signature.some(([n]) => n === col))
      if (!ok) {
        console.log("SKIP", layout, "layout absent in this restore")
        continue
      }
      console.log("Detected", layout, "rows", item.estimatedRows, "shape", JSON.stringify(item.signature))
      available.push(layout)
    }
    assert(available.length > 0, "No compatible SCADA input")
    if (mode !== "--inventory") {
      const indexStart = performance.now()
      let nextProgress = 0
      await until(
        async () => {
          const {
            localNode: { tagIndexes: s },
          } = await n.data(
            "{localNode{tagIndexes{totalTables readyTables skippedTables current{completedSegments totalSegments}}}}"
          )
          const complete = s.readyTables + s.skippedTables === s.totalTables
          if (complete || performance.now() >= nextProgress) {
            console.info(
              "Restored tag indexes",
              JSON.stringify({ ...s, elapsedMs: Math.round(performance.now() - indexStart) })
            )
            nextProgress = performance.now() + 60000
          }
          return complete
        },
        4 * 60 * 60 * 1000,
        "restored tag index build",
        1500
      )
      for (const layout of available) {
        const pg = await n.pg(database),
          cold = []
        await benchmark(
          n,
          pg,
          database,
          layout,
          { series, c, ui: mode === "--ui" },
          Number(process.env.GRAPH_REPEATS ?? 10),
          cold
        )
        await pg.end()
        if (cold.length) {
          await c.close()
          c = null
          await processCold(n, database, cold, executable)
          if (layout !== available.at(-1)) c = await connect(endpoint, token)
        }
      }
    }
  } finally {
    await c?.close()
    await lab.close()
  }
}
