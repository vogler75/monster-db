// Deliberately serialize suites so failover experiments, browser startup and
// performance samples never share the same dataset or interfere with timings.
import { spawnSync } from "node:child_process"
import { fileURLToPath } from "node:url"
import { resolve } from "node:path"
const here = fileURLToPath(new URL(".", import.meta.url))
const dual = ["active-active --small", "secure --active-active"]
const server = [
  "live",
  "data",
  "recovery",
  "slices",
  "compact",
  "external",
  "membership",
  "cluster-faults",
  "backup",
  "secure",
  "consistency",
  "receipts",
  "transfer",
  ...dual,
  "active-faults",
]
const reference = ["reference", "documents", "parquet", "external-types", "gateway"]
const bench = ["bench-series", "bench-json", "bench-ledger", "bench-checkpoints", "bench-slices"]
const production = [
  "release",
  "backup",
  "secure",
  "clients",
  "ui",
  "active-ui",
  "secure --active-active",
  ...reference,
]
const suites = {
  server,
  reference,
  bench,
  quick: bench,
  production,
  all: [...server, "clients", "ui", "startup", "active-ui", ...reference],
}
const name = process.argv[2]
if (!Object.hasOwn(suites, name)) throw Error("Choose " + Object.keys(suites).join(", "))
const env = { ...process.env }
if (name === "production" && !env.MONSTERDB_BIN) {
  throw Error("Set MONSTERDB_BIN to the release executable before running this suite")
}
env.MDB_PACKAGE_TEST = name === "production" ? "1" : "0"
if (env.MONSTERDB_BIN) env.MONSTERDB_BIN = resolve(env.MONSTERDB_BIN)
const tasks = suites[name]
const results = []
for (const task of tasks) {
  const start = Date.now()
  console.info("\nRunning", task)
  const [file, ...flags] = task.split(" ")
  const args = [file + ".mjs", ...flags, ...(name === "quick" ? ["--quick"] : [])]
  const { status, signal, error } = spawnSync(process.execPath, args, {
    env,
    cwd: here,
    stdio: "inherit",
    windowsHide: true,
  })
  const result = { task, seconds: (Date.now() - start) / 1000, status: status === 0 ? "PASS" : "FAIL" }
  if (error) console.error(error.message)
  results.push(result)
  if (signal) break
}
console.table(results)
if (results.length !== tasks.length || results.some((r) => r.status === "FAIL")) process.exitCode = 1
