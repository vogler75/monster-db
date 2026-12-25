// Produce the checked-in report from the independently replayable test outputs.
// Only full runs are publishable. Private labs and request logs stay local.
import assert from "node:assert/strict"
import { readFile, mkdir, writeFile } from "node:fs/promises"
import { join } from "node:path"
import { fileURLToPath } from "node:url"
const root = fileURLToPath(new URL("../", import.meta.url))
const evidence = join(root, "tests", "evidence")
const name = process.argv[2] ?? "--check"
assert(["--check", "--capture", "--preview"].includes(name))
const input = name === "--check" ? evidence : join(root, ".local")
const read = async (n) => JSON.parse(await readFile(join(input, n + ".json"), "utf8"))
const s = await read("bench-series"),
  j = await read("bench-json"),
  l = await read("bench-ledger")
const raw = await readFile(join(input, "parquet-tuned.jsonl"))
const parquet = raw
  .toString(raw[0] === 255 ? "utf16le" : "utf8")
  .replace(/^\uFEFF/, "")
  .trim()
  .split(/\r?\n/)
  .map((x) => JSON.parse(x))
for (const row of [s, j, l]) {
  assert.equal(row.quick, false)
  assert.deepEqual(row.host, s.host)
  assert.match(row.binarySha256, /^[a-f0-9]{64}$/)
  assert.equal(row.binarySha256, s.binarySha256)
  assert.equal(row.version, s.version)
}
assert.equal(s.points, 1_000_000)
assert.equal(s.checks.length, 8)
assert.equal(s.cold.length, 5)
assert.equal(j.cases.length, 4)
assert.equal(l.lost, 0)
assert.equal(l.verifiedReplicas, 3)
assert.equal(l.failures.length, 5)
assert.equal(l.afterRestartRetryWithoutNewCommit, true)
assert.equal(parquet.length, 200)
for (const row of parquet) {
  assert.equal(row.points, 1_000_000)
  assert.equal(row.seed, 42)
  assert.equal(row.checked, row.rep === 1 ? "all columns and keys" : "exact digest")
}
const n = (x, d = 0) => {
  assert(Number.isFinite(x))
  return x.toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d })
}
const ms = (x) => n(x, 2),
  mib = (x) => n(x / 2 ** 20, 2)
const p50 = (a) => a.toSorted((x, y) => x - y)[Math.ceil(a.length / 2) - 1]
const spread = (a) => ms(p50(a)) + " (" + ms(Math.min(...a)) + "–" + ms(Math.max(...a)) + ")"
const latency = (x) => [x.p50, x.p95, x.p99].map(ms).join(" / ")
const sum = (a, f) => a.reduce((x, v) => x + f(v), 0)
const table = (cols, rows) =>
  [cols, cols.map((_, i) => (i ? "---:" : "---")), ...rows].map((r) => "| " + r.join(" | ") + " |").join("\n")
const output = []
const write = (t) => output.push(t.trim())
const inputInfo = s.load.value.input
// Standalone SCADA and import measurements have their own fixtures. Preserve
// those sections when refreshing the generated three-node report.
const doc = join(root, "docs/benchmarks.md")
const current = (await readFile(doc, "utf8")).replaceAll("\r\n", "\n")
const start = current.indexOf("## InfluxQL on DataFusion,")
const end = current.indexOf("## Three-node synthetic tests")
assert(start >= 0 && end > start, "Missing standalone benchmark section boundaries")
const standalone = current.slice(start, end).trimEnd()
write(`# MonsterDB benchmark results

[Home](../README.md) · [Test instructions](testing.md) · [Raw reports](../tests/evidence/)

${standalone}

## Three-node synthetic tests

Measured on ${s.generatedAt.slice(0, 10)} with MonsterDB ${s.version ?? "0.1.0"}, ${s.host.os} ${s.host.arch}, ${s.host.cpu}, ${s.host.threads} logical CPUs, ${n(s.host.ramBytes / 2 ** 30, 1)} GiB RAM and Node ${s.client}. All server workloads used three independent processes on one host and the optimized build with test instrumentation. The [series report](../tests/evidence/bench-series.json) includes the exact executable hash and query text.

These synthetic, local results are useful for regression checks. Shared storage, short loopback paths, repeated values and warm operating-system caches affect timing and compression. A real network, separate hosts, persistent disks and production measurements require separate validation.

## Time-series queries

[The generator](../api/bench-series.mjs) sent ${n(s.points)} points from ${s.devices} devices spanning ${s.days} days, with two fields and ${s.latePercent}% late data. SQL and InfluxQL outputs were checked against generated answers and a forced full scan before timing. The extra 100 rows in the join come from the machine table.

Each latency triple gives p50 / p95 / p99 in milliseconds from ${s.runs} requests. The last column gives the median and range of the first call for each query shape across five process restarts. Queries ran in sequence after each restart, so later calls can reuse earlier reads. The OS page cache was left intact. With few samples the p99 is close to the observed maximum.`)
write(
  table(
    ["Query", "Rows decoded", "Full scan", "Warm ms", "During writes ms", "After restart ms"],
    s.checks.map((q) => {
      const key = q.protocol + "-" + q.name
      return [
        key,
        n(q.indexed.rowsDecoded),
        n(q.full.rowsDecoded),
        latency(q.warm),
        latency(q.duringWrites),
        spread(s.cold.map((r) => r.firstQueryMs[key])),
      ]
    })
  )
)
write(`A single series covers one day with minute buckets. The overview reads the last point per device over 15 minutes. The trend computes hourly summaries over 30 days for ten devices. Background inserts use a separate table to keep the tested input stable. Their acknowledgment times for 100 points were ${latency(s.ack100.baseline)} ms without readers and ${latency(s.ack100.withQueries)} ms during queries. The test accounted for ${n(s.ack100.verifiedRows)} background points. Cluster restart time was ${spread(s.cold.map((r) => r.restartMs))} ms.

## Storage and write cost

The initial ingest used ${n(inputInfo.bytes)} protocol bytes and 1,000-point requests. It reached ${n(inputInfo.pointsPerSecond)} acknowledged points/s with ${latency(inputInfo.ackMs)} ms per request. This dataset uses a small repeating value set. The separate file experiment below includes more varied inputs.

Values below are MiB after compaction. The log and manifest are live payloads inside the allocated redb file. Index payload approximates in-memory data without allocator overhead. It is rebuilt from the stored data. The sum of file lengths includes all files under each data directory.`)
write(
  table(
    ["Node", "Parquet", "Log", "Metadata bytes", "redb", "Index payload", "Directory"],
    s.compaction.value.map((x, i) => [
      i + 1,
      mib(x.parquetBytes),
      mib(x.logPayloadBytes),
      n(x.metadataPayloadBytes),
      mib(x.redbFileBytes),
      mib(x.indexPayloadBytes),
      mib(s.compaction.perNode[i].diskFinalBytes),
    ])
  )
)
write(
  `Total directory size was ${mib(sum(s.compaction.perNode, (x) => x.diskFinalBytes))} MiB across replicas. Peaks use periodic samples approximately 200 ms apart and can miss brief spikes. CPU time sums the three processes. Process I/O counters include filesystem effects and are distinct from the server's own byte counters.`
)
write(
  table(
    ["Phase", "Elapsed s", "CPU s", "Peak RSS MiB", "Peak disk MiB", "Process writes MiB"],
    [s.load, s.compaction].map((x, i) => [
      i ? "Compact" : "Load",
      ms(x.ms / 1000),
      ms(sum(x.perNode, (v) => v.cpuMs) / 1000),
      mib(x.clusterRssPeakBytes),
      mib(x.clusterDiskPeakBytes),
      mib(sum(x.perNode, (v) => v.ioWriteBytes)),
    ])
  )
)
write(
  `Per-node application writes divided by input bytes were ${s.io.map((x) => n(x.applicationWriteRatio, 2) + "×").join(", ")}. This counts appended log data and Parquet output. Parquet bytes written divided by final Parquet size were ${s.io.map((x) => n(x.parquetRewriteRatio, 2) + "×").join(", ")}.`
)
write(`## JSONB

[The document test](../api/bench-json.mjs) writes documents with small and large extra fields. It compares tables with and without a stored temperature column. For the stored case it reads the same snapshot both ways, checks equal aggregates, verifies which column was decoded and repeats after restart. Read bytes measure requests to the Parquet reader. They exclude OS cache effects. The [JSONB report](../tests/evidence/bench-json.json) contains every case.`)
write(
  table(
    [
      "Rows",
      "Padding bytes",
      "Stored",
      "Read column",
      "Parquet bytes",
      "Rows/s written",
      "Bytes read",
      "Warm ms",
    ],
    j.cases.flatMap((x) =>
      x.queries.map((q) => [
        n(x.rows),
        n(x.paddingBytes),
        x.stored ? "Yes" : "No",
        q.stats.columns.join(", "),
        n(x.disk[0].parquetBytes),
        n(x.write.value.rowsPerSecond),
        n(q.stats.parquetBytesRead),
        latency(q.warm),
      ])
    )
  )
)
write(`## Acknowledgment and recovery

[The write ledger](../api/bench-ledger.mjs) exercises one outstanding request at a time in each throughput run. The point rate is the median and range of five repetitions. All modes require a durable majority. [Raw results](../tests/evidence/bench-ledger.json) include the outcomes and failed attempts.`)
write(
  table(
    ["Batch", "Requests", "Points/s", "Acknowledgment ms"],
    l.batches.map((x) => [
      n(x.size),
      n(x.requests),
      n(x.pointsPerSecond.p50) + " (" + n(x.pointsPerSecond.min) + "–" + n(x.pointsPerSecond.max) + ")",
      latency(x.ackMs),
    ])
  )
)
write(`Across five forced leader stops, the first acknowledged retry took ${spread(l.failures.map((x) => x.firstSuccessfulRetryMs))} ms. A new write succeeded after ${spread(l.failures.map((x) => x.newWriteMs))} ms. The ledger contains ${n(l.outcomes.acknowledged)} successful responses, ${n(l.outcomes.rejected)} explicit rejections and ${n(l.outcomes.unknown)} inconclusive attempts. Retrying uses the same request ID and payload. The test recorded ${n(l.distinctAcknowledged)} distinct successful requests. It checked ${n(l.verifiedPointsPerNode)} points on each of three nodes, including after a full restart, with zero missing acknowledged points. A repeated request after restart produced no extra commit. This exercises process failure on one machine. It cannot certify independent disk or power failure behavior.

## Parquet encoding

[The file benchmark](../examples/parquet_bench.rs) uses seed 42. Each of five datasets contains one million points. The normal case uses 100 devices with 10,000 readings each. Short series use 10,000 devices. The sparse case has 32 measurement fields. Late writes put 5% of points in a separate delta. Every ordering, codec and group size has five runs. The first run verifies the keys and columns and repeat runs check identical output. The [200 measurements](../tests/evidence/parquet-tuned.jsonl) include sort, write, CPU, RSS and read timings.

The table reports median file size in MiB. The last column is the write time in milliseconds for device-first Zstandard with 16,384-row groups. The server uses this layout to preserve efficient series access and limit group size for narrow queries. The isolated file workload differs from the 30-day cluster data above.`)
const scenarios = ["regular", "events", "late", "short", "sparse"]
const sizes = [
  ["device", 16384, "zstd"],
  ["time", 16384, "zstd"],
  ["device", 131072, "zstd"],
  ["time", 131072, "zstd"],
  ["device", 16384, "snappy"],
  ["time", 16384, "snappy"],
  ["device", 131072, "snappy"],
  ["time", 131072, "snappy"],
]
const byScenario = (scenario) =>
  sizes.map(([order, group, codec]) => {
    const set = parquet.filter(
      (r) => r.scenario === scenario && r.order === order && r.group === group && r.codec === codec
    )
    assert.deepEqual(
      set.map((r) => r.rep),
      [1, 2, 3, 4, 5]
    )
    return set
  })
for (const [start, title] of [
  [0, "Zstandard"],
  [4, "Snappy"],
]) {
  write("### " + title)
  write(
    table(
      ["Input", "Device 16K", "Time 16K", "Device 128K", "Time 128K", ...(start ? [] : ["Write ms"])],
      scenarios.map((x) => {
        const sets = byScenario(x).slice(start, start + 4)
        return [
          x,
          ...sets.map((r) => mib(p50(r.map((x) => x.bytes)))),
          ...(start ? [] : [spread(sets[0].map((x) => x.writeMs))]),
        ]
      })
    )
  )
}
const regular = p50(byScenario("regular")[0].map((x) => x.bytes))
write(`The early device-first layout repeated the live key in every row. It used 11,463,194 bytes for the regular dataset. Reconstructing live keys from tags and timestamps, using delta encoding for time and changing the column encodings reduced that to ${n(regular)} bytes (${n(100 * (1 - regular / 11463194), 1)}% smaller) with the same codec and group size. The earlier run predates this code and serves as a historical comparison.

## Reproduce

Run from the repository root with the [test prerequisites](testing.md#run-the-suites). The following PowerShell sequence builds the instrumented binary into its own target directory. The long file test produces 200 measurements. The three server workloads run sequentially. Run each with the host otherwise idle.`)
write(
  [
    "~~~powershell",
    "cargo build --locked --release --features test-controls --bin monsterdb --example parquet_bench --target-dir target/measure",
    "$env:MONSTERDB_BIN = (Resolve-Path target/measure/release/monsterdb.exe).Path",
    "New-Item -ItemType Directory -Force -Path .local | Out-Null",
    ".\\target\\measure\\release\\examples\\parquet_bench.exe > .local/parquet-tuned.jsonl",
    "node api/suite.mjs bench",
    "node api/report.mjs --preview",
    "~~~",
  ].join("\n")
)
write(
  `Use \`node api/suite.mjs quick\` for a smaller smoke test. Use \`node api/report.mjs --check\` to validate this document against the committed measurements. To replace the report and its four data files with a new full run, use \`node api/report.mjs --capture\` and review the changes. The individual request ledger remains in \`.local\`.`
)
const markdown = output.join("\n\n") + "\n"
if (name === "--preview") console.info(markdown)
else if (name === "--capture") {
  await mkdir(evidence, { recursive: true })
  for (const [suffix, content] of [
    ["series", s],
    ["json", j],
    ["ledger", l],
  ])
    await writeFile(join(evidence, "bench-" + suffix + ".json"), JSON.stringify(content, null, 2) + "\n")
  await writeFile(
    join(evidence, "parquet-tuned.jsonl"),
    parquet.map((x) => JSON.stringify(x)).join("\n") + "\n"
  )
  await writeFile(doc, markdown)
  console.info("Published benchmark report and evidence")
} else {
  assert.equal(current, markdown)
  console.info("PASS benchmark evidence and report")
}
