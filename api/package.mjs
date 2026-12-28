// Native Windows and Debian distribution builder. Pack only explicitly selected source
// paths, independently verify every byte and exercise the extracted binaries.
import assert from "node:assert/strict"
import { execFileSync } from "node:child_process"
import { createHash } from "node:crypto"
import {
  copyFileSync,
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  writeFileSync,
  createReadStream,
} from "node:fs"
import { join, dirname, relative, basename, resolve } from "node:path"
import { fileURLToPath } from "node:url"
import { basePort } from "./ports.mjs"
const root = fileURLToPath(new URL("../", import.meta.url))
const debugTest = process.argv[2] === "--debug-test"
const profile = debugTest ? "debug" : "release"
const dist = join(root, "target", "dist", debugTest ? "debug-tests" : "")
const windows = process.platform === "win32"
const target = windows ? "x86_64-pc-windows-msvc" : "x86_64-unknown-linux-gnu"
const exe = windows ? ".exe" : ""
const tar = windows ? "tar.exe" : "tar"
const extension = windows ? ".zip" : ".tar.gz"
const harness = "tests/cluster/Cargo.toml"
assert(windows || process.platform === "linux")
assert.equal(process.arch, "x64")
function run(program, args, env = {}, options = {}) {
  return execFileSync(program, args, {
    cwd: root,
    env: { ...process.env, ...env },
    windowsHide: true,
    stdio: "inherit",
    ...options,
  })
}
function output(program, ...args) {
  return run(
    program,
    args,
    {},
    { encoding: "utf8", stdio: ["ignore", "pipe", "inherit"], maxBuffer: 128 << 20 }
  ).trim()
}
const rust = output("rustc", "-Vv")
assert(rust.includes("host: " + target))
const cargo = (...args) => run("cargo", args)
const ensure = (p) => mkdirSync(p, { recursive: true })
const text = (p) => readFileSync(p, "utf8")
const append = (base, path, content) => {
  const dest = join(base, path)
  ensure(dirname(dest))
  writeFileSync(dest, content, { flag: "wx" })
}
const sha256 = async (path) => {
  const h = createHash("sha256")
  for await (const buf of createReadStream(path)) h.update(buf)
  return h.digest("hex")
}
function* listFiles(dir, base = dir) {
  for (const x of readdirSync(dir, { withFileTypes: true }).sort((a, b) =>
    a.name.localeCompare(b.name, "en")
  )) {
    const file = join(dir, x.name)
    assert(!x.isSymbolicLink(), file)
    if (x.isDirectory()) yield* listFiles(file, base)
    else if (x.isFile()) yield relative(base, file).replaceAll("\\", "/")
  }
}
function metadata(file) {
  return JSON.parse(
    output(
      "cargo",
      "metadata",
      "--format-version",
      "1",
      "--filter-platform",
      target,
      "--locked",
      "--offline",
      "--manifest-path",
      file
    )
  )
}
function bundledNotices(server, runner, stage) {
  const crates = new Map()
  for (const graph of [server, runner]) {
    for (const p of graph.packages) if (p.source) crates.set(p.id, p)
  }
  const checksum = new Map()
  for (const lock of ["Cargo.lock", "tests/cluster/Cargo.lock"]) {
    for (const p of text(join(root, lock)).split("[[package]]").slice(1)) {
      const field = (k) => p.match(new RegExp("^" + k + ' = "([^"]+)"', "m"))?.[1]
      if (field("checksum")) checksum.set(field("name") + "@" + field("version"), field("checksum"))
    }
  }
  const extra = JSON.parse(text(join(root, "scripts/notices/index.json")))
  const contents = new Map(),
    catalog = []
  const notices = [
    "Third-party Rust components for MonsterDB and the local test launcher",
    "Generated from the locked " + target + " Cargo graphs. Includes build and test dependencies.",
    "See third-party.json for source links and checksums. Identical texts appear once here.",
  ]
  function include(bytes) {
    const id = createHash("sha256").update(bytes).digest("hex")
    if (!contents.has(id)) contents.set(id, bytes.toString("utf8"))
    return id
  }
  for (const p of Array.from(crates.values()).sort((a, b) => a.id.localeCompare(b.id, "en"))) {
    const dir = dirname(p.manifest_path),
      files = {}
    for (const item of readdirSync(dir, { withFileTypes: true }).sort((a, b) =>
      a.name.localeCompare(b.name, "en")
    )) {
      if (item.isFile() && /^(LICEN[CS]E|NOTICE|COPYING|COPYRIGHT|UNLICENSE)/i.test(item.name)) {
        files[item.name] = include(readFileSync(join(dir, item.name)))
      }
    }
    const supplied = extra[p.name]
    if (!Object.keys(files).length && supplied)
      files[supplied.path] = include(readFileSync(join(root, "scripts/notices", supplied.path)))
    const key = p.name + "@" + p.version
    const sha = checksum.get(key)
    assert(sha && Object.keys(files).length, "Check new dependency notices for " + key)
    const src = "https://crates.io/crates/" + p.name + "/" + p.version
    catalog.push({
      name: p.name,
      version: p.version,
      license: p.license,
      source: src,
      repository: p.repository,
      sha256: sha,
      notices: files,
      supplement: supplied,
    })
    notices.push("\n" + key + "    " + p.license + "    " + src)
    for (const [name, id] of Object.entries(files)) notices.push("  " + name + "    " + id)
  }
  for (const [id, body] of contents) notices.push("\n\n----- " + id + " -----\n\n" + body)
  append(stage, "third-party.json", JSON.stringify(catalog, null, 2) + "\n")
  append(stage, "THIRD-PARTY-NOTICES.txt", notices.join("\n") + "\n")
  const sys = join(output("rustc", "--print", "sysroot"), "share", "doc", "rust")
  append(stage, "rust-notices/COPYRIGHT-library.html.txt", readFileSync(join(sys, "COPYRIGHT-library.html")))
  for (const file of listFiles(join(sys, "licenses")))
    append(stage, "rust-notices/licenses/" + file, readFileSync(join(sys, "licenses", file)))
  console.log("Bundled", catalog.length, "dependency records and", contents.size, "unique notices")
}
function copyProject(stage) {
  const copy = (from, to = from) => {
    const src = join(root, from)
    assert(lstatSync(src).isFile(), from)
    // The standalone archive has no sibling broker repositories.
    if (from.endsWith(".md")) {
      const doc = text(src).replace(
        /\[([^\]]+)\]\((?:\.\.\/)+(?:edge|main)\/[^)]+\)/g,
        "$1 (workspace reference)"
      )
      append(stage, to, doc)
    } else {
      const dest = join(stage, to)
      ensure(dirname(dest))
      copyFileSync(src, dest)
    }
  }
  copy("target/" + profile + "/monsterdb" + exe, "monsterdb" + exe)
  copy("tests/cluster/target/" + profile + "/mdb-cluster-test" + exe, "mdb-cluster-test" + exe)
  for (const path of [
    "README.md",
    "Cargo.toml",
    "Cargo.lock",
    ".gitignore",
    ".prettierrc.json",
    "tests/process.rs",
    "tests/raft.rs",
    "tests/cluster/Cargo.toml",
    "tests/cluster/Cargo.lock",
    "tests/cluster/README.md",
    "tests/clients/npgsql/Client.csproj",
    "tests/clients/npgsql/Program.cs",
    "tests/clients/Probe.java",
    "tests/clients/probe.py",
    "tests/clients/parquet_check.py",
    "api/schema.graphql",
    "scripts/copy-pair-seed.ps1",
    "api/package.json",
    "api/package-lock.json",
    "examples/haproxy.cfg",
    "examples/standalone.yaml",
    "examples/mcp.yaml",
    "examples/mcp-lan.yaml",
    "examples/standalone-lan.yaml",
    "examples/standalone-password.yaml",
    "examples/cluster.yaml",
    "examples/pair.yaml",
    "examples/active-active-1.yaml",
    "examples/active-active-2.yaml",
    "examples/production.yaml",
    "schemas/monsterdb-config.schema.json",
    "examples/parquet_bench.rs",
    "tests/grafana/machines.json",
  ])
    copy(path)
  for (const dir of ["docs", "plans"]) {
    for (const rel of listFiles(join(root, dir))) copy(dir + "/" + rel)
  }
  for (const dir of [
    "src",
    "ui",
    "api/examples",
    "tests/cluster/src",
    "tests/cluster/fixtures",
    "tests/graph/fixtures",
    "scripts/notices",
    "tests/evidence",
  ]) {
    for (const rel of listFiles(join(root, dir))) {
      if (!/\.(rs|js|html|css|svg|graphql|json|jsonl|txt|influxql|promql|sql|lp)$/.test(rel)) continue
      copy(dir + "/" + rel)
    }
  }
  for (const name of readdirSync(join(root, "api"))) if (/\.[mc]js$/.test(name)) copy("api/" + name)
}

async function fingerprint(dir) {
  const result = {}
  for (const file of listFiles(dir)) {
    if (file !== "MANIFEST.json") result[file] = await sha256(join(dir, file))
  }
  return result
}
async function probe(dir) {
  const binary = join(dir, "monsterdb" + exe)
  const launcher = join(dir, "mdb-cluster-test" + exe)
  run(process.execPath, ["api/release.mjs", dir], { MONSTERDB_BIN: binary })
  // Exercise the documented SQL examples and the composition workload on the extracted server.
  run(process.execPath, ["api/mcp-fixture.mjs"], { MONSTERDB_BIN: binary })
  const lab = join(mkdtempSync(join(dist, "smoke-")), "lab with spaces")
  // Three nodes at offsets 0, 10 and 20 with four ports each.
  const port = await basePort(24)
  run(launcher, ["init", lab, port])
  run(launcher, ["check", lab, binary, "--prometheus"])
}
async function checkArchive(archive, expected) {
  const checksum = await sha256(archive)
  assert.equal(checksum, expected)
  // A portable archive must contain only regular paths from this package.
  const entries = output(tar, "-tf", archive).replaceAll("\\", "/").split(/\r?\n/)
  assert(entries.every((p) => !p.includes(":") && !p.startsWith("/") && !p.split("/").includes("..")))
  const extracted = mkdtempSync(join(dist, "verified-"))
  run(tar, ["-xf", archive, "-C", extracted])
  const manifest = JSON.parse(text(join(extracted, "MANIFEST.json")))
  const contents = await fingerprint(extracted)
  assert.deepEqual(contents, manifest.sha256)
  console.log("Verified", Object.keys(contents).length, "files")
  await probe(extracted)
  console.log("PASS extracted package", basename(archive), checksum)
}
ensure(dist)
if (process.argv[2] === "--check") {
  const file = resolve(process.argv[3])
  await checkArchive(
    file,
    text(file + ".sha256")
      .trim()
      .split(/\s+/)[0]
  )
} else {
  assert.equal(process.argv.length, debugTest ? 3 : 2)
  const tag = process.env.RELEASE_TAG
  assert(!(tag && debugTest), "A tagged release requires optimized binaries")
  if (tag) {
    const { packages } = JSON.parse(
      output("cargo", "metadata", "--no-deps", "--format-version", "1", "--locked")
    )
    const version = packages.find((p) => p.name === "monsterdb").version
    assert(tag === version || tag === "v" + version, "Release tag must match Cargo.toml version " + version)
  }
  const build = debugTest ? ["build", "--locked"] : ["build", "--locked", "--release"]
  cargo(...build, "--bin", "monsterdb")
  cargo(...build, "--manifest-path", harness)
  const main = metadata("Cargo.toml"),
    runner = metadata(harness)
  const version = main.packages.find((p) => p.id === main.resolve.root).version
  const label =
    "monsterdb-" + version + (debugTest ? "-debug" : "") + (windows ? "-windows-x86_64" : "-debian-amd64")
  const stage = mkdtempSync(join(dist, "stage-"))
  // Use a private path on every run. Do not overwrite an existing verified artifact.
  const destination = existsSync(join(dist, label + extension)) ? mkdtempSync(join(dist, "build-")) : dist
  const file = join(destination, label + extension)
  run(process.execPath, ["api/report.mjs", "--check"])
  copyProject(stage)
  bundledNotices(main, runner, stage)
  const manifest = { version, target, rust, sha256: await fingerprint(stage) }
  append(stage, "MANIFEST.json", JSON.stringify(manifest, null, 2) + "\n")
  run(tar, [windows ? "-acf" : "-czf", file, "-C", stage, "."])
  const expected = await sha256(file)
  await checkArchive(file, expected)
  append(destination, basename(file) + ".sha256", expected + "  " + basename(file) + "\n")
  console.info("Ready", file)
}
