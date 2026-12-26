// Make a portable backup from the offline copy, never start the original instance.
import assert from "node:assert/strict"
import { execFile } from "node:child_process"
import { createWriteStream } from "node:fs"
import { access, readFile, realpath, rename, stat, writeFile } from "node:fs/promises"
import { join } from "node:path"
import { pipeline } from "node:stream/promises"
import { promisify } from "node:util"
import { inventory } from "./pair-inventory.mjs"
import { binary, Server, until } from "./lab.mjs"

assert.equal(process.platform, "win32")
const active = process.argv[2] === "--active-active"
const root = active ? "D:\\MonsterDB\\active-active" : "D:\\MonsterDB\\redu"
const dir = join(root, active ? "seed" : "source")
const out = active ? root : join(root, "node1")
for (const path of [dir, join(dir, "data"), out]) assert.equal(await realpath(path), path)
const copy = JSON.parse(await readFile(join(dir, "copy.json"), "utf8"))
assert(copy.bytes > 0 && copy.files > 0)
await access(binary)
const archive = join(out, "scada.mdbpack")
const tmp = archive + ".partial"
const node = new Server(
  dir,
  {
    profile: "standalone",
    database: "scada",
    cluster_id: "scada-single",
    node_id: 1,
    data_dir: "data",
    voters: ["127.0.0.1:24082"],
    http: "127.0.0.1:24080",
    postgres: "127.0.0.1:24081",
    raft: "127.0.0.1:24082",
    admin: "127.0.0.1:24083",
  },
  {}
)
const manifest = { copy }
const verify = async (path) => {
  const { stdout } = await promisify(execFile)(binary, ["verify", "--backup", path], {
    windowsHide: true,
    env: { ...process.env, TMP: dir, TEMP: dir },
    timeout: 3600000,
  })
  const info = JSON.parse(stdout)
  assert(info.verified && info.files > 0 && info.origin === node.config.cluster_id)
  return info
}
{
  assert.equal(process.argv.length, active ? 3 : 2)
  await Promise.all(
    [archive, tmp, join(out, "seed.json")].map((path) => assert.rejects(stat(path), { code: "ENOENT" }))
  )
  await node.start(false)
  try {
    const status = await until(
      async () => {
        const s = await node.status()
        return s.ready && s
      },
      900000,
      "offline SCADA copy",
      1000
    )
    assert.equal(status.cluster_id, node.config.cluster_id)
    manifest.inventory = await inventory(node)
    console.info("SCADA baseline", manifest.inventory.length, manifest.inventory.slice(0, 2))
    const response = await fetch(node.admin + "/cluster/backup", {
      method: "POST",
      redirect: "error",
      signal: AbortSignal.timeout(3600000),
    })
    assert.equal(response.status, 200)
    const bytes = Number(response.headers.get("content-length"))
    assert(Number.isSafeInteger(bytes) && bytes > 0)
    await pipeline(response.body, createWriteStream(tmp, { flags: "wx" }))
    assert.equal((await stat(tmp)).size, bytes)
    manifest.bytes = bytes
    console.info("Export complete", bytes)
  } finally {
    await node.kill()
  }
  manifest.backup = await verify(tmp)
  await writeFile(join(out, "seed.json"), JSON.stringify(manifest, null, 2) + "\n", { flag: "wx" })
  await rename(tmp, archive)
  console.info("Verified", manifest.backup)
}
