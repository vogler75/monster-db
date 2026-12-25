// Launch a disposable, loopback-only server for a manual desktop client test.
// The optional query trace is available only in a local test-controls build.
import { Lab, fixture } from "./lab.mjs"
import { readFile, writeFile, access } from "node:fs/promises"
import { join } from "node:path"
import { setTimeout as delay } from "node:timers/promises"

process.env.MDB_TRACE_CLIENT_TEST = "1"
process.env.RUST_LOG = "monsterdb=info,openraft=error"
const lab = await Lab.create({ size: 1 })
let stopping = false
process.on("SIGINT", () => {
  stopping = true
})
try {
  const node = await lab.start()
  const pg = await node.pg()
  await pg.query("CREATE TABLE machines (machine TEXT PRIMARY KEY,site TEXT NOT NULL,properties JSONB)")
  await pg.query(
    "INSERT INTO machines VALUES ('M7','A','{\"model\":\"Press\"}'),('M8','B','{\"model\":\"Lathe\"}')"
  )
  await node.lp(await fixture("readings.lp"))
  await pg.end()
  const file = join(lab.dir, "machine-report.sql")
  await writeFile(file, (await fixture("report.sql")).trim() + ";\n")
  console.log(
    JSON.stringify({
      workspace: lab.dir,
      postgres: node.config.postgres,
      sql: file,
      log: join(node.dir, "server.log"),
    })
  )
  const until = Date.now() + 45 * 60 * 1000
  while (!stopping && Date.now() < until) {
    await delay(500)
    if (
      await access(join(lab.dir, "stop")).then(
        () => true,
        () => false
      )
    )
      break
    const action = await readFile(join(lab.dir, "restart"), "utf8").catch(() => "")
    if (action && action !== node.lastTestRestart) {
      node.lastTestRestart = action
      await node.kill()
      await node.start()
      await lab.ready()
      console.log("Restarted")
    }
  }
} finally {
  await lab.close(Boolean(process.env.KEEP_MONSTERDB_LAB))
}
