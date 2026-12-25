// Check the unpacked server over an entire five-minute chart interval.
// This test runs without fault controls.
import assert from "node:assert/strict"
import { mkdir, writeFile } from "node:fs/promises"
import { join } from "node:path"
import { setTimeout as delay } from "node:timers/promises"
import { chromium } from "playwright-core"
import { testLab, until, root, binary } from "./lab.mjs"
import { createHash } from "node:crypto"
import { createReadStream } from "node:fs"
import { basename } from "node:path"
assert(process.env.MONSTERDB_BIN, "Select a release executable with MONSTERDB_BIN")
const hash = createHash("sha256")
for await (const chunk of createReadStream(binary)) hash.update(chunk)
const digest = hash.digest("hex")
console.info("Testing", basename(binary), digest)
const dir = join(root, ".local", "soak-release")
await mkdir(dir, { recursive: true })
const duration = Number(process.env.MDB_SOAK_SECONDS || 310)
assert(Number.isInteger(duration) && duration >= 60 && duration <= 3600)
const browser = await chromium.launch({
  executablePath:
    process.env.MDB_CHROME ||
    (process.platform === "win32"
      ? "C:/Program Files/Google/Chrome/Application/chrome.exe"
      : process.platform === "darwin"
        ? "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
        : "/usr/bin/chromium"),
  headless: true,
})
try {
  await testLab(
    async (lab, first) => {
      const [viewer, receiver] = lab.nodes.filter((n) => n !== first)
      const sql = await viewer.pg()
      await sql.query("CREATE TABLE equipment(machine TEXT PRIMARY KEY,properties JSONB NOT NULL)")
      const machines = Array.from({ length: 160 }, (_, i) => "D" + String(i).padStart(3, "0"))
      const values = machines
        .map(
          (m, i) =>
            "('" + m + '\',\'{"zone":"' + String.fromCharCode(65 + (i % 4)) + '","batch":9007199254740993}\')'
        )
        .join(",")
      await sql.query("INSERT INTO equipment VALUES " + values)
      const stats = {
        digest,
        batches: 0,
        points: 0,
        total: 0,
        replays: 0,
        reads: 0,
        graphs: 0,
        leaders: [],
        freshAfterKill: null,
      }
      const countQuery = "SELECT COUNT(*) AS n, sum(temperature) AS t FROM readings"
      const verify = async (c) => {
        const row = (await c.query(countQuery)).rows[0]
        assert.equal(Number(row.n), stats.points)
        assert.equal(Number(row.t), stats.total)
        stats.reads++
      }
      const page = await browser.newPage({ viewport: { width: 1440, height: 1010 }, locale: "en-US" })
      const errors = []
      page.on("pageerror", (e) => errors.push(String(e)))
      page.on("request", (r) => {
        if (r.url().endsWith("/graphql") && r.postDataJSON().operationName === "NodeHistory") stats.graphs++
      })
      const start = Date.now()
      const untilTime = start + duration * 1000
      let failover = false,
        nextCheck = start,
        nextLog = start + 20000
      const screen = async (name) =>
        page.screenshot({ path: join(dir, name + ".png"), fullPage: true, animations: "disabled" })
      while (Date.now() < untilTime) {
        const now = Date.now(),
          k = stats.batches
        const elapsed = (now - start) / 1000
        const count = Math.floor(
          70 + 24 * Math.sin(elapsed * 0.062) + 15 * Math.sin(elapsed * 0.18) + 6 * Math.cos(elapsed * 1.1)
        )
        let total = 0
        const body = Array.from({ length: count }, (_, i) => {
          const d = (i + k * 7) % machines.length
          const temp = (1200 + ((d * 3 + k) % 256)) / 64
          total += temp
          return (
            "readings,machine=" +
            machines[d] +
            " temperature=" +
            temp +
            ",pressure=" +
            (302 + ((d * 5 + k) % 17)) / 64 +
            " " +
            now
          )
        }).join("\n")
        const id = "soak-" + k
        await receiver.lp(body, "ms", "lab", id)
        stats.points += count
        stats.batches++
        stats.total += total
        if (k % 43 === 0) {
          await viewer.lp(body, "ms", "lab", id)
          stats.replays++
        }
        if (!k) {
          await page.goto(viewer.admin + "/ui/")
          await page.locator(".activity .plot svg").waitFor()
          stats.leaders.push(first.id)
        }
        if (now >= nextCheck) {
          await verify(sql)
          nextCheck = now + 5000
        }
        if (now >= nextLog) {
          await screen("activity")
          console.log(
            "Active",
            Math.round(elapsed),
            "seconds",
            stats.points,
            "points",
            stats.graphs,
            "dashboard refreshes"
          )
          nextLog = now + 20000
        }
        if (!failover && elapsed > duration * 0.39) {
          failover = true
          const before = Date.now()
          await first.kill()
          const newLeader = await lab.ready()
          stats.leaders.push(newLeader.id)
          await viewer.lp(body, "ms", "lab", id)
          stats.replays++
          stats.freshAfterKill = Date.now() - before
          await verify(sql)
          await until(
            async () => (await page.locator(".page").innerText()).includes("2 / 3"),
            20000,
            "web UI detects missing member"
          )
          await screen("degraded")
          await first.start()
          await lab.ready()
          await until(
            async () => (await page.locator(".page").innerText()).includes("3 / 3"),
            20000,
            "dashboard catches up"
          )
          await verify(sql)
          console.log("Live UI recovered", JSON.stringify(stats))
        }
        await delay(Math.max(0, 250 + now - Date.now()))
      }
      await screen("overview")
      assert(stats.graphs >= duration / 9)
      const rollup =
        "SELECT e.properties->>'zone' AS zone, count(*) AS samples, avg(r.temperature) AS mean_c FROM equipment e JOIN readings r ON e.machine=r.machine GROUP BY 1 ORDER BY 1"
      await page.getByRole("link", { name: "Query editor" }).click()
      await page.getByLabel("Statement", { exact: true }).fill(rollup)
      await page.getByRole("button", { name: "Run query", exact: true }).click()
      await page.locator(".results .data").waitFor()
      await screen("rollup")
      assert.deepEqual(errors, [])
      await page.close()
      const check = async () => {
        for (const n of lab.live()) {
          const c = await n.pg()
          await verify(c)
          const result = await c.query(rollup)
          assert.equal(result.rows.length, 4)
          assert.equal(
            result.rows.reduce((a, r) => a + Number(r.samples), 0),
            stats.points
          )
          const i = (await n.influx("SELECT count(temperature) FROM readings")).results[0].series[0]
            .values[0][1]
          assert.equal(Number(i), stats.points)
          await c.end()
        }
      }
      await check()
      await lab.stop()
      await Promise.all(lab.nodes.map((n) => n.start()))
      await lab.ready()
      await check()
      stats.seconds = (Date.now() - start) / 1000
      await writeFile(join(dir, "results.json"), JSON.stringify(stats, null, 2))
      console.log(
        "PASS extended workload, sustained writes, replica and browser checks, failover and restart",
        JSON.stringify(stats)
      )
    },
    { controls: false, settings: { checkpoint_seconds: 5, retained_logs: 32, checkpoint_interval: 128 } }
  )
} finally {
  await browser.close()
}
