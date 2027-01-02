// The separately hosted console against a real server. No mock API.
import assert from "node:assert/strict"
import { spawn } from "node:child_process"
import { createHash, randomBytes } from "node:crypto"
import { once } from "node:events"
import { readFile } from "node:fs/promises"
import http from "node:http"
import https from "node:https"
import { join } from "node:path"
import { chromium } from "playwright-core"
import { serve } from "./dashboard.mjs"
import { Lab, root, testLab, fixture } from "./lab.mjs"
import { provisionTLS } from "./lab-tls.mjs"

const executablePath =
  process.env.MDB_CHROME ||
  (process.platform === "win32"
    ? "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe"
    : process.platform === "darwin"
      ? "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
      : "/usr/bin/chromium")
// fetch cannot set the Host header.
const status = (url, headers, method = "GET") =>
  new Promise((done, fail) =>
    http
      .request(url, { method, headers }, (res) => done(res.resume().statusCode))
      .on("error", fail)
      .end()
  )
await assert.rejects(serve("http://127.0.0.1:8089", { listen: "0.0.0.0" }), /HTTPS and accounts/)
await assert.rejects(serve("http://127.0.0.1:8089/ui/"), /management address/)
// The command itself, with a private certificate authority and a sign-in.
async function secure() {
  const lab = await Lab.create({ size: 3, controls: false })
  let host,
    success = false
  try {
    await provisionTLS(lab)
    const token = randomBytes(32).toString("hex")
    const token_hash = createHash("sha256").update(token).digest("hex")
    const authority = join(lab.dir, "clients.crt")
    const ca = await readFile(authority)
    const headers = { authorization: "Bearer " + token }
    for (const n of lab.nodes) {
      const accounts = [{ id: "root", token_hash, role: "admin", databases: [] }]
      Object.assign(n.config, { profile: "secure", accounts })
      n.status = async () => {
        const url = "https://" + n.config.admin + "/cluster/status"
        const [res] = await once(https.get(url, { ca, agent: false, timeout: 3000, headers }), "response")
        return JSON.parse(Buffer.concat(await res.toArray()).toString())
      }
    }
    const node = await lab.start()
    const args = [join(root, "api", "dashboard.mjs"), "https://" + node.config.admin, "--port", "0"]
    host = spawn(process.execPath, args, {
      env: { ...process.env, NODE_EXTRA_CA_CERTS: authority },
      stdio: ["ignore", "pipe", "inherit"],
      windowsHide: true,
    })
    const [line] = await once(host.stdout, "data")
    const page = await browser.newPage()
    page.setDefaultTimeout(15000)
    await page.goto(String(line).match(/http:\S+/)[0])
    const secret = page.getByLabel("Password or access token")
    await secret.fill("wrong")
    await secret.press("Enter")
    await page.locator(".error-box").getByText("rejected").waitFor()
    await secret.fill(token)
    await secret.press("Enter")
    await page.locator(".activity .plot svg").waitFor()
    console.info("PASS separately hosted console signs in to an HTTPS cluster")
    success = true
  } finally {
    host?.kill()
    await lab.close(!success)
  }
}
const browser = await chromium.launch({ executablePath, headless: true })
try {
  await testLab(
    async (_, node) => {
      await node.lp(await fixture("readings.lp"))
      await node.persist()
      const { app, url } = await serve(node.admin, { port: 0 })
      try {
        assert.equal(await status(url + "/ui/", { host: "example.org" }), 403)
        assert.equal(await status(url + "/graphql", { origin: "https://example.org" }, "POST"), 403)
        assert.equal(await status(url + "/ui/none.js"), 404)
        assert.equal(await status(url + "/cluster/status"), 404)
        const page = await browser.newPage()
        page.setDefaultTimeout(15000)
        const errors = [],
          external = []
        page.on("pageerror", (error) => errors.push(error.message))
        page.on("request", (r) => {
          if (r.url().startsWith("http") && !r.url().startsWith(url + "/")) external.push(r.url())
        })
        await page.goto(url)
        await page.locator(".activity .plot svg").waitFor()
        await page.getByRole("link", { name: "Query editor", exact: true }).click()
        await page.getByLabel("Query language", { exact: true }).selectOption("SQL")
        await page.getByLabel("Statement", { exact: true }).fill("SELECT 42 AS hosted")
        await page.getByRole("button", { name: "Run query", exact: true }).click()
        await page.locator(".results .data").getByText("42", { exact: true }).first().waitFor()
        await page.getByRole("link", { name: "Databases", exact: true }).click()
        const files = page.locator("details.files")
        await page.getByRole("tab", { name: "Storage", exact: true }).click()
        if (!(await files.evaluate((e) => e.open))) await files.locator("summary").click()
        const saved = page.waitForEvent("download")
        await files.getByRole("button", { name: "Download file", exact: true }).first().click()
        assert.equal(await (await saved).failure(), null)
        assert.deepEqual(errors, [])
        assert.deepEqual(external, [])
        console.info("PASS separately hosted console, query, file download and rejected origins")
        await node.kill()
        await page.getByText("Connection lost.").first().waitFor()
        console.info("PASS separately hosted console reports a stopped server")
      } finally {
        app.closeAllConnections()
        app.close()
      }
    },
    { size: 1, controls: false }
  )
  await secure()
} finally {
  await browser.close()
}
