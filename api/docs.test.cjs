const test = require("node:test")
const assert = require("node:assert/strict")
const fs = require("node:fs")
const path = require("node:path")
const { buildSchema, parse, validate } = require("graphql")
const root = path.resolve(__dirname, "..")
const load = (name) => fs.readFileSync(path.resolve(root, name), "utf8")

test("local links, heading anchors and fenced examples in the English guides", () => {
  const guides = (dir) =>
    fs
      .readdirSync(path.join(root, dir))
      .filter((name) => name.endsWith(".md"))
      .map((name) => path.posix.join(dir, name))
  assert.deepEqual(guides("."), ["AGENTS.md", "README.md"], "Keep other documents in docs or plans")
  const files = [...guides("."), ...guides("docs"), ...guides("plans"), "tests/cluster/README.md"]
  const schema = buildSchema(load("api/schema.graphql"))
  assert(files.includes("docs/architecture.md") && files.includes("docs/json-sql.md"))
  for (const name of files) {
    const text = load(name)
    assert.equal((text.match(/^\x60\x60\x60/gm) ?? []).length % 2, 0, name)
    assert(!text.includes("\u00a7"), name)
    for (const [, url] of text.matchAll(/\]\(([^)]+)\)/g)) {
      if (/^https?:/.test(url)) continue
      const [file, id] = decodeURIComponent(url).split("#")
      const target = file ? path.resolve(root, path.dirname(name), file) : path.resolve(root, name)
      assert(fs.existsSync(target), name + " -> " + url)
      if (id) {
        const anchors = Array.from(load(target).matchAll(/^#+ (.+)$/gm), (m) =>
          m[1]
            .trim()
            .toLowerCase()
            .replace(/[^\p{L}\p{N}\s_-]/gu, "")
            .replace(/\s/g, "-")
        )
        assert(anchors.includes(id), name + " -> " + url)
      }
    }
    for (const [, body] of text.matchAll(/^\x60{3}json\r?\n([\s\S]*?)^\x60{3}/gm)) JSON.parse(body)
    for (const [, body] of text.matchAll(/^\x60{3}graphql\r?\n([\s\S]*?)^\x60{3}/gm)) {
      assert.deepEqual(validate(schema, parse(body)), [], name + " contains an invalid GraphQL example")
    }
  }
  assert.equal((load("docs/json-sql.md").match(/^\x60{3}sql$/gm) ?? []).length, 6)
})
