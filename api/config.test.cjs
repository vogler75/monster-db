const assert = require("node:assert/strict")
const { readFileSync } = require("node:fs")
const { join } = require("node:path")
const test = require("node:test")
const Ajv = require("ajv")
const { parse } = require("yaml")
const schema = require("../schemas/monsterdb-config.schema.json")
const check = new Ajv({ validateFormats: false }).compile(schema)
const example = (name) => parse(readFileSync(join(__dirname, "../examples", name + ".yaml"), "utf8"))

test("YAML examples match the generated node schema", () => {
  for (const name of ["standalone", "standalone-lan", "cluster", "pair", "production"]) {
    const node = example(name)
    if (name === "production") {
      // Supply syntactically valid digests in place of intentionally invalid credentials.
      assert.equal(check(node), false)
      node.security.accounts.forEach((a, i) => {
        a.token_hash = String(i).repeat(64)
      })
    }
    assert(check(node), JSON.stringify(check.errors))
  }
})

test("Anonymous read access requires explicit client networks", () => {
  const node = example("standalone-lan")
  const reader = node.security.anonymous_read_access
  reader.address = "192.168.1.7"
  assert.equal(check(node), false)
  delete reader.address
  delete reader.allowed_cidrs
  assert.equal(check(node), false)
  reader.allowed_cidrs = []
  assert.equal(check(node), false)
})

test("Anonymous write access requires explicit client networks", () => {
  const node = example("standalone-lan")
  node.security.anonymous_write_access = { database: "lab", allowed_cidrs: ["192.168.1.0/24"] }
  assert(check(node), JSON.stringify(check.errors))
  node.security.anonymous_write_access.allowed_cidrs = []
  assert.equal(check(node), false)
  delete node.security.anonymous_write_access.allowed_cidrs
  assert.equal(check(node), false)
})

test("schema rejects unknown, misplaced, missing and out-of-range settings", () => {
  for (const edit of [
    (n) => {
      n.profile = "test"
    },
    (n) => {
      n.node_id = 1
    },
    (n) => {
      n.security = { typo: true }
    },
    (n) => {
      delete n.network.admin
    },
    (n) => {
      n.cluster.voters = []
    },
    (n) => {
      n.storage.checkpoint_seconds = 0
    },
    (n) => {
      n.graphql.allowed_origins = "*"
    },
  ]) {
    const node = example("standalone")
    edit(node)
    assert.equal(check(node), false, String(edit))
  }
})
