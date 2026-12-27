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
  for (const name of [
    "standalone",
    "standalone-lan",
    "cluster",
    "pair",
    "active-active-1",
    "active-active-2",
    "production",
  ]) {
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

test("active-active examples use separate storage and the same peer contract", () => {
  const [a, b] = [1, 2].map((n) => example("active-active-" + n))
  assert.deepEqual(a.cluster.active_active, b.cluster.active_active)
  assert(!("tables" in a.cluster.active_active))
  assert.deepEqual(a.cluster.voters, b.cluster.voters)
  assert.notEqual(a.storage.data_dir, b.storage.data_dir)
  assert.equal(new Set([...Object.values(a.network), ...Object.values(b.network)]).size, 8)
  for (const [key, value] of [
    ["catalog_owner", 3],
    ["tables", ["power"]],
    ["ack_timeout_ms", 99],
    ["max_queue_bytes", 0],
    ["reserve_bytes", 0],
    ["clock_skew_warning_ms", 0],
    ["max_clock_drift_ms", 999],
  ]) {
    const node = example("active-active-1")
    node.cluster.active_active[key] = value
    assert.equal(check(node), false, key)
  }
})

test("a cluster can set its election timing", () => {
  const node = example("cluster")
  node.cluster.election = { heartbeat_ms: 400, timeout_min_ms: 2000, timeout_max_ms: 4000 }
  assert(check(node), JSON.stringify(check.errors))
  for (const [key, value] of [
    ["heartbeat_ms", 49],
    ["timeout_min_ms", 30001],
    ["timeout_max_ms", 60001],
    ["timeout_ms", 1000],
  ]) {
    const wrong = example("cluster")
    wrong.cluster.election = { [key]: value }
    assert.equal(check(wrong), false, key)
  }
})

test("a pair can require two copies", () => {
  const node = example("pair")
  node.cluster.pair.require_two_copies = true
  assert(check(node), JSON.stringify(check.errors))
  node.cluster.pair.require_two_copies = "yes"
  assert.equal(check(node), false)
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
