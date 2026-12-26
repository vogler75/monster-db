const assert = require("node:assert/strict")
const test = require("node:test")
const { readFileSync } = require("node:fs")
const { join } = require("node:path")
const { buildSchema, parse, validateSchema, validate } = require("graphql")
const load = (file) => readFileSync(join(__dirname, file), "utf8")
const schema = buildSchema(load("schema.graphql"))

test("redundancy operations fit the management and dashboard contract", () => {
  assert.deepEqual(validateSchema(schema), [])
  const operations = parse(`
    fragment Progress on RedundancyOperation { requestId phase epoch activeNodeId errorCode }
    fragment Panel on Redundancy {
      pairId epoch localNodeId activeNodeId role state writable lastContact lagEntries
      localDurableIndex localAppliedIndex peerDurableIndex peerAppliedIndex
      snapshotBytes snapshotTotal lastVerifiedIndex preservedEpochs
      settings { revision ackTimeoutMs }
      currentOperation { ...Progress }
    }
    query PanelStatus { redundancy { ...Panel } }
    subscription Watch { redundancyChanged { ...Panel } }
    query Resume($id:ID!) { redundancyOperation(requestId:$id) { ...Progress } }
    mutation Switch($input:SwitchActiveInput!) { switchActive(input:$input) { ...Progress } }
    mutation Settings($input:RedundancySettingsInput!) { updateRedundancySettings(input:$input) { ...Progress } }
    mutation Recover($input:PromotePassiveInput!) { promotePassive(input:$input) { ...Progress } }
    mutation Confirm($input:ConfirmActiveInput!) { confirmActive(input:$input) { ...Progress } }
  `)
  assert.deepEqual(validate(schema, operations), [])
})

test("a switch needs both identities and epoch, emergency promotion also needs fencing and loss acceptance", () => {
  for (const [field, body] of [
    ["switchActive", 'targetNodeId:"2"'],
    ["promotePassive", 'fencedNodeId:"1"'],
    ["confirmActive", 'fencedNodeId:"2"'],
    ["updateRedundancySettings", "ackTimeoutMs:2000"],
  ]) {
    const query = parse(
      "mutation { " +
        field +
        '(input:{requestId:"req",pairId:"pair",expectedEpoch:"1",' +
        body +
        "}){phase} }"
    )
    const errors = validate(schema, query)
    assert(
      errors.some((e) => /required/i.test(e.message)),
      JSON.stringify(errors)
    )
  }
})
