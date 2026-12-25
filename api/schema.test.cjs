const test = require("node:test")
const assert = require("node:assert/strict")
const fs = require("node:fs")
const path = require("node:path")
const {
  buildSchema,
  parse,
  validateSchema,
  validate,
  getVariableValues,
  executeSync,
  getOperationAST,
  Kind,
  separateOperations,
} = require("graphql")

const read = (file) => fs.readFileSync(path.join(__dirname, file), "utf8")
const schema = buildSchema(read("schema.graphql"))
const operations = separateOperations(parse(read("examples/dashboard.graphql")))
const samples = require("./examples/variables.json")

function checkVariables(name, values) {
  const operation = getOperationAST(operations[name], name)
  return getVariableValues(schema, operation.variableDefinitions, values)
}

test("management schema is internally consistent", () => {
  assert.deepEqual(validateSchema(schema), [])
})

test("each root field has a complete, independently usable example", () => {
  const covered = new Set()
  for (const [name, doc] of Object.entries(operations)) {
    assert.deepEqual(validate(schema, doc), [], name)
    const op = getOperationAST(doc, name)
    for (const field of op.selectionSet.selections) {
      assert.equal(field.kind, Kind.FIELD)
      covered.add(op.operation + "." + field.name.value)
    }
  }
  for (const kind of ["query", "mutation", "subscription"]) {
    for (const field of Object.keys(schema.getRootType(kind).getFields())) {
      assert.ok(covered.has(kind + "." + field), field)
    }
  }
})

test("all dashboard variables and both table variants match the contract", () => {
  assert.deepEqual(Object.keys(samples).sort(), Object.keys(operations).sort())
  for (const [name, values] of Object.entries(samples)) {
    assert.deepEqual(checkVariables(name, values).errors, undefined, name)
  }
  const series = require("./examples/series.json")
  assert.equal(checkVariables("NewTable", series).errors, undefined)
  const writable = series.input.columns
  const mapped = samples.PublishMeasurement.input
  assert.equal(series.input.name, mapped.measurement)
  assert.deepEqual(
    writable.filter((c) => c.role === "TAG").map((c) => c.name),
    mapped.tags.map((t) => t.alias)
  )
  assert.deepEqual(
    writable.filter((c) => c.role === "FIELD").map((c) => c.name),
    mapped.fields.map((f) => f.alias)
  )
})

test("telemetry example projects a JSONB path into a typed column", () => {
  const telemetry = require("./examples/telemetry.json")
  const { coerced, errors } = checkVariables("NewTable", telemetry)
  assert.equal(errors, undefined)
  const columns = coerced.input.columns
  const temp = columns.find((c) => c.name === "temp_c")
  assert.equal(temp.dataType, "FLOAT64")
  assert.equal(columns.find((c) => c.name === temp.generatedJson.sourceColumn).dataType, "JSONB")
  assert.equal(temp.generatedJson.path, "$.data.temperature")
})

test("invalid language, missing revision and missing job ID are rejected", () => {
  assert.ok(checkVariables("Execute", { input: { ...samples.Execute.input, language: "UNKNOWN" } }).errors)
  const table = { ...samples.NewTable.input }
  delete table.expectedCatalogRevision
  assert.ok(checkVariables("NewTable", { input: table }).errors)
  assert.ok(checkVariables("Poll", {}).errors)
})

test("result page preserves nanoseconds, null cells and 64-bit values as text", () => {
  const rows = [["2025-01-01T00:00:00.123456789Z", null, "9007199254740993"]]
  const result = executeSync({
    schema,
    document: operations.Results,
    variableValues: samples.Results,
    rootValue: {
      queryPage: ({ id }) => ({
        jobId: id,
        rows,
        pageInfo: { hasNextPage: false, endCursor: null },
        columns: [
          { name: "time", dataType: "TIMESTAMP_NS", nullable: false },
          { name: "value", dataType: "FLOAT64", nullable: true },
          { name: "count", dataType: "UINT64", nullable: false },
        ],
      }),
    },
  })
  assert.equal(result.errors, undefined)
  assert.deepEqual(result.data.queryPage.rows, rows)
})
