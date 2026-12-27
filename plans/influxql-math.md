# Math in InfluxQL SELECT

**Status** — Implemented. The [InfluxDB profile](../docs/compatibility.md#math-in-select) covers its use.

**Goal** — Accept arithmetic on fields and aggregates in the InfluxQL `SELECT` list, with the results InfluxDB 1.8 gives. Grafana dashboards that flip a sign or convert a unit then work unchanged.

```sql
SELECT "value" * -1 FROM "PV.Calc.FlowWatt" WHERE $timeFilter
SELECT mean("value") / 1000 AS "kW" FROM "PV.Calc.FlowWatt" WHERE $timeFilter GROUP BY time($__interval) fill(null)
```

## Cause

The [parser](../src/influx/parser.rs) accepts only a column or `function(column)` as a `SELECT` item. After `"value"` it expects `AS`, a comma or `FROM`. It finds `*` and reports `SELECT requires FROM`, which does not name the real problem.

Division fails earlier. The lexer treats every `/` as the start of a regular expression, so `"value" / 1000` ends in `unterminated quoted value`. `%` is not a known character.

The limit is in the parser and in the one-to-one link between a `SELECT` item and a result column. Storage and DataFusion are not affected.

## Scope

| Expression | Result |
| --- | --- |
| `value * -1`, `-value`, `(value - 32) / 1.8` | Supported |
| `mean(value) * 2`, `max(value) - min(value)` | Supported |
| `voltage * current` | Supported for fields of the same point |
| `+ - * / %` and parentheses | Supported with the usual precedence |
| `* * 2`, `mean(*) / 2`, `/re/ * 2` | Rejected with a clear error, as in InfluxDB |
| `value * mean(value)` | Rejected, like other mixes of columns and aggregates |
| `1 + 1` without a field | Rejected |
| `mean(value * 2)` | Rejected. InfluxDB 1.8 needs a subquery for it. |
| Math in `WHERE`, bitwise operators, functions such as `abs()` | Not part of this change |

## Behavior

These rules follow the InfluxDB 1.8.10 and [InfluxQL](https://github.com/influxdata/influxql/blob/master/ast.go) sources, except where noted.

| Topic | Rule |
| --- | --- |
| Column name | `AS` wins. Otherwise join the fields and functions used with `_`. `value * -1` is `value`, `mean(v) * 2` is `mean` and `a + b` is `a_b`. Existing numbering handles duplicates. |
| Missing value | An operand that is `NULL` makes the result `NULL`. |
| `fill()` | Fills the aggregates first, then calculates. `mean(v) * 2` with `fill(1)` gives 2 in an empty window. |
| Timestamp | `last(v) * -1` keeps the time of the selected point, like `last(v)`. |
| Integers | `+ - * %` stay integers. Division returns a float. |
| Division by zero | Returns 0. An integer `% 0` also returns 0, a float `% 0` returns `NULL`. |
| Overflow | Error `22003`, as for aggregates today. InfluxDB wraps silently. |
| Unsigned fields | `+ - * %` return a signed integer, so `value * -1` works. Division returns a float. InfluxDB wraps negative results and divides unsigned values as integers. |
| Decimal columns | Calculate as floats. |
| Text and Boolean columns | Error `expected numeric field`. |

## Implementation

Calculate in Rust after `fill()`, not in DataFusion. Pushing the math into the plan would apply it before filling and give different results. DataFusion keeps returning the plain columns and aggregates, so scans, projection and the time limit do not change.

1. **Lexer** — Add `%`. Read `/` as division when the previous token ends an operand. That is a quoted identifier, `)` or a word other than `SELECT`, `FROM` or `BY`. Everywhere else it still starts a regular expression.
2. **Parser** — Replace the function and column in `Item` with an expression of literals, references, negation and binary operators. Parse by precedence. `*` is a wildcard only where an operand is expected. Limit nesting to 24 levels and one item to 64 operators, because evaluation is recursive.
3. **Column planning** — Let `columns()` in [aggregate.rs](../src/influx/aggregate.rs) return two lists. Inputs are the function and column pairs to read, one per reference. Outputs hold a name, a result type and an expression over the inputs. A plain item is an output that refers to one input.
4. **Execution** — Pass the inputs to [fusion.rs](../src/influx/fusion.rs), which needs no change. In `select()` in [mod.rs](../src/influx/mod.rs), run `fill()` on the inputs, apply offset and limit, then calculate the outputs. Charge added columns to the existing memory budget.
5. **Errors** — Report an unexpected token after a `SELECT` item by name, not as a missing `FROM`.

Do not merge repeated references. `fusion.rs` returns a selector's own timestamp only when there is exactly one input, so merging `last(v), last(v) * -1` would change its timestamp. Test repeated aggregates such as `max(v) - max(v)`, because DataFusion can reject duplicate column names.

## Tests

- **Parser** — The reported query with and without spaces, precedence, parentheses, negative literals and every rejected form. Regular expressions after `FROM`, `=~`, `SELECT`, `GROUP BY` and `(` must still parse.
- **Execution** — Raw fields, windows with each `fill()` mode, tag groups, two fields with a gap, integer and unsigned fields, division by zero, overflow and selector timestamps.
- **Reference** — Add math queries to [reference.mjs](../api/reference.mjs), which compares results with InfluxDB 1.8.10. Leave out the documented differences.
- **Grafana** — Run the reported query in a panel.

Update the InfluxDB profile in [compatibility](../docs/compatibility.md#influxdb-18-profile) with the operators and the differences.

## Done when

The reported query draws a chart in Grafana, supported expressions match InfluxDB 1.8.10 apart from the listed differences, and existing InfluxQL tests pass unchanged.
