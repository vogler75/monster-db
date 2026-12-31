//! Public contract. Keep JSON Schema discovery and per-call checks together.
use super::{J, Principal, Scope, json};
use crate::error::{Error, Result};
use rmcp::model::{Tool, ToolAnnotations};
use std::sync::LazyLock;

pub fn visible(p: &Principal, name: &str) -> bool {
    match name {
        "get_replication" => p.monitor,
        "get_status" | "get_sql_help" => true,
        "apply_graph_changes" | "find_graph_nodes" | "resolve_graph_measurements" => {
            p.grants.keys().any(|db| {
                p.allows(db, Scope::Read)
                    && p.allows(db, Scope::CatalogRead)
                    && (name != "apply_graph_changes" || p.allows(db, Scope::Write))
            })
        }
        "list_databases" | "list_objects" | "describe_object" => p.any(Scope::CatalogRead),
        "prepare_change" | "execute_change" | "get_operation" => p.changes(),
        _ => p.any(Scope::Read),
    }
}
pub fn authorized(p: &Principal, name: &str, a: &J) -> bool {
    if !visible(p, name) {
        return false;
    }
    let Some(db) = a["database"].as_str() else {
        return true;
    };
    match name {
        "apply_graph_changes" => {
            p.allows(db, Scope::Write)
                && p.allows(db, Scope::Read)
                && p.allows(db, Scope::CatalogRead)
                && (a["createIfMissing"] != true || p.allows(db, Scope::Ddl))
        }
        "find_graph_nodes" | "resolve_graph_measurements" => {
            p.allows(db, Scope::Read) && p.allows(db, Scope::CatalogRead)
        }
        "list_objects" | "describe_object" => p.allows(db, Scope::CatalogRead),
        "prepare_change" | "execute_change" | "get_operation" => p
            .grants
            .get(db)
            .is_some_and(|s| s.iter().any(|s| s.changes())),
        _ => p.allows(db, Scope::Read),
    }
}

fn string(desc: &str) -> J {
    json!({"type":"string","minLength":1,"description":desc})
}
fn integer(max: u64) -> J {
    json!({"type":"integer","minimum":1,"maximum":max})
}
fn boolean(desc: &str) -> J {
    json!({"type":"boolean","description":desc})
}
fn choices(values: &[&str]) -> J {
    json!({"type":"string","enum":values})
}
fn params() -> J {
    json!({"type":"array","description":"SQL only. Number consecutively from $1. Use strings for timestamps, 64-bit numbers, decimals and JSON. Null means SQL NULL.","maxItems":1024,
    "items":{"type":"object","required":["name","dataType","value"],"additionalProperties":false,
        "properties":{"name":string("$1, $2, …"),"dataType":string("MonsterDB type such as TEXT, FLOAT64 or INT64"),"value":{"type":["string","number","boolean","null"]}}}})
}
fn page(mut props: J) -> J {
    props["pageSize"] = integer(500);
    props["cursor"] =
        string("Continuation from pageInfo.endCursor. Keep filters and owner unchanged.");
    props
}
fn tool(name: &'static str, desc: &'static str, required: &[&str], props: J, out: J) -> Tool {
    let mut fields = json!({
        "nodeId":{"type":"string"},"observedAt":{"type":"string"},"database":{"type":"string"},
        "warnings":{"type":"array","items":{"type":"string"}},
        "error":{"type":"object","properties":{
            "code":{"type":"string"},"message":{"type":"string"},
            "sqlState":{"type":"string"},"help":{"type":["string","null"]}
        }}
    });
    fields
        .as_object_mut()
        .unwrap()
        .extend(out.as_object().unwrap().clone());
    let schema = json!({"type":"object","properties":props,"required":required,"additionalProperties":false});
    let result = json!({"type":"object","properties":fields,"required":["nodeId","observedAt"]});
    let mutates = matches!(name, "execute_change" | "apply_graph_changes");
    Tool::new(name, desc, schema.as_object().unwrap().clone())
        .with_raw_output_schema(std::sync::Arc::new(result.as_object().unwrap().clone()))
        .with_annotations(
            ToolAnnotations::new()
                .read_only(!mutates && name != "cancel_query")
                .destructive(mutates)
                .idempotent(!matches!(
                    name,
                    "prepare_change" | "run_query" | "explain_sql" | "get_tag_values"
                ))
                .open_world(false),
        )
}

pub fn definitions() -> &'static [Tool] {
    static TOOLS: LazyLock<Vec<Tool>> = LazyLock::new(|| {
        let db = string("Exact native database name from list_databases");
        let kind = choices(&[
            "RELATIONAL",
            "TIME_SERIES",
            "EXTERNAL",
            "SQL_VIEW",
            "MEASUREMENT",
            "INFLUX_DATABASE",
            "GRAPH",
        ]);
        let req = string(
            "Client-chosen unique ID up to 128 bytes. Reuse only for the identical operation on its original writer.",
        );
        let handle = string("Job handle from run_query, get_tag_values or explain_sql");
        let page_info = json!({"type":"object","required":["hasNextPage","endCursor"],
            "properties":{"hasNextPage":{"type":"boolean"},"endCursor":{"type":["string","null"]}}});
        let columns = json!({"type":"array","items":{
            "type":"object","required":["name","dataType","nullable"],
            "properties":{"name":{"type":"string"},"dataType":{"type":"string"},"nullable":{"type":"boolean"},
                "role":{"type":"string"},"generatedJson":{"type":["object","null"]}}
        }});
        let items = json!({
            "items":{"type":"array","items":{"type":"object","required":["id","name"],"properties":{
                "id":{"type":"string"},"name":{"type":"string"},"quotedName":{"type":"string"},"kind":kind,
                "columns":columns,"estimatedRows":{"type":"string"},"readOnly":{"type":"boolean"},
                "signature":{"type":"array","description":"One tuple per column: name, dataType, role, nullable.",
                    "items":{"type":"array","minItems":4,"maxItems":4}},
                "dependencies":{"type":"array"},"definition":{"type":"string"},
                "defaultInfluxRouting":{"type":"string"},"influxNames":{"type":"array"},"influxNamesTruncated":{"type":"boolean"}
            }}},"pageInfo":page_info,"catalogRevision":{"type":"string"}
        });
        let query = json!({
            "handle":{"type":"string"},"state":choices(&["RUNNING","SUCCEEDED","CANCELLED","FAILED","EXPIRED"]),
            "language":{"type":"string"},"readIndex":{"type":"string"},"pollAfterMs":{"type":"integer"},
            "snapshotWarnings":{"type":"array","items":{"type":"string"}},"currentWarnings":{"type":"array","items":{"type":"string"}},
            "executionMs":{"type":["number","null"]},"elapsedMs":{"type":"number"},"rowsProduced":{"type":"string"},
            "truncated":{"type":"boolean"},"columns":columns,
            "rows":{"type":"array","items":{"type":"array","items":{"type":["string","number","boolean","null"]}}},
            "pageInfo":page_info,"expiresAt":{"type":["string","null"]},
            "plan":{"type":"object","properties":{"analyze":{"type":"boolean"},"operatorsTruncated":{"type":"boolean"},
                "operators":{"type":"array","items":{"type":"object","properties":{
                    "operator":{"type":"string"},"depth":{"type":"integer"},"filter":{"type":["string","null"]},
                    "selectedBy":{"type":["string","null"]},"outputRows":{"type":["string","null"]},"workerTime":{"type":["string","null"]}
                }}}}}
        });
        let receipt = json!({
            "requestId":{"type":"string"},"originNodeId":{"type":"string"},
            "state":choices(&["APPLIED","PENDING","REJECTED","UNKNOWN","PREVIEW"]),
            "commandTag":{"type":["string","null"]},"commitIndex":{"type":["string","null"]},
            "affectedRows":{"type":["string","null"]},"executionMs":{"type":["number","null"]},
            "delivery":choices(&["NO_CHANGE","UNKNOWN","UNCONFIRMED","REJECTED","LOCAL_COMMIT","MAJORITY_COMMIT","SECOND_COPY_PENDING","TWO_COPIES"]),
            "planningMs":{"type":"number"},"attemptMs":{"type":"number"},"lookupMs":{"type":"number"},
            "timingAvailable":{"type":"boolean"},"replayed":{"type":"boolean"},"issues":{"type":"array"},
            "previewPage":{"type":"integer"},"previewPages":{"type":"integer"},"encoding":{"type":"string"},"data":{"type":"string"}
        });
        vec![
            graph_search(),
            graph_resolve(),
            graph_changes(),
            tool(
                "get_status",
                "Check MonsterDB version, limits, health, write routing and effective permissions.",
                &[],
                json!({}),
                json!({"version":{"type":"string"},"mode":{"type":"string"},"dialect":{"type":"string"},"ready":{"type":"boolean"},
                    "limits":{"type":"object"},"grants":{"type":"object"},"languages":{"type":"array","items":{"type":"string"}},
                    "nodeWritable":{"type":"boolean"},"catalogWritable":{"type":"boolean"},"writerNodeId":{"type":["string","null"]},
                    "databaseTargets":{"type":"array","items":{"type":"object"}}}),
            ),
            tool(
                "get_replication",
                "Check replication freshness, quorum and writer availability. Local observations can be stale.",
                &[],
                json!({}),
                json!({"mode":{"type":"string"},"replication":{"type":"object"}}),
            ),
            tool(
                "list_databases",
                "List granted native databases and their Influx names.",
                &[],
                page(json!({})),
                items.clone(),
            ),
            tool(
                "list_objects",
                "Discover physical tables, SQL views, measurements, property graphs or Influx mappings. Each signature lists [name, dataType, role, nullable]. Follow all pages before composing SQL.",
                &["database"],
                page(
                    json!({"database":db,"kind":kind,"prefix":string("Case-sensitive name prefix")}),
                ),
                items.clone(),
            ),
            tool(
                "describe_object",
                "Describe one object by name and kind, or a batch of stable object IDs. Include kind for ambiguous names.",
                &["database"],
                json!({"database":db,"name":string("Exact name, including any dots"),"kind":kind,"ids":{"type":"array","items":string("Object ID"),"minItems":1,"maxItems":50}}),
                items.clone(),
            ),
            tool(
                "get_sql_help",
                "Discover MonsterDB syntax, options, constraints and examples. Omit topic and search for the index.",
                &[],
                json!({"topic":string("Topic ID such as influx or views"),"search":string("Words or SQL syntax")}),
                json!({"version":{"type":"string"},"index":{"type":"string"},"topics":{"type":"array",
                    "items":{"type":"object","required":["topic","title","uri"],"properties":{
                    "topic":{"type":"string"},"title":{"type":"string"},"uri":{"type":"string"},
                    "syntax":{"type":"string"},"description":{"type":"string"},"permissions":{"type":"string"},
                    "examples":{"type":"array","items":{"type":"string"}},"related":{"type":"array","items":{"type":"string"}}
                }}}}),
            ),
            tool(
                "get_tag_values",
                "Discover tag values for a measurement. Large results use query jobs. Inspect truncated and pageInfo.",
                &["database", "measurement", "tag"],
                json!({"database":db,"influxDatabase":string("Optional Influx name owned by database"),"measurement":string("Exact measurement"),"tag":string("Tag name"),"prefix":string("Literal tag value prefix"),"maxRows":integer(10000),"pageSize":integer(500),"timeoutMs":integer(30000)}),
                query.clone(),
            ),
            tool(
                "get_storage_summary",
                "Inspect storage, logical counts and node-local tagIndex. PENDING or SCAN can make tag discovery slow. A histogram may read file timestamps.",
                &["database", "table"],
                json!({"database":db,"table":string("Physical table name"),"within":string("UTC YYYY, YYYY-MM or YYYY-MM-DD"),"histogram":boolean("Group live time-series rows by UTC period")}),
                json!({"table":{"type":"string"},"tagIndex":choices(&["READY","PENDING","SCAN","NOT_APPLICABLE"]),"physical":{"type":"object"},"logical":{"type":"object"}}),
            ),
            tool(
                "run_query",
                "Run one read-only SQL, InfluxQL or instant PromQL statement. SQL is the default. Use get_query_page for running jobs or more rows.",
                &["database", "statement"],
                json!({"database":db,"statement":string("One read statement"),"language":choices(&["SQL","INFLUXQL","PROMQL"]),
                   "influxDatabase":string("Optional Influx name within database"),"evaluationTime":string("UTC instant for PromQL"),
                   "parameters":params(),"pageSize":integer(500),"maxRows":integer(10000),"timeoutMs":integer(30000)}),
                query.clone(),
            ),
            tool(
                "explain_sql",
                "Show the plan for one SELECT. analyze=true executes it once and returns metrics instead of data. Parallel worker times may exceed wall time.",
                &["database", "statement"],
                json!({"database":db,"statement":string("SQL query without EXPLAIN prefix"),"parameters":params(),"analyze":boolean("Execute the read to obtain actual metrics"),"pageSize":integer(500),"maxRows":integer(10000),"timeoutMs":integer(30000)}),
                query.clone(),
            ),
            tool(
                "get_query_page",
                "Poll a job or page its original snapshot on the same node. Supply the returned cursor to advance.",
                &["database", "handle"],
                page(json!({"database":db,"handle":handle})),
                query.clone(),
            ),
            tool(
                "cancel_query",
                "Stop your own running read job. Cannot stop submitted changes.",
                &["database", "handle"],
                json!({"database":db,"handle":handle}),
                query,
            ),
            tool(
                "prepare_change",
                "Validate one SQL data or schema change without committing. Return a short-lived plan. Use get_sql_help for dialect examples.",
                &["database", "statement", "requestId"],
                json!({"database":db,"statement":string("One autocommit SQL change"),"parameters":params(),"requestId":req,"timeoutMs":integer(50000)}),
                json!({"planId":{"type":"string"},"digest":{"type":"string"},
                    "target":{"type":"string"},"readIndex":{"type":"string"},"plannedRows":{"type":["string","null"]},"requestId":{"type":"string"},"catalogRevision":{"type":"string"},
                    "statement":{"type":["string","null"]},"parameters":{"type":["array","null"]},"effects":{"type":["array","null"]},
                    "requiredScope":{"type":"string"},"requiredScopes":{"type":"array","items":{"type":"string"}},
                    "writerTerm":{"type":"string"},"pairEpoch":{"type":["string","null"]},
                    "expiresAt":{"type":"string"},"planningMs":{"type":"number"},"previewPages":{"type":"integer"}}),
            ),
            tool(
                "execute_change",
                "Apply the exact prepared SQL once on the same writer. Check get_operation after a lost response. Never retry under a new ID.",
                &["database", "planId", "requestId"],
                json!({"database":db,"planId":string("Plan from prepare_change"),"requestId":req}),
                receipt.clone(),
            ),
            tool(
                "get_operation",
                "Check a change on the original writer. UNKNOWN does not mean rolled back. Supply both planId and previewPage only to read a large preview.",
                &["database", "requestId"],
                json!({"database":db,"requestId":req,"planId":string("Large preview handle"),"previewPage":integer(1024)}),
                receipt,
            ),
        ]
    });
    &TOOLS
}

// Validate the small JSON Schema vocabulary emitted above. Reject unknown arguments
// before invoking the typed engine boundary.
pub fn validate(tool: &Tool, args: &J) -> Result<()> {
    fields(&tool.input_schema, args)
}
fn fields(schema: &serde_json::Map<String, J>, args: &J) -> Result<()> {
    let obj = args
        .as_object()
        .ok_or_else(|| Error::invalid("expected argument object"))?;
    for k in schema["required"].as_array().unwrap() {
        let k = k.as_str().unwrap();
        if !obj.contains_key(k) {
            return Err(Error::invalid(format!("missing argument {k}")));
        }
    }
    for (k, v) in obj {
        let s = &schema["properties"][k];
        if s.is_null() {
            return Err(Error::invalid("unknown argument"));
        }
        check_value(k, s, v)?;
    }
    Ok(())
}
fn check_value(k: &str, s: &J, v: &J) -> Result<()> {
    let ok = match s["type"].as_str() {
        Some("object") => return fields(s.as_object().unwrap(), v),
        Some("string") => v
            .as_str()
            .is_some_and(|x| !x.is_empty() && s["enum"].as_array().is_none_or(|a| a.contains(v))),
        Some("boolean") => v.is_boolean(),
        Some("integer") => v
            .as_u64()
            .is_some_and(|x| (1..=s["maximum"].as_u64().unwrap()).contains(&x)),
        Some("array") => {
            if let Some(a) = v.as_array() {
                if a.len() as u64 > s["maxItems"].as_u64().unwrap()
                    || (a.is_empty() && s["minItems"] == 1)
                {
                    false
                } else {
                    for item in a {
                        check_value(k, &s["items"], item)?;
                    }
                    true
                }
            } else {
                false
            }
        }
        _ => !v.is_array() && !v.is_object(),
    };
    if !ok {
        return Err(Error::invalid(format!("invalid value for {k}")));
    }
    Ok(())
}

fn array(item: J, limit: usize) -> J {
    json!({"type":"array","maxItems":limit,"items":item})
}
fn object(required: &[&str], props: J) -> J {
    json!({"type":"object","required":required,"additionalProperties":false,"properties":props})
}
fn graph_result() -> J {
    json!({"items":{"type":"array","items":{"type":"object"}},"revision":{"type":"string"},
    "pageInfo":{"type":"object"},"totalCount":{"type":"integer"},"nextCursor":{"type":["string","null"]},
    "asOf":{"type":["string","null"]},"ambiguous":{"type":"boolean"},"elapsedMs":{"type":"number"},
    "templates":{"type":"array","items":{"type":"object"}},"selectors":{"type":"array"},"deviceCount":{"type":"integer"},
    "signalCount":{"type":"integer"},"unmappedCount":{"type":"integer"}})
}
fn graph_search() -> Tool {
    tool(
        "find_graph_nodes",
        "Find groups and signals by name, alias or ID. Inspect paths, clarify ambiguous matches, then reuse the graphId, nodeId and asOf. No readings scanned.",
        &["database", "search"],
        page(
            json!({"database":string("Native database"),"search":string("Label, ID or alias"),"graphId":string("Exact graph name"),
            "kind":string("Node kind"),"deviceId":string("Exact device ID at asOf"),"asOf":string("UTC timestamp")}),
        ),
        graph_result(),
    )
}
fn graph_resolve() -> Tool {
    let selector = object(
        &["graphId", "nodeId"],
        json!({"graphId":string("Exact graph name"),"nodeId":string("Exact local ID"),
        "edgeKinds":array(string("Allowed relationship kind"),16),"direction":choices(&["OUT","IN","BOTH"]),"maxDepth":integer(32)}),
    );
    tool(
        "resolve_graph_measurements",
        "Inventory SIGNALs or distinct DEVICEs. Omit edgeKinds or pass [] to traverse all relationship kinds. A nonempty list restricts every hop. Combine paths by signal first. Choose asOf or a [start,end) interval. Run or explain the full returned SQL template and parameters to get readings.",
        &["database", "selectors"],
        page(
            json!({"database":string("Native database"),"selectors":array(selector,16),"combine":choices(&["ANY","ALL"]),
        "resultKind":choices(&["SIGNAL","DEVICE"]),"asOf":string("Instant for inventory"),"start":string("UTC inclusive"),"end":string("UTC exclusive"),
        "freezeAt":string("Override sample-time membership only"),"bucket":choices(&["1 second","10 seconds","30 seconds","1 minute","5 minutes","15 minutes","30 minutes","1 hour","1 day"]),
        "aggregate":choices(&["RAW","LATEST","AVG","MIN","MAX","COUNT","SUM"]),"signalIds":array(string("Explicit channel subset for charts"),128),
        "unit":string("Optional unit for chart")}),
        ),
        graph_result(),
    )
}
fn graph_changes() -> Tool {
    let id = string("Exact ID");
    let name = string("Display name");
    let date = string("Effective timestamp UTC");
    let aliases = array(string("Search alias"), 32);
    let tag = object(
        &["name"],
        json!({"name":string("Tag"),"mode":choices(&["ABSENT","EXACT","ANY"]),"value":string("Exact tag value")}),
    );
    let binding = object(
        &["source", "field"],
        json!({"source":string("Published measurement or Influx database"),"sourceId":id,"field":string("Published field"),
        "deviceId":id,"sourceKind":choices(&["MEASUREMENT","TIME_SERIES","INFLUX_DATABASE"]),"measurement":string("Influx measurement"),
        "tags":array(tag,256),"allowFanout":boolean("Explicitly allow ANY"),"validFrom":date,"validTo":date}),
    );
    let signal = object(
        &["id", "name"],
        json!({"id":id,"name":name,"binding":binding,"valueType":string("Scalar type for unbound channel"),
        "unit":string("Physical unit"),"quantity":string("Quantity")}),
    );
    let properties = string("JSON object encoded as text, up to 16 KiB");
    let rename = object(
        &["id", "name"],
        json!({"id":id,"name":name,"aliases":aliases,"properties":properties}),
    );
    let node = object(
        &["id", "name"],
        json!({"id":id,"name":name,"kind":string("Node kind"),"aliases":aliases,"validFrom":date,"validTo":date,"properties":properties}),
    );
    let edge = object(
        &["from", "to"],
        json!({"id":id,"from":id,"to":id,"kind":string("Edge kind"),"validFrom":date,"validTo":date,"properties":properties}),
    );
    let placement = object(
        &["id", "parent"],
        json!({"id":id,"parent":id,"kind":string("Edge kind"),"signalId":id,"newSignal":signal,"validFrom":date,"validTo":date,"properties":properties}),
    );
    let movement = object(
        &["linkId", "newParent"],
        json!({"linkId":id,"newParent":id,"id":id}),
    );
    let rebind = object(
        &["signalId"],
        json!({"signalId":id,"bindingId":id,"binding":binding}),
    );
    tool(
        "apply_graph_changes",
        "One atomic managed graph change. Create with graph, createIfMissing, expectedRevision ABSENT, root and nodes. Patch with graphId and expectedRevision. Each placement needs signalId or newSignal. Optional dryRun previews the whole batch. Reuse requestId for identical retries only. Check get_operation after a lost reply.",
        &["database", "requestId", "expectedRevision"],
        json!({"database":string("Native database"),"requestId":id,"expectedRevision":string("ABSENT or current revision"),"expectedRegistryRevision":string("Shared signal registry revision"),
        "graph":string("Name for new graph"),"createIfMissing":boolean("Require a new graph"),"graphId":id,"definitionId":id,"mode":choices(&["TREE","NETWORK"]),
        "description":string("Description"),"aliases":aliases,"root":id,"edgeKind":string("Default relationship kind"),"edgeLabel":string("Static SQL/PGQ label"),
        "effectiveAt":date,"dryRun":boolean("Validate without committing"),"nodes":array(node,2048),"edges":array(edge,2048),
        "measurements":array(placement,2048),"moves":array(movement,2048),"renames":array(rename.clone(),2048),"signals":array(signal,2048),
        "rebind":array(rebind,2048),"retire":array(id.clone(),2048),"renameSignals":array(rename,2048),"unlinks":array(id,2048)}),
        json!({"state":choices(&["PREVIEW","APPLIED","PENDING","REJECTED"]),"requestId":{"type":"string"},"graphId":{"type":"string"},
         "revision":{"type":"string"},"registryRevision":{"type":"string"},"resolvedIds":{"type":"object"},"counts":{"type":"object"},
         "elapsedMs":{"type":"number"},"issues":{"type":"array"},"commitIndex":{"type":"string"}}),
    )
}
