//! Single source for both MCP resources and the searchable SQL help tool.
use super::{J, VERSION, json};
use crate::error::{Error, Result};
use rmcp::model::Resource;

pub const INDEX: &str = "monsterdb://sql/index";
pub fn hint(statement: &str) -> &'static str {
    let head = statement
        .trim_start()
        .chars()
        .take(80)
        .collect::<String>()
        .to_ascii_uppercase();
    if head.contains("GRAPH_TABLE") || head.contains("PROPERTY GRAPH") {
        "monsterdb://sql/graphs"
    } else if head.contains("INFLUX") || head.starts_with("SHOW ") {
        "monsterdb://sql/influx"
    } else if head.contains("MEASUREMENT") || head.contains("VIEW ") {
        "monsterdb://sql/views"
    } else if head.contains("TIMESERIES")
        || head.contains("TIME_BUCKET")
        || head.contains("TAG COLUMN")
    {
        "monsterdb://sql/time"
    } else if head.starts_with("EXPLAIN") {
        "monsterdb://sql/explain"
    } else if head.starts_with("SELECT") || head.starts_with("WITH ") {
        "monsterdb://sql/query"
    } else if head.is_empty() {
        INDEX
    } else {
        "monsterdb://sql/changes"
    }
}
struct Topic {
    id: &'static str,
    title: &'static str,
    syntax: &'static str,
    result: &'static str,
    permissions: &'static str,
    related: &'static [&'static str],
    description: &'static str,
    examples: &'static [&'static str],
}

const TOPICS: &[Topic] = &[
    Topic {
        id: "graphs",
        title: "Property graphs and signal membership",
        syntax: "CREATE PROPERTY GRAPH name VERTEX TABLES (...) EDGE TABLES (...), DROP PROPERTY GRAPH name, GRAPH_TABLE (name MATCH (a IS label)-[e IS link WHERE e.kind = 'SUPPLIES']->{1,8}(b) WHERE a.id = $1 COLUMNS (b.id AS dst, count(e.id) AS hops)) AS p",
        permissions: "catalog.read + data.read to discover nodes and resolve. Managed edits require data.write and auto_approve. Creating a graph also needs catalog.write. Use catalog.drop to remove a definition.",
        related: &["time", "changes", "views"],
        description: "SQL/PGQ subset. Discover GRAPH objects, then find_graph_nodes by label or alias. Clarify ambiguity. Use exact graphId/nodeId with resolve_graph_measurements. ANY unions, ALL intersects intervals per signal, then DEVICE counts distinct owners. No implicit channels. Raw bounded walks (1..32 hops, OUT, IN or BOTH, 100000 matches, 1000000 steps, 32 MiB) retain duplicates. Filter paths at UTC instants using max(start) <= t and (min(end) IS NULL OR t < min(end)). Use EXISTS for samples. MonsterDB extensions monsterdb.signals, signal_bindings and typed signal_samples_f64 etc. use native sources. Run or explain a complete SQL template and its parameters. Never assemble a selection from one page. For managed trees use apply_graph_changes with expectedRevision ABSENT, createIfMissing, graph and root. Use describe_object(kind=GRAPH) with data.read for a current id, revision and registryRevision. Patch with graphId, definitionId and expectedRevision. A dry run is optional. Reuse an identical requestId to retry and check get_operation if disconnected. Resolve again on STALE_SELECTION. Shared edits need expectedRegistryRevision. DDL over existing tables uses prepare_change and execute_change.",
        result: "Flat SQL rows or paged authorized inventory. SIGNAL counts channels. DEVICE counts mapped owners.",
        examples: &[
            "CREATE PROPERTY GRAPH plant VERTEX TABLES (assets KEY (id) LABEL asset PROPERTIES (id,kind,name)) EDGE TABLES (links KEY (id) SOURCE KEY (src) REFERENCES assets (id) DESTINATION KEY (dst) REFERENCES assets (id) LABEL plant_link PROPERTIES (id,kind,valid_from,valid_to))",
            include_str!("../../tests/graph/fixtures/depth.sql"),
            include_str!("../../tests/graph/fixtures/power.sql"),
            include_str!("../../tests/graph/fixtures/inventory.sql"),
            include_str!("../../tests/graph/fixtures/devices.sql"),
            include_str!("../../tests/graph/fixtures/minute.sql"),
            "DROP PROPERTY GRAPH plant",
        ],
    },
    Topic {
        id: "query",
        syntax: "[WITH name AS (query)] SELECT projection FROM source [JOIN source ON condition] [WHERE condition] [GROUP BY keys] [UNION ALL query] [ORDER BY keys] [LIMIT n]",
        result: "Typed columns and positional cells on a pinned snapshot. Use -> for a JSON value, ->> for text, JSON_VALUE for a typed projection. JSON preserves source text. JSONB normalizes objects and keeps the last duplicate key.",
        permissions: "catalog.read and data.read on the selected database. No cross-database queries, administrative commands or external file or network functions.",
        related: &["time", "explain", "views"],
        title: "SELECT, quotes, bindings and JSON",
        description: r#"Use run_query with SQL (default), INFLUXQL or instant PROMQL. Resolve the exact database and object first. SQL SELECT supports projections, joins, WITH, aggregates, filters, ORDER BY and LIMIT. Bare names fold to lower case. Double-quote a whole dotted table name and double embedded double quotes. Single-quote string literals and double embedded apostrophes. Prefer numbered $1, $2 value parameters with name, dataType and value. No identifier parameters. Use text for INT64, UINT64, DECIMAL, TIMESTAMP_NS and JSON/JSONB. SQL null is a null cell. JSON null is the text null in a JSON column. Read with catalog.read + data.read. Page by cursor, check truncated. See also time, views and explain."#,
        examples: &[
            r#"SELECT "time", "value" FROM "Meter_Input.Watt" ORDER BY "time" DESC LIMIT 10"#,
            "SELECT id, properties->>'model' AS model FROM machines WHERE id=$1",
            "WITH ids AS (SELECT id FROM machines) SELECT m.id, count(*) AS n FROM machines m JOIN ids ON ids.id=m.id GROUP BY m.id ORDER BY m.id",
            r#"SELECT ('{"model":"A1"}'::jsonb)->>'model' AS model"#,
        ],
    },
    Topic {
        id: "time",
        syntax: "CREATE TIMESERIES TABLE name (time TIMESTAMPTZ NOT NULL, tag TEXT, field double precision, ...) TIME time [TAGS (tag, ...)] [WITH (merge_period = 'month', merge_after = '7 days')] | ALTER TABLE name ADD TAG COLUMN key | ALTER TABLE name SET (merge_period = 'day' | 'month', merge_after = '0 days')",
        result: "Nanosecond UTC timestamps. Optional TEXT tags can be absent, required tags use NOT NULL. Numeric, boolean and text fields remain distinct. A time_bucket or date_bin group produces one row per nonempty bucket and tag combination. Explicit bounds determine the actual interval.",
        permissions: "Read with data.read. Write points with data.write. Schema changes require catalog.write. In active-active, add columns only through a supported schema migration.",
        related: &["query", "changes", "influx"],
        title: "Time series, averages and time_bucket",
        description: r#"CREATE TIMESERIES TABLE name (columns) TIME timestamp_column [TAGS (columns)]. A timestamp plus the complete tag set identifies a point. INSERT updates supplied fields, omitted fields survive, explicit SQL NULL clears nullable fields. Use explicit timestamps. Omit absent optional tags. Empty or explicitly NULL tags are invalid. ALTER TABLE ... ADD TAG COLUMN adds an optional tag. For one minute averages use time_bucket('1 minute', time), avg and GROUP BY. The optional third argument sets the UTC origin. Weeks start Monday, date_bin defaults to Thursday. Use [start,end), bind timestamps for repeatability. A rolling 24h can touch 1,441 buckets per group. Yesterday is a calendar day. Return the actual window, keep gaps distinct from zero and never silently switch to older data. Resolve dotted names, actual numeric field and tag groups via describe_object. See influx for shared tables. Creates require catalog.write, inserts data.write."#,
        examples: &[
            "CREATE TIMESERIES TABLE telemetry (time TIMESTAMPTZ NOT NULL, machine TEXT, watts DOUBLE PRECISION) TIME time TAGS (machine)",
            "ALTER TABLE telemetry ADD TAG COLUMN site",
            "SELECT date_bin(INTERVAL '1 minute',time) AS bucket, machine, avg(watts) FROM telemetry GROUP BY 1,2",
            r#"SELECT time_bucket('1 minute', "time") AS minute_utc, "Type", avg("value") AS mean_watts, count("value") AS samples FROM "Meter_Input.Watt" WHERE "time" >= CURRENT_TIMESTAMP - INTERVAL '1 day' AND "time" < CURRENT_TIMESTAMP GROUP BY 1,2 ORDER BY 1,2"#,
        ],
    },
    Topic {
        id: "changes",
        syntax: "CREATE TABLE t (..., PRIMARY KEY (...)) | CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION 'file.parquet' | ALTER TABLE t ADD COLUMN name type | INSERT INTO t (columns) VALUES (...) | INSERT INTO t SELECT ... | UPDATE t SET col=value [WHERE ...] | DELETE FROM t [WHERE ...] | CREATE DATABASE name | DROP DATABASE name",
        result: "Preview, then APPLIED, REJECTED or PENDING with a request ID. A pending attempt may already be committed. Check get_operation on the original writer. New nullable columns start as SQL NULL. No foreign keys or arbitrary secondary indexes.",
        permissions: "catalog.read and data.read plus the operation grant. Relational rows use the primary key. Use PostgreSQL for explicit transaction boundaries. Active-active uses row clocks for eligible data and restricts schema changes.",
        related: &["time", "influx", "views"],
        title: "Relational DML, tables and databases",
        description: r#"Use prepare_change then execute_change on the same writer. Check get_operation after a lost reply. One SQL change per call, autocommit. No RETURNING, transaction or session commands via MCP. Ordinary tables need an explicit PRIMARY KEY (possibly composite). INSERT ... VALUES or INSERT ... SELECT. Existing keys give 23505. UPDATE and DELETE target one ordinary table. Bind values and include a predicate. Use data.write for DML, catalog.write to create or alter, catalog.drop to remove. Native CREATE DATABASE and DROP DATABASE require separate database.create or database.drop grants for that exact target. DROP DATABASE removes the data. Connect to another database. See influx for virtual names and views for dependencies."#,
        examples: &[
            "CREATE DATABASE plant",
            "CREATE TABLE machines (id TEXT PRIMARY KEY, properties JSONB)",
            "CREATE EXTERNAL TABLE weather STORED AS PARQUET LOCATION 'weather.parquet'",
            "INSERT INTO machines (id, properties) VALUES ($1, $2)",
            "UPDATE machines SET properties=$1 WHERE id=$2",
            "ALTER TABLE machines ADD COLUMN region TEXT",
            "DELETE FROM machines WHERE id=$1",
        ],
    },
    Topic {
        id: "views",
        syntax: "CREATE [OR REPLACE] VIEW v [(columns)] AS query | DROP VIEW [IF EXISTS] v | CREATE MEASUREMENT name ON source [LEFT JOIN lookup ON ...] [TIME time_col] TAGS (...) FIELDS (...) | DROP MEASUREMENT name",
        result: "A named SQL view fixes its output columns and tracks dependencies. Replacement may append columns. It must preserve existing names, order and types. Each relational measurement needs a non-null timestamp and TEXT NOT NULL tags that together cover its primary key. A time-series table has a native measurement. To add a joined measurement select at least one TEXT lookup tag and equate every lookup primary-key column with a same-type source column.",
        permissions: "data.read and catalog.write to publish. catalog.drop to remove.",
        related: &["query", "time", "influx"],
        title: "CREATE VIEW, UNION ALL and measurement mappings",
        description: r#"CREATE [OR REPLACE] VIEW name AS SELECT ... stores a read-only query over objects of the current database. Use list_objects with TIME_SERIES, follow every cursor and compare column signatures before generating a UNION ALL. Use source labels, explicit projections and typed NULL placeholders for mixed values. Preserve all tags and fields. More than 64 set operations require pure UNION ALL. Columns are fixed even with *. Newly created tables require explicit regeneration. Replacement can only append columns. No parameters, system catalogs, cycles, materialization or CASCADE. Time filters on direct source columns can reach storage. The view reflects live rows. CREATE MEASUREMENT maps time, tags and fields onto an existing table, optionally with a lookup join. Dropping a mapping preserves its source. Use catalog.write, catalog.drop and the connected active-active catalog owner where applicable. See influx."#,
        examples: &[
            r#"CREATE VIEW events AS SELECT "time", 'Meter_Input.Watt' AS measurement, "Type", "value", CAST(NULL AS TEXT) AS value_text FROM "Meter_Input.Watt" UNION ALL SELECT "time", 'Example.State' AS measurement, "Type", CAST(NULL AS DOUBLE PRECISION) AS "value", "value" AS value_text FROM "Example.State""#,
            "CREATE MEASUREMENT sensors ON sensor_log TIME recorded_at TAGS (sensor AS device) FIELDS (reading AS watts)",
            "DROP VIEW IF EXISTS events",
            "DROP MEASUREMENT sensors",
        ],
    },
    Topic {
        id: "influx",
        syntax: "CREATE INFLUX DATABASE name ON DATABASE owner | CREATE INFLUX DATABASE name ON TABLE t [TAGS (...)] | CREATE INFLUX DATABASE name AS SELECT ... | DROP INFLUX DATABASE name",
        result: "Run each mapping in its owning database. Names must be unique across databases. A mapping matching its own database name can redirect existing clients. A shared table can be created as a side effect. Removing the name preserves the table and removes the redirect.",
        permissions: "data.read and catalog.write to publish. catalog.drop to remove. Native database creation requires a separate database.create grant with an explicit target.",
        related: &["views", "time", "changes"],
        title: "CREATE INFLUX DATABASE, shared tables and aliases",
        description: r#"An Influx database name is a mapping within the owning native database. A native database already has a default Influx name. Names are cluster-wide. Mapping the owner's own name redirects its Influx clients. ON DATABASE adds a read/write alias to that database. ON TABLE creates or uses a shared time-series table with measurement TEXT NOT NULL as first tag. Optional TAGS add tags on creation. A new table includes time, measurement, value DOUBLE PRECISION and value_text TEXT. Writes may add value_bool, tags and fields. In SQL filter by measurement. In InfluxQL one logical value can use ::float, ::string or ::boolean. AS SELECT is read-only and requires explicit time TIMESTAMPTZ, measurement TEXT and fields. Numeric columns are fields, *_text and *_bool supply typed fields, other text is tags. No * or parameters in this mapping. Missing time or measurement skips the row. DROP INFLUX DATABASE removes the mapping only. DDL needs catalog.write or catalog.drop. For InfluxQL specify database plus optional influxDatabase. Discover with SHOW MEASUREMENTS, SHOW FIELD KEYS, SHOW TAG KEYS or get_tag_values."#,
        examples: &[
            "CREATE INFLUX DATABASE plant_alias ON DATABASE plant",
            "CREATE INFLUX DATABASE plant_events ON TABLE events TAGS (site)",
            "CREATE INFLUX DATABASE plant_ro AS SELECT time, measurement, site, value FROM events",
            "DROP INFLUX DATABASE plant_alias",
        ],
    },
    Topic {
        id: "explain",
        syntax: "EXPLAIN [ANALYZE] SELECT ... | explain_sql(statement, parameters, analyze=false)",
        result: "Plan type and raw text plus per-page operators, selectedBy, filter, outputRows and workerTime. Missing metrics are unknown. EXPLAIN ANALYZE executes one read and returns no query data.",
        permissions: "catalog.read and data.read on the selected database. Plans are unavailable for changes.",
        related: &["query", "time"],
        title: "EXPLAIN and query performance",
        description: r#"Use explain_sql with the SELECT alone. Default EXPLAIN plans without running that SELECT. analyze=true runs the read once with limits and returns EXPLAIN ANALYZE metrics, not data. Inspect selected_by for storage filters, estimates versus actual rows, sorts, joins and elapsed_compute. Operator time can exceed wall time due to parallelism. executionMs measures server duration and is unchanged across pages. Diagnose using the same parameters, time bounds and maxRows. Requires data.read. See query and time."#,
        examples: &[
            "EXPLAIN SELECT count(*) FROM telemetry",
            "EXPLAIN ANALYZE SELECT time FROM telemetry ORDER BY time DESC LIMIT 10",
        ],
    },
];
fn uri(t: &Topic) -> String {
    format!("monsterdb://sql/{}", t.id)
}
fn entry(t: &Topic) -> J {
    json!({"topic":t.id,"title":t.title,"uri":uri(t)})
}
pub fn lookup(a: &J) -> Result<J> {
    let id = a["topic"].as_str().unwrap_or("index");
    let search = a["search"].as_str().unwrap_or("").to_lowercase();
    let mut topics = Vec::new();
    if id != "index" && !TOPICS.iter().any(|t| t.id == id) {
        return Err(Error::invalid("unknown SQL topic, omit topic for index"));
    }
    for t in TOPICS {
        if id != "index" && id != t.id {
            continue;
        }
        let mut item = entry(t);
        if id != "index" || !search.is_empty() {
            item["description"] = json!(t.description);
            item["examples"] = json!(t.examples);
            item["syntax"] = json!(t.syntax);
            item["result"] = json!(t.result);
            item["permissions"] = json!(t.permissions);
            item["related"] = json!(t.related);
            let text = item.to_string().to_lowercase();
            if !search.split_whitespace().all(|term| text.contains(term)) {
                continue;
            }
        }
        topics.push(item);
    }
    Ok(json!({"version":VERSION,"topics":topics,"index":INDEX}))
}
pub fn resources() -> Vec<Resource> {
    std::iter::once(Resource::new(INDEX, "MonsterDB SQL reference"))
        .chain(TOPICS.iter().map(|t| Resource::new(uri(t), t.title)))
        .map(|r| r.with_mime_type("text/markdown"))
        .collect()
}
pub fn resource(name: &str) -> Option<String> {
    if name == INDEX {
        return Some(format!(
            "# MonsterDB {VERSION} SQL\n\n{}",
            TOPICS
                .iter()
                .map(|t| format!("- [{}]({})", t.title, uri(t)))
                .collect::<Vec<_>>()
                .join("\n")
        ));
    }
    TOPICS.iter().find(|t| uri(t) == name).map(|t| {
        format!(
            "# {} · MonsterDB {VERSION} SQL\n\n```text\n{}\n```\n\n{}\n\n{}\n\n{}\n\n```sql\n{}\n```\n\n[Index]({INDEX}) · {}",
            t.title,
            t.syntax,
            t.description,
            t.result,
            t.permissions,
            t.examples.join(";\n\n"),
            t.related.iter().map(|id|format!("[{id}](monsterdb://sql/{id})")).collect::<Vec<_>>().join(" · ")
        )
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn examples_parse_as_single_monsterdb_statements() {
        for t in super::TOPICS {
            for sql in t.examples {
                crate::sql::syntax::one(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            }
        }
    }
}
