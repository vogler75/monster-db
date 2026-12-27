//! Virtual PostgreSQL catalogs for driver discovery. Build only the requested
//! relations from the pinned user catalog. No client-specific result cache.
use super::{
    json::{call, literal},
    query::df_error,
    syntax,
};
use crate::{
    columnar,
    engine::Database,
    error::{Error, Result},
    postgres::codec::pg_type,
    query_log::Viewer,
    schema::Schema,
    value::{Kind, Row, Value},
};
use datafusion::{
    arrow::{
        datatypes::{Field, Schema as ArrowSchema},
        record_batch::RecordBatch,
    },
    catalog::{MemTable, MemorySchemaProvider, SchemaProvider},
    prelude::SessionContext,
};
use sha2::{Digest, Sha256};
use sqlparser::ast::{
    self, Expr, Ident, ObjectName, Statement, Value as Literal, VisitMut, VisitorMut,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::ControlFlow,
    sync::Arc,
};

const PUBLIC: i32 = 2200;
const CATALOG: i32 = 11;
const INFO: i32 = 13207;
const OWNER: i32 = 10;
const USER_DB: i32 = 16384;
const TYPES: &[(i32, &str, i32, &str)] = &[
    (16, "bool", 1, "B"),
    (17, "bytea", -1, "U"),
    (18, "char", 1, "S"),
    (19, "name", 64, "S"),
    (20, "int8", 8, "N"),
    (21, "int2", 2, "N"),
    (22, "int2vector", -1, "A"),
    (23, "int4", 4, "N"),
    (24, "regproc", 4, "N"),
    (25, "text", -1, "S"),
    (26, "oid", 4, "N"),
    (114, "json", -1, "U"),
    (700, "float4", 4, "N"),
    (701, "float8", 8, "N"),
    (705, "unknown", -2, "X"),
    (1042, "bpchar", -1, "S"),
    (1043, "varchar", -1, "S"),
    (1082, "date", 4, "D"),
    (1083, "time", 8, "D"),
    (1114, "timestamp", 8, "D"),
    (1184, "timestamptz", 8, "D"),
    (1186, "interval", 16, "T"),
    (1700, "numeric", -1, "N"),
    (2249, "record", -1, "P"),
    (2278, "void", 4, "P"),
    (2950, "uuid", 16, "U"),
    (3802, "jsonb", -1, "U"),
];
fn display(oid: i32) -> &'static str {
    match oid {
        16 => "boolean",
        20 => "bigint",
        21 => "smallint",
        23 => "integer",
        700 => "real",
        701 => "double precision",
        1043 => "character varying",
        1114 => "timestamp without time zone",
        1184 => "timestamp with time zone",
        _ => TYPES.iter().find(|t| t.0 == oid).map_or("unknown", |t| t.1),
    }
}
fn oid(ty: Kind) -> i32 {
    pg_type(ty).oid() as i32
}
fn type_name(k: Kind) -> &'static str {
    TYPES.iter().find(|t| t.0 == oid(k)).map_or("text", |t| t.1)
}
fn ids(db: &Database) -> BTreeMap<String, i32> {
    let mut used = BTreeSet::new();
    db.tables
        .values()
        .map(|t| (&t.schema.id, &t.schema.name))
        .chain(db.joined().map(|v| (&v.id, &v.name)))
        .chain(db.sql_views.values().map(|v| (&v.id, &v.name)))
        .map(|(id, name)| {
            let tag = Sha256::digest(id.as_bytes());
            let mut id = (i32::from_be_bytes(tag[..4].try_into().unwrap()) & 0x3fff_fffe) + 65536;
            while !used.insert(id) {
                id += 2;
            }
            (name.clone(), id)
        })
        .collect()
}
trait Cell {
    fn cell(self) -> Value;
}
impl Cell for String {
    fn cell(self) -> Value {
        Value::Text(self)
    }
}
impl Cell for &str {
    fn cell(self) -> Value {
        Value::Text(self.to_owned())
    }
}
impl Cell for i32 {
    fn cell(self) -> Value {
        Value::Int(self.into())
    }
}
impl Cell for i64 {
    fn cell(self) -> Value {
        Value::Int(self)
    }
}
impl Cell for bool {
    fn cell(self) -> Value {
        Value::Bool(self)
    }
}
impl Cell for Value {
    fn cell(self) -> Value {
        self
    }
}
macro_rules! row {($($cell:expr),*$(,)?)=>{vec![$(Cell::cell($cell)),*]};}
fn mem(columns: &str, rows: Vec<Row>, expand_index: bool) -> Result<Arc<MemTable>> {
    let cols = columns
        .split_whitespace()
        .map(|spec| {
            let (name, t) = spec.split_once(':').unwrap_or((spec, "s"));
            let kind = match t {
                "i" => Kind::I32,
                "l" => Kind::I64,
                "t" => Kind::Time,
                "b" => Kind::Bool,
                "f" => Kind::F64,
                _ => Kind::Text,
            };
            (Field::new(name, kind.arrow(), true), kind)
        })
        .collect::<Vec<_>>();
    if rows.iter().any(|r| r.len() != cols.len()) {
        return Err(Error::internal(format!(
            "inconsistent catalog schema: {columns}"
        )));
    }
    let mut fields = cols.iter().map(|c| c.0.clone()).collect::<Vec<_>>();
    let mut data = cols
        .iter()
        .enumerate()
        .map(|(i, (_, k))| columnar::array(*k, rows.iter().map(|r| &r[i])))
        .collect::<Result<Vec<_>>>()?;
    // PostgreSQL expands int2vector into (column number, one-based position)
    // records. Build an Arrow list of those records for SELECT unnest(...).
    if expand_index && let Some(i) = fields.iter().position(|f| f.name() == "indkey") {
        use datafusion::arrow::{
            array::{Array, Int32Builder, ListBuilder, StructBuilder},
            datatypes::DataType,
        };
        let pairs = StructBuilder::from_fields(
            vec![
                Field::new("x", DataType::Int32, false),
                Field::new("n", DataType::Int32, false),
            ],
            rows.len(),
        );
        let mut b = ListBuilder::new(pairs);
        for r in &rows {
            let Value::Text(txt) = &r[i] else {
                return Err(Error::internal("invalid index catalog"));
            };
            for (p, s) in txt.split_whitespace().enumerate() {
                let pair = b.values();
                pair.field_builder::<Int32Builder>(0)
                    .unwrap()
                    .append_value(s.parse::<i32>().map_err(Error::internal)?);
                pair.field_builder::<Int32Builder>(1)
                    .unwrap()
                    .append_value((p + 1) as i32);
                pair.append(true);
            }
            b.append(true);
        }
        let keys = b.finish();
        fields[i] = Field::new("indkey", keys.data_type().clone(), false);
        data[i] = Arc::new(keys);
    }
    let schema = Arc::new(ArrowSchema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), data).map_err(Error::internal)?;
    Ok(Arc::new(
        MemTable::try_new(schema, vec![vec![batch]]).map_err(df_error)?,
    ))
}
struct Catalog<'a> {
    db: &'a Database,
    user: &'a str,
    expand_index: bool,
    ids: BTreeMap<String, i32>,
    /// Views and joined measurements.
    views: Vec<Arc<Schema>>,
}
impl Catalog<'_> {
    /// The query of a view. Joined measurements have none.
    fn definition(&self, view: &str) -> Value {
        self.db
            .sql_views
            .get(view)
            .map_or(Value::Null, |v| Value::Text(v.sql.clone()))
    }
    fn table(&self, name: &str) -> Result<Option<Arc<MemTable>>> {
        use Value::Null;
        let mut rows = vec![];
        let db = self.db;
        let schemas = || {
            db.tables
                .values()
                .map(|t| (&*t.schema, self.ids[&t.schema.name]))
        };
        let views = || self.views.iter().map(|s| (&**s, self.ids[&s.name]));
        let definition = match name {
            "pg_namespace" => {
                rows.push(row![PUBLIC, "public", OWNER, Null]);
                rows.push(row![CATALOG, "pg_catalog", OWNER, Null]);
                rows.push(row![INFO, "information_schema", OWNER, Null]);
                "oid:i nspname nspowner:i nspacl"
            }
            "pg_database" => {
                rows.push(row![
                    USER_DB, &*db.name, OWNER, 6, "C", "C", false, true, -1, 1663, false, Null,
                    "c", Null, Null, Null
                ]);
                "oid:i datname datdba:i encoding:i datcollate datctype datistemplate:b datallowconn:b datconnlimit:i dattablespace:i dathasrdict:b datacl datlocprovider daticulocale datcollversion datlocale"
            }
            "pg_type" => {
                for &(id, name, len, cat) in TYPES {
                    let t = if matches!(id, 705 | 2249 | 2278) {
                        "p"
                    } else {
                        "b"
                    };
                    rows.push(row![
                        id,
                        name,
                        CATALOG,
                        OWNER,
                        len,
                        t,
                        cat,
                        0,
                        0,
                        0,
                        0,
                        0,
                        false,
                        true,
                        "i",
                        "p",
                        0,
                        -1,
                        Null,
                        Null,
                        len > 0,
                        0,
                        0,
                        ",",
                        0,
                        0,
                        0
                    ]);
                }
                "oid:i typname typnamespace:i typowner:i typlen:i typtype typcategory typrelid:i typelem:i typarray:i typbasetype:i typreceive:i typnotnull:b typisdefined:b typalign typstorage typndims:i typtypmod:i typdefault typdefaultbin typbyval:b typinput:i typoutput:i typdelim typcollation:i typmodin:i typmodout:i"
            }
            "pg_class" => {
                let tables = db.tables.values().map(|t| (&t.schema, t.rows as i64, "r"));
                // PostgreSQL reports -1 while the number of rows is unknown.
                let views = self.views.iter().map(|s| (s, -1, "v"));
                for (s, count, kind) in tables.chain(views) {
                    let id = self.ids[&s.name];
                    for index in [false, true] {
                        if index && s.primary.is_empty() {
                            continue;
                        }
                        let name = if index { index_name(s) } else { s.name.clone() };
                        let n = if index {
                            s.primary.len()
                        } else {
                            s.columns.len()
                        };
                        rows.push(row![
                            id + i32::from(index),
                            name,
                            PUBLIC,
                            if index { "i" } else { kind },
                            OWNER,
                            0,
                            0,
                            0,
                            0,
                            count,
                            n as i32,
                            !index && !s.primary.is_empty(),
                            false,
                            false,
                            false,
                            false,
                            false,
                            false,
                            false,
                            false,
                            0,
                            true,
                            "p",
                            "d",
                            Null,
                            Null,
                            "",
                            Null,
                            !index && !s.primary.is_empty(),
                            0,
                            0,
                            0,
                            0
                        ]);
                    }
                }
                "oid:i relname relnamespace:i relkind relowner:i relam:i reltablespace:i reltype:i reltoastrelid:i reltuples:l relnatts:i relhasindex:b relhasrules:b relhastriggers:b relhassubclass:b relrowsecurity:b relforcerowsecurity:b relispartition:b relhasoids:b relisshared:b relchecks:i relispopulated:b relpersistence relreplident reloptions relacl relpartbound relrewrite relhaspkey:b relpages:i relfilenode:i relallvisible:i reloftype:i"
            }
            "pg_attribute" => {
                for (s, id) in schemas().chain(views()) {
                    for (i, c) in s.columns.iter().enumerate() {
                        let ty = oid(c.kind);
                        let len = TYPES.iter().find(|t| t.0 == ty).map_or(-1, |t| t.2);
                        let modifier = if let Kind::Decimal(p, s) = c.kind {
                            (i32::from(p) << 16) + i32::from(s) + 4
                        } else {
                            -1
                        };
                        rows.push(row![
                            id,
                            c.name.clone(),
                            ty,
                            i as i32 + 1,
                            modifier,
                            len,
                            !c.nullable,
                            false,
                            c.generated.is_some(),
                            0,
                            0,
                            "",
                            if c.generated.is_some() { "s" } else { "" },
                            "p",
                            "",
                            true,
                            0,
                            -1,
                            Null,
                            Null,
                            Null,
                            false,
                            "i",
                            false
                        ]);
                    }
                }
                "attrelid:i attname atttypid:i attnum:i atttypmod:i attlen:i attnotnull:b attisdropped:b atthasdef:b attcollation:i attndims:i attidentity attgenerated attstorage attcompression attislocal:b attinhcount:i attstattarget:i attacl attoptions attfdwoptions attbyval:b attalign atthasmissing:b"
            }
            "pg_index" => {
                for (s, id) in schemas().filter(|(s, _)| !s.primary.is_empty()) {
                    let cols = s
                        .primary
                        .iter()
                        .map(|i| (i + 1).to_string())
                        .collect::<Vec<_>>()
                        .join(" ");
                    rows.push(row![
                        id + 1,
                        id,
                        true,
                        true,
                        true,
                        true,
                        true,
                        false,
                        false,
                        false,
                        false,
                        s.primary.len() as i32,
                        s.primary.len() as i32,
                        cols,
                        Null,
                        Null,
                        true,
                        false,
                        Null
                    ]);
                }
                "indexrelid:i indrelid:i indisprimary:b indisunique:b indisvalid:b indisready:b indislive:b indisclustered:b indisreplident:b indnullsnotdistinct:b indisexclusion:b indnatts:i indnkeyatts:i indkey indpred indexprs indimmediate:b indcheckxmin:b indoption"
            }
            "pg_constraint" => {
                for (s, id) in schemas().filter(|(s, _)| !s.primary.is_empty()) {
                    rows.push(row![
                        id + 1,
                        index_name(s),
                        PUBLIC,
                        "p",
                        id,
                        id + 1,
                        true,
                        false,
                        false,
                        0,
                        0,
                        0,
                        true,
                        false,
                        Null
                    ]);
                }
                "oid:i conname connamespace:i contype conrelid:i conindid:i convalidated:b condeferrable:b condeferred:b confrelid:i conparentid:i contypid:i conislocal:b connoinherit:b conkey"
            }
            "pg_roles" | "pg_authid" => {
                rows.push(row![
                    OWNER, self.user, false, false, false, false, true, true, false, true, -1,
                    Null, Null, Null
                ]);
                "oid:i rolname rolsuper:b rolcreaterole:b rolcreatedb:b rolreplication:b rolcanlogin:b rolinherit:b rolbypassrls:b rolcatupdate:b rolconnlimit:i rolpassword rolvaliduntil rolconfig"
            }
            "pg_user" => {
                rows.push(row![OWNER, self.user, false, false]);
                "usesysid:i usename usesuper:b usecreatedb:b"
            }
            "pg_tablespace" => {
                rows.push(row![1663, "pg_default", OWNER, Null, Null]);
                "oid:i spcname spcowner:i spcacl spcoptions"
            }
            "pg_tables" => {
                for (s, _) in schemas() {
                    rows.push(row![
                        "public",
                        s.name.clone(),
                        self.user,
                        Null,
                        !s.primary.is_empty(),
                        false,
                        false,
                        false
                    ]);
                }
                "schemaname tablename tableowner tablespace hasindexes:b hasrules:b hastriggers:b rowsecurity:b"
            }
            "pg_indexes" => {
                for (s, _) in schemas().filter(|(s, _)| !s.primary.is_empty()) {
                    rows.push(row![
                        "public",
                        s.name.clone(),
                        index_name(s),
                        Null,
                        index_definition(s)
                    ]);
                }
                "schemaname tablename indexname tablespace indexdef"
            }
            "pg_am" => "oid:i amname amtype",
            "pg_range" => "rngtypid:i rngsubtype:i rngmultitypid:i",
            "pg_enum" => "enumtypid:i enumlabel enumsortorder:i",
            "pg_statistic_ext" => "oid:i stxrelid:i stxnamespace:i stxname stxkind stxstattarget:i",
            "pg_proc" => {
                "oid:i proname pronamespace:i proowner:i prokind prorettype:i proargtypes proretset:b"
            }
            "pg_depend" => {
                "classid:i objid:i objsubid:i refclassid:i refobjid:i refobjsubid:i deptype"
            }
            "pg_description" | "pg_shdescription" => "objoid:i classoid:i objsubid:i description",
            "pg_inherits" => "inhrelid:i inhparent:i inhseqno:i inhdetachpending:b",
            "pg_trigger" => "oid:i tgrelid:i tgname tgenabled tgisinternal:b tgconstraint:i",
            "pg_attrdef" => "oid:i adrelid:i adnum:i adbin adsrc",
            "pg_policy" => {
                "polrelid:i polname polcmd polroles polqual polwithcheck polpermissive:b"
            }
            "pg_rewrite" => "oid:i ev_class:i rulename ev_enabled",
            "pg_publication" => "oid:i pubname puballtables:b pubviaroot:b",
            "pg_publication_rel" => "oid:i prpubid:i prrelid:i prattrs prqual",
            "pg_publication_namespace" => "oid:i pnpubid:i pnnspid:i",
            "pg_collation" => "oid:i collname collnamespace:i collencoding:i collcollate collctype",
            "pg_extension" => "oid:i extname extowner:i extnamespace:i extversion",
            "pg_views" => {
                for (s, _) in views() {
                    rows.push(row![
                        "public",
                        s.name.clone(),
                        self.user,
                        self.definition(&s.name)
                    ]);
                }
                "schemaname viewname viewowner definition"
            }
            "pg_matviews" => "schemaname matviewname matviewowner definition",
            "pg_foreign_table" => "ftrelid:i ftserver:i ftoptions",
            "pg_partitioned_table" => "partrelid:i partstrat partnatts:i partattrs partdefid:i",
            "pg_stat_user_tables" | "pg_stat_all_tables" => {
                for t in db.tables.values() {
                    let id = self.ids[&t.schema.name];
                    rows.push(row![
                        id,
                        "public",
                        t.schema.name.clone(),
                        t.rows as i64,
                        0,
                        Null,
                        Null,
                        Null,
                        Null
                    ]);
                }
                "relid:i schemaname relname n_live_tup:l n_dead_tup:i last_analyze last_autoanalyze last_vacuum last_autovacuum"
            }
            "pg_settings" => {
                for (k, v) in [
                    ("search_path", "public"),
                    ("server_version", "16.0"),
                    ("client_encoding", "UTF8"),
                    ("TimeZone", "UTC"),
                    ("standard_conforming_strings", "on"),
                ] {
                    rows.push(row![k, v, v, v, Null, "string", "user", "default", false]);
                }
                "name setting boot_val reset_val unit vartype context source pending_restart:b"
            }
            "pg_get_keywords" => {
                for (category, description, words) in [
                    (
                        "R",
                        "reserved",
                        "all and any array as asc between both case cast check column constraint create current_date current_time current_timestamp current_user default desc distinct else end except false for foreign from group having in is join leading limit not null offset on only or order primary references returning select session_user table then to true union unique using when where window with",
                    ),
                    (
                        "U",
                        "unreserved",
                        "alter begin bigint boolean by commit database delete double drop explain fields generated influx insert interval json jsonb json_exists json_query json_value key measurement precision rollback stored tags text time timeseries timestamptz transaction update values view",
                    ),
                ] {
                    for word in words.split_whitespace() {
                        rows.push(row![word, category, true, description, "can be bare label"]);
                    }
                }
                "word catcode barelabel:b catdesc baredesc"
            }
            "tables" => {
                for (s, _) in schemas() {
                    rows.push(row![
                        db.name.clone(),
                        "public",
                        s.name.clone(),
                        "BASE TABLE",
                        if s.primary.is_empty() { "NO" } else { "YES" }
                    ]);
                }
                for (s, _) in views() {
                    rows.push(row![
                        db.name.clone(),
                        "public",
                        s.name.clone(),
                        "VIEW",
                        "NO"
                    ]);
                }
                "table_catalog table_schema table_name table_type is_insertable_into"
            }
            "views" => {
                for (s, _) in views() {
                    rows.push(row![
                        db.name.clone(),
                        "public",
                        s.name.clone(),
                        self.definition(&s.name),
                        "NONE",
                        "NO",
                        "NO",
                        "NO",
                        "NO",
                        "NO"
                    ]);
                }
                "table_catalog table_schema table_name view_definition check_option is_updatable is_insertable_into is_trigger_updatable is_trigger_deletable is_trigger_insertable_into"
            }
            "columns" => {
                for (s, _) in schemas().chain(views()) {
                    for (i, c) in s.columns.iter().enumerate() {
                        let (p, r) = match c.kind {
                            Kind::Decimal(p, s) => {
                                (Value::Int(i64::from(p)), Value::Int(i64::from(s)))
                            }
                            _ => (Null, Null),
                        };
                        rows.push(row![
                            db.name.clone(),
                            "public",
                            s.name.clone(),
                            c.name.clone(),
                            i as i32 + 1,
                            Null,
                            if c.nullable { "YES" } else { "NO" },
                            display(oid(c.kind)),
                            Null,
                            p,
                            r,
                            if c.kind == Kind::Time {
                                Value::Int(9)
                            } else {
                                Null
                            },
                            db.name.clone(),
                            "pg_catalog",
                            type_name(c.kind),
                            if c.generated.is_some() {
                                "ALWAYS"
                            } else {
                                "NEVER"
                            },
                            "NO",
                            Null
                        ]);
                    }
                }
                "table_catalog table_schema table_name column_name ordinal_position:i column_default is_nullable data_type character_maximum_length:i numeric_precision:i numeric_scale:i datetime_precision:i udt_catalog udt_schema udt_name is_generated is_identity generation_expression"
            }
            "schemata" => {
                for schema in ["public", "pg_catalog", "information_schema"] {
                    rows.push(row![db.name.clone(), schema, self.user]);
                }
                "catalog_name schema_name schema_owner"
            }
            "key_column_usage" => {
                for (s, _) in schemas() {
                    for (i, k) in s.primary.iter().enumerate() {
                        rows.push(row![
                            db.name.clone(),
                            "public",
                            index_name(s),
                            db.name.clone(),
                            "public",
                            s.name.clone(),
                            s.columns[*k].name.clone(),
                            i as i32 + 1
                        ]);
                    }
                }
                "constraint_catalog constraint_schema constraint_name table_catalog table_schema table_name column_name ordinal_position:i"
            }
            "table_constraints" => {
                for (s, _) in schemas().filter(|(s, _)| !s.primary.is_empty()) {
                    rows.push(row![
                        db.name.clone(),
                        "public",
                        index_name(s),
                        db.name.clone(),
                        "public",
                        s.name.clone(),
                        "PRIMARY KEY",
                        "NO",
                        "NO"
                    ]);
                }
                "constraint_catalog constraint_schema constraint_name table_catalog table_schema table_name constraint_type is_deferrable initially_deferred"
            }
            _ => return Ok(None),
        };
        Ok(Some(mem(definition, rows, self.expand_index)?))
    }
}
fn index_name(s: &Schema) -> String {
    format!(
        "{}_{}",
        s.name,
        if s.series { "series_time" } else { "pkey" }
    )
}
fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}
fn index_definition(s: &Schema) -> String {
    let keys = s
        .primary
        .iter()
        .map(|&i| quote(&s.columns[i].name))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "CREATE UNIQUE INDEX {} ON public.{} ({keys})",
        quote(&index_name(s)),
        quote(&s.name)
    )
}
fn num(n: impl ToString) -> Expr {
    Expr::Value(Literal::Number(n.to_string(), false).into())
}
fn yes() -> Expr {
    Expr::Value(Literal::Boolean(true).into())
}
fn null() -> Expr {
    Expr::Value(Literal::Null.into())
}
fn as_text(expr: Expr) -> Expr {
    Expr::Cast {
        kind: ast::CastKind::Cast,
        expr: Box::new(expr),
        data_type: ast::DataType::Text,
        format: None,
    }
}
fn as_bigint(expr: Expr) -> Expr {
    Expr::Cast {
        kind: ast::CastKind::Cast,
        expr: Box::new(expr),
        data_type: ast::DataType::BigInt(None),
        format: None,
    }
}
fn cases(expr: Expr, values: impl Iterator<Item = (i32, String)>) -> Expr {
    lookup(expr, values.map(|(i, s)| (i, literal(s))))
}
/// The value of the object ID `expr`, or NULL for an unknown one.
fn lookup(expr: Expr, values: impl Iterator<Item = (i32, Expr)>) -> Expr {
    let conditions = values
        .map(|(i, result)| ast::CaseWhen {
            condition: num(i),
            result,
        })
        .collect::<Vec<_>>();
    if conditions.is_empty() {
        return null();
    }
    Expr::Case {
        case_token: ast::helpers::attached_token::AttachedToken::empty(),
        end_token: ast::helpers::attached_token::AttachedToken::empty(),
        operand: Some(Box::new(expr)),
        conditions,
        else_result: Some(Box::new(null())),
    }
}

struct Rewrite<'a> {
    expand_index: bool,
    db: &'a Database,
    user: &'a str,
    relations: BTreeSet<(String, String)>,
}
impl Rewrite<'_> {
    /// Published Parquet bytes of each table.
    fn table_sizes(&self) -> impl Iterator<Item = (&str, u64)> {
        let archive = crate::archive::mounted(self.db);
        self.db.tables.values().map(move |t| {
            let name = t.schema.name.as_str();
            let bytes = match archive {
                Some(a) if a.catalog.schema.name == name => a.bytes,
                _ => t.bytes(),
            };
            (name, bytes)
        })
    }
    /// Sizes by object ID. Indexes are part of the table files and views store
    /// nothing, so both have no size of their own.
    fn relation_size(&self, relation: Expr, tables: bool) -> Expr {
        let map = ids(self.db);
        let relation = match &relation {
            Expr::Value(v) => match &v.value {
                Literal::SingleQuotedString(s) => {
                    let name = s.trim_start_matches("public.").trim_matches('"');
                    map.get(name).map_or_else(null, num)
                }
                _ => relation,
            },
            _ => relation,
        };
        let sizes = self.table_sizes().collect::<BTreeMap<_, _>>();
        let values = map.iter().flat_map(|(name, &id)| {
            let size = sizes.get(name.as_str());
            let own = size.copied().filter(|_| tables).unwrap_or(0);
            [Some((id, num(own))), size.map(|_| (id + 1, num(0)))]
        });
        as_bigint(lookup(relation, values.flatten()))
    }
    fn expr(&mut self, e: &Expr) -> Option<Expr> {
        use ast::BinaryOperator as Op;
        // Clients filter their built-in keyword list using a text[] literal.
        // Lower simple array elements to SQL literals, never to SQL text.
        if let Expr::AllOp {
            left,
            compare_op: Op::NotEq,
            right,
        } = e
            && let Expr::Cast {
                expr, data_type, ..
            } = right.as_ref()
            && data_type.to_string().eq_ignore_ascii_case("text[]")
            && let Expr::Value(v) = expr.as_ref()
            && let Literal::SingleQuotedString(s) = &v.value
            && let Some(s) = s.strip_prefix('{').and_then(|s| s.strip_suffix('}'))
            && s.len() <= 65536
            && s.split(',').all(|w| {
                !w.is_empty()
                    && !w.eq_ignore_ascii_case("null")
                    && w.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
            })
        {
            return Some(Expr::InList {
                expr: left.clone(),
                negated: true,
                list: s.split(',').map(literal).collect(),
            });
        }
        // MonsterDB has no user collations or SQL column defaults. A scalar
        // lookup into those empty catalogs has a typed NULL result.
        if let Expr::Subquery(q) = e
            && let ast::SetExpr::Select(s) = q.body.as_ref()
            && let Some(src) = s.from.first()
            && let ast::TableFactor::Table { name, .. } = &src.relation
            && matches!(
                name.to_string().to_lowercase().as_str(),
                "pg_catalog.pg_attrdef" | "pg_catalog.pg_collation"
            )
            && let [
                ast::SelectItem::UnnamedExpr(Expr::CompoundIdentifier(_) | Expr::Value(_))
                | ast::SelectItem::ExprWithAlias {
                    expr: Expr::Value(_),
                    ..
                },
            ] = s.projection.as_slice()
        {
            return Some(as_text(null()));
        }
        if let Expr::BinaryOp {
            op: Op::PGCustomBinaryOperator(parts),
            left,
            right,
        } = e
            && let [ns, symbol] = parts.as_slice()
            && ns.eq_ignore_ascii_case("pg_catalog")
        {
            let op = match symbol.as_str() {
                "~" => Op::PGRegexMatch,
                "~*" => Op::PGRegexIMatch,
                "!~" => Op::PGRegexNotMatch,
                "!~*" => Op::PGRegexNotIMatch,
                "=" => Op::Eq,
                "<>" => Op::NotEq,
                _ => return None,
            };
            return Some(Expr::BinaryOp {
                op,
                left: left.clone(),
                right: right.clone(),
            });
        }
        if let Expr::CompoundFieldAccess { root, access_chain } = e
            && let [ast::AccessExpr::Dot(Expr::Identifier(col))] = access_chain.as_slice()
        {
            return Some(call(
                "get_field",
                vec![*root.clone(), literal(syntax::ident(col))],
            ));
        }
        if let Expr::Collate { expr, collation } = e
            && matches!(
                collation
                    .to_string()
                    .to_lowercase()
                    .replace('"', "")
                    .as_str(),
                "pg_catalog.default" | "default" | "c" | "posix"
            )
        {
            return Some(*expr.clone());
        }
        // pg_range is empty in this dialect. Give the analyzer an explicit
        // cardinality bound for correlated multirange type lookup.
        if let Expr::Subquery(q) = e
            && let ast::SetExpr::Select(sel) = q.body.as_ref()
            && let [src] = sel.from.as_slice()
            && let ast::TableFactor::Table { name, .. } = &src.relation
            && name.to_string().eq_ignore_ascii_case("pg_catalog.pg_range")
            && src.joins.is_empty()
            && let [ast::SelectItem::UnnamedExpr(Expr::Identifier(col))] = sel.projection.as_slice()
            && syntax::ident(col) == "rngtypid"
        {
            let mut query = q.clone();
            if let ast::SetExpr::Select(s) = query.body.as_mut() {
                s.projection[0] =
                    ast::SelectItem::UnnamedExpr(call("max", vec![Expr::Identifier(col.clone())]));
            }
            return Some(Expr::Subquery(query));
        }
        if let Expr::Identifier(i) = e
            && i.quote_style.is_none()
        {
            return match i.value.to_lowercase().as_str() {
                "current_user" | "session_user" | "current_role" => Some(literal(self.user)),
                "current_catalog" => Some(literal(&self.db.name)),
                "current_schema" => Some(literal("public")),
                _ => None,
            };
        }
        if let Expr::Cast {
            data_type, expr, ..
        } = e
        {
            match data_type
                .to_string()
                .to_lowercase()
                .trim_start_matches("pg_catalog.")
            {
                "text" if data_type.to_string().contains('.') => {
                    return Some(as_text(*expr.clone()));
                }
                "oid" | "regclass" | "regtype" | "regproc" | "regnamespace" => {
                    if let Expr::Value(v) = expr.as_ref()
                        && let Literal::SingleQuotedString(s) = &v.value
                    {
                        let n = s
                            .trim_start_matches("pg_catalog.")
                            .trim_start_matches("public.");
                        if let Some(i) = ids(self.db).get(n) {
                            return Some(num(i));
                        }
                        if let Some(t) = TYPES.iter().find(|t| t.1 == n) {
                            return Some(num(t.0));
                        }
                        if n.starts_with("pg_") {
                            return Some(num(0));
                        }
                        if let Ok(i) = n.parse::<i32>() {
                            return Some(num(i));
                        }
                    }
                    return Some(*expr.clone());
                }
                "name" | "char" | "\"char\"" => return Some(*expr.clone()),
                _ => (),
            }
        }
        // There are no partitioned tables. DBeaver sums their partitions with a
        // correlated recursive query, which the planner does not support.
        if let Expr::Case {
            operand: None,
            conditions,
            else_result: Some(other),
            ..
        } = e
            && let [when] = conditions.as_slice()
            && let Expr::BinaryOp {
                left,
                op: Op::Eq,
                right,
            } = &when.condition
            && matches!(left.as_ref(), Expr::CompoundIdentifier(ids) if ids.last().is_some_and(|i| syntax::ident(i) == "relkind"))
            && right.to_string() == "'p'"
            && when.result.to_string().contains("pg_catalog.pg_inherits")
        {
            return Some(*other.clone());
        }
        let Expr::Function(f) = e else { return None };
        let full = f.name.to_string().to_lowercase();
        let name = full.strip_prefix("pg_catalog.").unwrap_or(&full);
        let args = || syntax::function(e).map(|p| p.1);
        let first = || args()?.first().map(|v| (*v).clone());
        Some(match name {
            "information_schema._pg_expandarray" => {
                let key = first()?;
                if !key.to_string().to_lowercase().ends_with("indkey") {
                    return None;
                }
                self.expand_index = true;
                call("unnest", vec![key])
            }
            "version" => literal(format!(
                "PostgreSQL 16.0 (MonsterDB {})",
                env!("CARGO_PKG_VERSION")
            )),
            "current_database" | "current_catalog" => literal(&self.db.name),
            "current_schema" => literal("public"),
            "current_schemas" => Expr::Array(ast::Array {
                elem: vec![literal("public")],
                named: true,
            }),
            "pg_catalog_version" => num(160000),
            "current_user" | "session_user" | "current_role" | "pg_get_userbyid" => {
                literal(self.user)
            }
            "pg_backend_pid" => num(std::process::id()),
            "pg_is_in_recovery" | "pg_is_other_temp_schema" | "pg_relation_is_publishable" => {
                Expr::Value(Literal::Boolean(false).into())
            }
            "pg_table_is_visible"
            | "pg_type_is_visible"
            | "pg_function_is_visible"
            | "has_schema_privilege"
            | "has_database_privilege"
            | "has_table_privilege"
            | "has_column_privilege" => yes(),
            "pg_encoding_to_char" => literal("UTF8"),
            "pg_get_statisticsobjdef_columns" => as_text(null()),
            "obj_description"
            | "col_description"
            | "shobj_description"
            | "pg_get_expr"
            | "pg_get_partkeydef"
            | "pg_get_ruledef"
            | "pg_get_triggerdef"
            | "pg_get_serial_sequence"
            | "pg_get_functiondef" => null(),
            "pg_get_viewdef" => {
                let map = ids(self.db);
                let views = self.db.sql_views.values();
                match cases(first()?, views.map(|v| (map[&v.name], v.sql.clone()))) {
                    e @ Expr::Case { .. } => e,
                    _ => as_text(null()),
                }
            }
            "format_type" => cases(first()?, TYPES.iter().map(|t| (t.0, display(t.0).into()))),
            "pg_get_indexdef" | "pg_get_constraintdef" => {
                let map = ids(self.db);
                cases(
                    first()?,
                    self.db.tables.values().map(|t| {
                        let s = &t.schema;
                        let txt = if name == "pg_get_indexdef" {
                            index_definition(s)
                        } else {
                            format!(
                                "PRIMARY KEY ({})",
                                s.primary
                                    .iter()
                                    .map(|&i| quote(&s.columns[i].name))
                                    .collect::<Vec<_>>()
                                    .join(", ")
                            )
                        };
                        (map[&s.name] + 1, txt)
                    }),
                )
            }
            "pg_relation_size" | "pg_table_size" | "pg_total_relation_size" => {
                // Other forks, such as the free space map, do not exist here.
                let main = args()?
                    .get(1)
                    .is_none_or(|fork| fork.to_string() == "'main'");
                self.relation_size(first()?, main)
            }
            "pg_indexes_size" => self.relation_size(first()?, false),
            "pg_database_size" => match first()? {
                Expr::Value(v) if matches!(&v.value, Literal::SingleQuotedString(s) if *s != self.db.name) => {
                    as_bigint(null())
                }
                _ => as_bigint(num(self.table_sizes().map(|t| t.1).sum::<u64>())),
            },
            // Index scans are not counted.
            "pg_stat_get_numscans" => as_bigint(null()),
            "current_setting" => {
                let Expr::Value(v) = first()? else {
                    return None;
                };
                let Literal::SingleQuotedString(key) = v.value else {
                    return None;
                };
                match key.to_lowercase().as_str() {
                    "server_version_num" => literal("160000"),
                    "server_version" => literal("16.0"),
                    "client_encoding" | "server_encoding" => literal("UTF8"),
                    "timezone" => literal("UTC"),
                    "search_path" => literal("public"),
                    "transaction_isolation" => literal("repeatable read"),
                    "standard_conforming_strings" | "integer_datetimes" => literal("on"),
                    _ => return None,
                }
            }
            _ => return None,
        })
    }
}
fn rewrite_catalog_projection(set: &mut ast::SetExpr) {
    if let ast::SetExpr::SetOperation { left, right, .. } = set {
        rewrite_catalog_projection(left);
        rewrite_catalog_projection(right);
    }
    if let ast::SetExpr::Select(select) = set {
        // These virtual catalogs are empty. Their array/composite
        // expressions have no underlying policy or publication values.
        if let Some(src) = select.from.first()
            && let ast::TableFactor::Table { name, .. } = &src.relation
            && name.to_string().starts_with("pg_catalog.")
        {
            let source = name.to_string();
            for (i, p) in select.projection.iter_mut().enumerate() {
                let e = match p {
                    ast::SelectItem::UnnamedExpr(e)
                    | ast::SelectItem::ExprWithAlias { expr: e, .. } => e,
                    _ => continue,
                };
                let mut inner = &*e;
                while let Expr::Nested(node) = inner {
                    inner = node;
                }
                match (&source[..],inner){
                        ("pg_catalog.pg_statistic_ext",Expr::AnyOp{right,..}) if right.to_string()=="stxkind"=>{
                            *e=Expr::Value(Literal::Boolean(false).into());
                        }
                        ("pg_catalog.pg_publication"|"pg_catalog.pg_policy",Expr::Case{operand:None,..})=>{
                            *e=as_text(null());
                        }
                        ("pg_catalog.pg_class",Expr::Function(f)) if f.name.to_string()=="pg_catalog.array_to_string"
                            && syntax::function(e).and_then(|(_,args)|args.first().copied()).is_some_and(|x|matches!(x,Expr::BinaryOp{left,..} if left.to_string().ends_with(".reloptions"))) => {
                            *e=as_text(null())
                        }
                        _=>()
                    }
                // Repeated unnamed NULLs or expression definitions need
                // unique Arrow field names.
                if let ast::SelectItem::UnnamedExpr(e) = p
                    && (matches!(e,Expr::Value(v) if matches!(v.value,Literal::Null))
                        || matches!(e,Expr::Function(f) if f.name.to_string().ends_with("pg_get_expr") || f.name.to_string().ends_with("col_description")))
                {
                    *p = ast::SelectItem::ExprWithAlias {
                        expr: e.clone(),
                        alias: Ident::new(format!("__catalog_{i}")),
                    };
                }
            }
        }
        for p in &mut select.projection {
            if let ast::SelectItem::UnnamedExpr(e) = p {
                let name = match &*e {
                    Expr::Function(f) => f
                        .name
                        .0
                        .last()
                        .and_then(|p| p.as_ident())
                        .map(syntax::ident),
                    Expr::Identifier(i) => Some(syntax::ident(i)),
                    _ => None,
                };
                if let Some(name) = name
                    && matches!(
                        name.as_str(),
                        "current_user"
                            | "current_schema"
                            | "current_database"
                            | "current_catalog"
                            | "current_role"
                            | "version"
                            | "session_user"
                            | "pg_backend_pid"
                            | "current_setting"
                            | "format_type"
                            | "pg_get_userbyid"
                            | "pg_relation_size"
                            | "pg_table_size"
                            | "pg_total_relation_size"
                            | "pg_indexes_size"
                            | "pg_database_size"
                    )
                {
                    *p = ast::SelectItem::ExprWithAlias {
                        expr: e.clone(),
                        alias: Ident::new(name),
                    };
                }
            }
        }
    }
}
impl VisitorMut for Rewrite<'_> {
    type Break = Error;
    fn pre_visit_table_factor(&mut self, relation: &mut ast::TableFactor) -> ControlFlow<Error> {
        if let ast::TableFactor::Table { name, args, .. } = relation
            && matches!(
                name.to_string().to_ascii_lowercase().as_str(),
                "pg_catalog.pg_get_keywords" | "pg_get_keywords"
            )
            && args
                .as_ref()
                .is_some_and(|a| a.args.is_empty() && a.settings.is_none())
        {
            *args = None;
        }
        ControlFlow::Continue(())
    }
    fn pre_visit_query(&mut self, query: &mut ast::Query) -> ControlFlow<Error> {
        rewrite_catalog_projection(&mut query.body);
        ControlFlow::Continue(())
    }
    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<Error> {
        if let Some(x) = self.expr(e) {
            *e = x
        } else if let Expr::Function(f) = e
            && f.name.0.len() == 2
            && f.name.0[0]
                .as_ident()
                .is_some_and(|id| syntax::ident(id) == "pg_catalog")
        {
            f.name.0.remove(0);
        }
        ControlFlow::Continue(())
    }
    fn post_visit_relation(&mut self, n: &mut ObjectName) -> ControlFlow<Error> {
        let Some(name) = n.0.last().and_then(|p| p.as_ident()).map(syntax::ident) else {
            return ControlFlow::Continue(());
        };
        if n.0.len() == 1 && name.starts_with("pg_") && !self.db.tables.contains_key(&name) {
            n.0.insert(0, ast::ObjectNamePart::Identifier(Ident::new("pg_catalog")));
        }
        if n.0.len() == 2
            && let Some(s) = n.0[0].as_ident().map(syntax::ident)
            && (matches!(s.as_str(), "pg_catalog" | "information_schema")
                || (s == "monsterdb"
                    && matches!(
                        name.as_str(),
                        "segments" | "measurement_conflicts" | "query_log"
                    )))
        {
            self.relations.insert((s, name));
        }
        ControlFlow::Continue(())
    }
}
/// PG allows repeated output labels (including oid, t.*). Arrow requires
/// unique projection expressions. Only rename the outermost SELECT, then
/// restore its original display names on the wire.
fn projection_names(stmt: &mut Statement) -> BTreeMap<String, String> {
    use ast::SelectItem::{ExprWithAlias, QualifiedWildcard, UnnamedExpr, Wildcard};
    use ast::SelectItemQualifiedWildcardKind::ObjectName;
    let mut names = BTreeMap::new();
    let Statement::Query(q) = stmt else {
        return names;
    };
    let ast::SetExpr::Select(select) = q.body.as_mut() else {
        return names;
    };
    let all = select.projection.iter().any(|p| matches!(p, Wildcard(_)));
    let wildcards = select
        .projection
        .iter()
        .filter_map(|p| match p {
            QualifiedWildcard(ObjectName(n), _) => n.0.last()?.as_ident().map(syntax::ident),
            _ => None,
        })
        .collect::<BTreeSet<_>>();
    let mut seen = BTreeSet::new();
    for (i, p) in select.projection.iter_mut().enumerate() {
        let (expr, name, covered) = match p {
            UnnamedExpr(e @ Expr::CompoundIdentifier(_)) => {
                let Expr::CompoundIdentifier(ids) = &*e else {
                    unreachable!()
                };
                let Some(last) = ids.last() else { continue };
                let covered = all
                    || ids
                        .iter()
                        .rev()
                        .nth(1)
                        .is_some_and(|n| wildcards.contains(&syntax::ident(n)));
                (&*e, syntax::ident(last), covered)
            }
            UnnamedExpr(e @ Expr::Identifier(_)) => {
                let Expr::Identifier(id) = &*e else {
                    unreachable!()
                };
                (&*e, syntax::ident(id), all)
            }
            ExprWithAlias { expr, alias } => (&*expr, syntax::ident(alias), false),
            _ => continue,
        };
        if !seen.insert(name.clone()) || covered {
            let alias = format!("__mdb_result_{i}");
            names.insert(alias.clone(), name);
            *p = ExprWithAlias {
                expr: expr.clone(),
                alias: Ident::new(alias),
            };
        }
    }
    names
}

fn conflicts(db: &Database) -> Result<Arc<MemTable>> {
    let mut rows = Vec::new();
    for (cell, field) in &db.observation_fields {
        if cell.database != db.name || !field.disputed() {
            continue;
        }
        let t = db.table(&cell.table)?;
        let col = &t.schema.columns[cell.column];
        let time = crate::schema::unsigned_time(&cell.key.bytes)
            .ok_or_else(|| Error::internal("invalid conflict key"))?;
        let candidates = field
            .candidates
            .iter()
            .map(|v| v.cell(col.kind))
            .collect::<Vec<_>>();
        let tags = cell.tags(t)?;
        rows.push(vec![
            Value::Text(field.fingerprint(cell)?),
            Value::Text(cell.table.clone()),
            Value::Time(time),
            Value::Text(serde_json::to_string(&tags).map_err(Error::internal)?),
            Value::Text(col.name.clone()),
            Value::Int(field.revision as i64),
            Value::Text(serde_json::to_string(&candidates).map_err(Error::internal)?),
        ]);
    }
    mem(
        "conflict_id table_name time:t tags field_name revision:l candidates",
        rows,
        false,
    )
}

fn query_log(log: Option<&Viewer<'_>>) -> Result<Arc<MemTable>> {
    let text = |s: &str| Value::Text(s.to_owned());
    let filled = |s: &str| if s.is_empty() { Value::Null } else { text(s) };
    let rows = log
        .map(Viewer::entries)
        .unwrap_or_default()
        .iter()
        .map(|e| {
            let end = e.end();
            let error = end.and_then(|e| e.error.as_ref());
            let o = &e.origin;
            vec![
                Value::Int(e.id),
                Value::Time(e.started),
                Value::Float(e.milliseconds()),
                text(e.state()),
                end.and_then(|e| e.rows).map_or(Value::Null, Value::Int),
                text(&e.sql),
                text(&o.language.to_lowercase()),
                Value::Int(e.parameters as i64),
                text(&o.user),
                text(&o.database),
                filled(&o.application),
                o.client.as_deref().map_or(Value::Null, text),
                text(o.source),
                Value::Bool(o.in_transaction),
                error.map_or(Value::Null, |e| text(&e.0)),
                error.map_or(Value::Null, |e| text(&e.1)),
            ]
        })
        .collect();
    mem(
        "id:l started_at:t duration_ms:f state row_count:l sql language parameter_count:l user_name database_name application_name client_address source in_transaction:b error_code error_message",
        rows,
        false,
    )
}

fn segments(db: &Database) -> Result<Arc<MemTable>> {
    let mut rows = Vec::new();
    for table in db
        .tables
        .values()
        .chain(crate::archive::mounted(db).map(|a| &a.catalog))
    {
        for file in db.segments(table) {
            rows.push(row![
                db.name.as_str(),
                table.schema.name.as_str(),
                file.file_name,
                file.source,
                file.rows as i64,
                file.bytes as i64,
                file.bounds
                    .map_or(Value::Null, |(start, _)| Value::Time(start)),
                file.bounds.map_or(Value::Null, |(_, end)| Value::Time(end)),
            ]);
        }
    }
    mem(
        "database_name table_name file_name source row_count:l size_bytes:l min_time:t max_time:t",
        rows,
        false,
    )
}

pub fn register(
    ctx: &SessionContext,
    db: &Database,
    user: &str,
    log: Option<&Viewer<'_>>,
    stmt: &mut Statement,
) -> Result<BTreeMap<String, String>> {
    let original = db;
    let mut extended;
    let db = if let Some(a) = crate::archive::mounted(db) {
        extended = db.clone();
        extended
            .tables
            .insert(a.catalog.schema.name.clone(), a.catalog.clone());
        &extended
    } else {
        db
    };
    let mut rewrite = Rewrite {
        db,
        user,
        expand_index: false,
        relations: BTreeSet::new(),
    };
    if let ControlFlow::Break(e) = stmt.visit(&mut rewrite) {
        return Err(e);
    }
    let names = projection_names(stmt);
    if rewrite.relations.is_empty() {
        return Ok(names);
    }
    let catalog = Catalog {
        db,
        user,
        expand_index: rewrite.expand_index,
        ids: ids(db),
        views: db
            .joined()
            .map(|v| Ok(db.measurement(v)?.schema))
            .chain(db.sql_views.values().map(|v| Ok(Arc::new(v.schema()))))
            .collect::<Result<_>>()?,
    };
    let dc = ctx
        .catalog("monsterdb")
        .ok_or_else(|| Error::internal("missing default catalog"))?;
    let mut schemas = BTreeMap::new();
    for (schema, name) in rewrite.relations {
        let system = schema == "monsterdb";
        let schema = schemas
            .entry(schema)
            .or_insert_with(|| Arc::new(MemorySchemaProvider::new()));
        if system {
            let table = match name.as_str() {
                "measurement_conflicts" => conflicts(original)?,
                "query_log" => query_log(log)?,
                _ => segments(original)?,
            };
            schema.register_table(name, table).map_err(df_error)?;
        } else if let Some(table) = catalog.table(&name)? {
            schema.register_table(name, table).map_err(df_error)?;
        }
    }
    for (name, s) in schemas {
        dc.register_schema(&name, s).map_err(df_error)?;
    }
    Ok(names)
}
