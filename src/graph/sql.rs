//! Bind the FROM items of a SQL statement to its pinned database. Use a
//! private DataFusion context per query, never a global graph registry.
use super::{edits::Registry, pattern::Pattern, *};
use crate::{
    columnar,
    sql::{query::df_error, syntax},
};
use datafusion::{
    arrow::{datatypes::Schema as ArrowSchema, record_batch::RecordBatch},
    catalog::{MemTable, MemorySchemaProvider, TableProvider},
    common::TableReference,
    prelude::SessionContext,
};
use sqlparser::ast::{self, Statement, TableFactor, VisitMut, VisitorMut};
use std::{ops::ControlFlow, sync::Arc};

pub fn memory(cols: &[Column], rows: &[Row]) -> Result<Arc<dyn TableProvider>> {
    let schema = Arc::new(ArrowSchema::new(
        cols.iter()
            .map(|c| columnar::arrow_field(c, false))
            .collect::<Vec<_>>(),
    ));
    let arrays = cols
        .iter()
        .enumerate()
        .map(|(i, c)| columnar::array(c.kind, rows.iter().map(|r| &r[i])))
        .collect::<Result<Vec<_>>>()?;
    let batch = RecordBatch::try_new(schema.clone(), arrays).map_err(Error::internal)?;
    Ok(Arc::new(
        MemTable::try_new(schema, vec![vec![batch]]).map_err(df_error)?,
    ))
}

pub fn system(name: &str) -> bool {
    matches!(name, "signals" | "signal_bindings" | "property_graphs")
        || samples::table_kind(name).is_some()
}
fn catalog_relation(
    db: &Database,
    registry: &Registry,
    name: &str,
) -> Result<Arc<dyn TableProvider>> {
    use Kind::{Text as T, Time as I};
    let (columns, rows): (Vec<(&str, Kind)>, Vec<Row>) = match name {
        "property_graphs" => (
            vec![("name", T), ("graph_id", T), ("mode", T), ("definition", T)],
            db.graphs
                .values()
                .map(|d| {
                    vec![
                        Value::Text(d.name().to_owned()),
                        Value::Text(d.id.clone()),
                        Value::Text(format!("{:?}", d.mode).to_uppercase()),
                        Value::Text(d.projection.ddl()),
                    ]
                })
                .collect(),
        ),
        "signals" => (
            vec![
                ("signal_id", T),
                ("name", T),
                ("unit", T),
                ("quantity", T),
                ("value_type", T),
            ],
            registry
                .signals
                .values()
                .map(|s| {
                    vec![
                        Value::Text(s.id.clone()),
                        Value::Text(s.name.clone()),
                        Value::Text(s.unit.clone()),
                        Value::Text(s.quantity.clone()),
                        Value::Text(s.kind.api().into()),
                    ]
                })
                .collect(),
        ),
        "signal_bindings" => (
            vec![
                ("binding_id", T),
                ("signal_id", T),
                ("device_id", T),
                ("source_id", T),
                ("source_name", T),
                ("field", T),
                ("tags", T),
                ("status", T),
                ("valid_from", I),
                ("valid_to", I),
            ],
            registry
                .bindings
                .values()
                .map(|b| {
                    vec![
                        Value::Text(b.id.clone()),
                        Value::Text(b.signal_id.clone()),
                        b.device_id.clone().map(Value::Text).unwrap_or_default(),
                        Value::Text(b.source.id.clone()),
                        Value::Text(b.source.name.clone()),
                        Value::Text(b.source.field.clone()),
                        Value::Text(b.source.describe()["tags"].to_string()),
                        Value::Text(
                            if b.source.verify(db).is_ok() {
                                "BOUND"
                            } else {
                                "INVALID"
                            }
                            .into(),
                        ),
                        Value::Time(b.valid.lo),
                        if b.valid.hi == i64::MAX {
                            Value::Null
                        } else {
                            Value::Time(b.valid.hi)
                        },
                    ]
                })
                .collect(),
        ),
        _ => return Err(Error::missing(name)),
    };
    let cols = columns
        .into_iter()
        .map(|(name, k)| Column::new(name, k, Role::Attribute))
        .collect::<Vec<_>>();
    memory(&cols, &rows)
}

#[derive(Default)]
struct Extract {
    patterns: Vec<(String, Pattern, Vec<ast::Expr>)>,
    system: BTreeSet<String>,
}
impl VisitorMut for Extract {
    type Break = Error;
    fn post_visit_table_factor(&mut self, f: &mut TableFactor) -> ControlFlow<Error> {
        let parsed = match Pattern::from_factor(f) {
            Ok(p) => p,
            Err(e) => return ControlFlow::Break(e),
        };
        if let TableFactor::Table { name, args, .. } = f {
            if let Some((p, params)) = parsed {
                let key = format!("__mdb_graph_walk_{}", self.patterns.len());
                *name = ast::ObjectName::from(ast::Ident::new(&key));
                *args = None;
                self.patterns.push((key, p, params));
            } else if name.0.len() == 2
                && name.0[0].as_ident().map(syntax::ident).as_deref() == Some("monsterdb")
                && let Some(n) = name.0[1].as_ident().map(syntax::ident)
                && system(&n)
            {
                self.system.insert(n);
            }
        }
        ControlFlow::Continue(())
    }
}
impl Extract {
    fn take(s: &mut Statement) -> Result<Self> {
        let mut x = Self::default();
        if let ControlFlow::Break(e) = s.visit(&mut x) {
            return Err(e);
        }
        Ok(x)
    }
}
pub fn dependencies(statement: &Statement) -> Result<Vec<String>> {
    let x = Extract::take(&mut statement.clone())?;
    Ok(x.patterns
        .iter()
        .map(|(_, p, _)| format!("__mdb_graph:{}", p.graph))
        .chain(x.system.iter().map(|n| format!("__mdb_relation:{n}")))
        .collect())
}
pub(crate) async fn register(
    ctx: &SessionContext,
    db: &Database,
    stmt: &mut Statement,
    describe: bool,
    selection: Option<optimize::Selection>,
) -> Result<Vec<String>> {
    if selection.is_some() {
        let body = if let Statement::Explain { statement, .. } = stmt {
            statement.as_mut()
        } else {
            &mut *stmt
        };
        let Statement::Query(q) = body else {
            return Err(Error::internal("missing graph SQL"));
        };
        q.with = None;
    }
    let extract = Extract::take(stmt)?;
    if extract.patterns.is_empty() && extract.system.is_empty() {
        return Ok(vec![]);
    }
    protect_correlations(stmt)?;
    if extract.patterns.len() > 32 {
        return Err(Error::limit("at most 32 GRAPH_TABLE patterns"));
    }
    let catalog = db.clone();
    let (registry, plans, selected, mut metrics) = worker::run(30_000, move || -> Result<_> {
        let mut metrics = vec![];
        let mut registry = if describe {
            Registry::default()
        } else {
            Registry::load(&catalog)?
        };
        let mut plans = vec![];
        let selected = if let Some(spec) = selection {
            let (name, selected) = spec.bind(&catalog, &registry, &mut metrics)?;
            let columns = [
                Column::new("sid", Kind::Text, Role::Attribute),
                Column::new("lo", Kind::Time, Role::Attribute),
                Column::new("hi", Kind::Time, Role::Attribute),
            ];
            let rows = selected
                .iter()
                .flat_map(|(id, v)| {
                    v.iter().map(move |w| {
                        vec![
                            Value::Text(id.clone()),
                            Value::Time(w.lo),
                            Value::Time(w.hi),
                        ]
                    })
                })
                .collect::<Vec<_>>();
            plans.push((name, memory(&columns, &rows)?));
            Some(selected)
        } else {
            None
        };
        let mut remaining = MAX_BYTES;
        for (key, pat, params) in extract.patterns {
            let d = pat.definition(&catalog)?;
            let columns = pat.schema(&catalog, d)?;
            let rows = if describe {
                vec![]
            } else {
                let g = registry.topology(&catalog, d)?;
                if let Some(expected) = &pat.snapshot {
                    resolve::check_stamp(&catalog, d, &g, &registry, expected)?;
                }
                g.validate(d)?;
                if let Some(view) =
                    pat.fixed(&g, &params, &columns, &mut remaining, &mut metrics)?
                {
                    plans.push((key, view));
                    continue;
                }
                pat.execute(&g, &params, &mut metrics)?
            };
            remaining = remaining
                .checked_sub(rows.iter().flatten().map(|v| v.bytes() + 32).sum::<usize>())
                .ok_or_else(|| Error::limit("graph result memory budget exceeded"))?;
            let table = memory(&columns, &rows)?;
            plans.push((key, table));
        }
        registry.graphs.clear();
        Ok((registry, plans, selected, metrics))
    })
    .await?;
    for (name, t) in plans {
        if selected.is_some() {
            let _: ControlFlow<()> = ast::visit_relations_mut(stmt, |rel| {
                if rel.to_string() == "members" {
                    *rel = ast::ObjectName::from(ast::Ident::new(&name));
                }
                ControlFlow::Continue(())
            });
        }
        ctx.register_table(TableReference::bare(name), t)
            .map_err(df_error)?;
    }
    if extract.system.is_empty() {
        return Ok(metrics);
    }
    let cat = ctx
        .catalog("monsterdb")
        .ok_or_else(|| Error::internal("missing catalog"))?;
    let schema = if let Some(s) = cat.schema("monsterdb") {
        s
    } else {
        let s = Arc::new(MemorySchemaProvider::new());
        cat.register_schema("monsterdb", s.clone())
            .map_err(df_error)?;
        s
    };
    for name in extract.system {
        let provider = if let Some(k) = samples::table_kind(&name) {
            if describe {
                memory(&samples::columns(k), &[])?
            } else {
                Box::pin(samples::provider(
                    db,
                    &registry,
                    k,
                    selected.as_ref(),
                    &mut metrics,
                ))
                .await?
            }
        } else {
            catalog_relation(db, &registry, &name)?
        };
        schema.register_table(name, provider).map_err(df_error)?;
    }
    Ok(metrics)
}

/// DataFusion 56 removes the qualifiers on the inner side of a correlated
/// semi-join. In an EXISTS over a join this can conflate g.valid_to and
/// b.valid_to, dropping one of the time predicates. Project unique aliases
/// before decorrelation. Keep all original joins and filters in the AST.
fn protect_correlations(stmt: &mut Statement) -> Result<()> {
    use ast::{Expr, Ident, SelectItem, SetExpr, TableAlias};
    let visit = ast::visit_expressions_mut(stmt, |expr| {
        let Expr::Exists { subquery, .. } = expr else {
            return ControlFlow::Continue(());
        };
        let SetExpr::Select(select) = subquery.body.as_ref() else {
            return ControlFlow::Continue(());
        };
        if select.from.len() != 1 || select.from[0].joins.is_empty() {
            return ControlFlow::Continue(());
        }
        let Some(mut filter) = select.selection.clone() else {
            return ControlFlow::Continue(());
        };
        let from = &select.from[0];
        let mut aliases = BTreeSet::new();
        for f in std::iter::once(&from.relation).chain(from.joins.iter().map(|j| &j.relation)) {
            let alias = match f {
                TableFactor::Table { alias: Some(a), .. }
                | TableFactor::Derived { alias: Some(a), .. } => syntax::ident(&a.name),
                TableFactor::Table { name, .. } => name
                    .0
                    .last()
                    .and_then(|n| n.as_ident())
                    .map(syntax::ident)
                    .unwrap_or_default(),
                _ => return ControlFlow::Continue(()),
            };
            aliases.insert(alias);
        }
        let name = Ident::new("__mdb_unique_intervals");
        let mut projection = vec![];
        let mut cols = BTreeMap::new();
        let mut owner = BTreeMap::new();
        let mut duplicate = false;
        let mut simple = true;
        let _: ControlFlow<()> = ast::visit_expressions_mut(&mut filter, |e| {
            match e {
                Expr::Identifier(_) | Expr::Subquery(_) | Expr::Exists { .. } => simple = false,
                Expr::CompoundIdentifier(ids) if ids.len() == 2 => {
                    let (a, b) = (syntax::ident(&ids[0]), syntax::ident(&ids[1]));
                    if aliases.contains(&a) {
                        if owner.insert(b.clone(), a.clone()).is_some_and(|s| s != a) {
                            duplicate = true
                        }
                        let col = cols.entry((a, b)).or_insert_with(|| {
                            let alias = Ident::new(format!("__interval_{}", projection.len()));
                            projection.push(SelectItem::ExprWithAlias {
                                expr: Expr::CompoundIdentifier(ids.clone()),
                                alias: alias.clone(),
                            });
                            alias
                        });
                        *ids = vec![name.clone(), col.clone()];
                    } else if a == name.value {
                        simple = false
                    }
                }
                _ => (),
            }
            ControlFlow::Continue(())
        });
        if !duplicate {
            return ControlFlow::Continue(());
        }
        if !simple
            || !matches!(
                &select.projection[..],
                [SelectItem::UnnamedExpr(Expr::Value(_))]
            )
        {
            return ControlFlow::Break(Error::unsupported(
                "use distinct aliases for correlated graph interval columns",
            ));
        }
        let mut inner = subquery.clone();
        let SetExpr::Select(inner_select) = inner.body.as_mut() else {
            unreachable!()
        };
        inner_select.projection = projection;
        inner_select.selection = None;
        inner.with = None;
        inner.order_by = None;
        inner.limit_clause = None;
        let SetExpr::Select(select) = subquery.body.as_mut() else {
            unreachable!()
        };
        select.selection = Some(filter);
        select.from[0].joins.clear();
        select.from[0].relation = TableFactor::Derived {
            lateral: false,
            subquery: inner,
            alias: Some(TableAlias {
                explicit: true,
                name,
                columns: vec![],
                at: None,
            }),
            sample: None,
        };
        ControlFlow::Continue(())
    });
    if let ControlFlow::Break(e) = visit {
        return Err(e);
    }
    Ok(())
}
