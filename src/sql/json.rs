//! SQL/JSON expressions, implemented as local, deterministic Arrow functions.
//! Inputs are never interpolated into SQL source.
use super::{syntax, types};
use crate::{
    columnar::array,
    document::{Doc, json_path, pg_path, select},
    error::{Error, Result},
    schema::Projection,
    value::{Kind, Value},
};
use datafusion::{
    arrow::{
        array::{
            Array, ArrayRef, BooleanArray, Int64Array, ListBuilder, StringArray, StringBuilder,
        },
        datatypes::{DataType as D, Field, FieldRef},
    },
    common::{DataFusionError, ScalarValue},
    logical_expr::{
        ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
        TypeSignature, Volatility,
    },
    prelude::SessionContext,
};
use sqlparser::ast::{
    self, BinaryOperator as Op, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
    FunctionArguments, Ident, ObjectName, Statement, TableFactor, VisitMut, VisitorMut,
};
use std::{collections::BTreeMap, ops::ControlFlow, sync::Arc};

pub fn call(name: &str, args: Vec<Expr>) -> Expr {
    Expr::Function(Function {
        name: ObjectName::from(Ident::new(name)),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            clauses: vec![],
            args: args
                .into_iter()
                .map(|e| FunctionArg::Unnamed(FunctionArgExpr::Expr(e)))
                .collect(),
        }),
        within_group: vec![],
        filter: None,
        null_treatment: None,
        over: None,
    })
}
pub fn literal(s: impl Into<String>) -> Expr {
    Expr::Value(ast::Value::SingleQuotedString(s.into()).into())
}

pub struct Rewriter {
    pub extra: BTreeMap<String, Kind>,
}
impl Rewriter {
    pub fn run(stmt: &mut Statement) -> Result<Self> {
        let mut v = Self {
            extra: BTreeMap::new(),
        };
        match stmt.visit(&mut v) {
            ControlFlow::Break(e) => Err(e),
            ControlFlow::Continue(()) => Ok(v),
        }
    }
    fn rewrite(&mut self, expr: &mut Expr) -> Result<()> {
        match expr {
            Expr::BinaryOp { left, op, right }
                if let Some(e) = types::arithmetic(left, op, right) =>
            {
                *expr = e
            }
            Expr::BinaryOp { left, op, right } => {
                let name = match *op {
                    Op::Arrow => "mdb_get",
                    Op::LongArrow => "mdb_get_text",
                    Op::HashArrow => "mdb_path",
                    Op::HashLongArrow => "mdb_path_text",
                    Op::AtArrow | Op::ArrowAt => "mdb_contains",
                    Op::Question => "mdb_has",
                    _ => return Ok(()),
                };
                let mut args = vec![(**left).clone(), (**right).clone()];
                if *op == Op::ArrowAt {
                    args.reverse()
                }
                *expr = call(name, args)
            }
            Expr::Cast {
                expr: inner,
                data_type,
                ..
            } => {
                let func = match data_type.to_string().to_uppercase().as_str() {
                    // A plain Utf8 -> Utf8 cast can retain the JSON field
                    // metadata. Explicit TEXT always has wire type 25.
                    "TEXT" => {
                        **inner = call("mdb_plain", vec![(**inner).clone()]);
                        *expr = call("mdb_as_text", vec![expr.clone()]);
                        return Ok(());
                    }
                    "JSON" => "mdb_json",
                    "JSONB" => "mdb_jsonb",
                    name => match Kind::from_name(name).ok().and_then(types::cast) {
                        Some(func) => func,
                        None => return Ok(()),
                    },
                };
                *expr = call(func, vec![(**inner).clone()]);
            }
            Expr::TypedString(t)
                if matches!(t.data_type, ast::DataType::JSON | ast::DataType::JSONB) =>
            {
                *expr = call(
                    if t.data_type == ast::DataType::JSON {
                        "mdb_json"
                    } else {
                        "mdb_jsonb"
                    },
                    vec![Expr::Value(t.value.clone())],
                );
            }
            // A string is a pattern, a number a position.
            Expr::Substring {
                expr: inner,
                substring_from: Some(from),
                substring_for: None,
                shorthand: false,
                ..
            } if matches!(&**from, Expr::Value(v) if v.value.clone().into_string().is_some()) => {
                *expr = call(
                    super::text::SUBSTRING,
                    vec![(**inner).clone(), (**from).clone()],
                );
            }
            Expr::Function(f) => {
                if let Some(e) = types::rewrite(f)? {
                    *expr = e;
                    return Ok(());
                }
                let name = f.name.to_string().to_lowercase();
                if name.starts_with("mdb_value_") {
                    self.extra.insert(name.clone(), syntax::value_kind(&name)?);
                }
                if let FunctionArguments::List(args) = &f.args {
                    let rename = match name.as_str() {
                        "jsonb_set" if args.args.len() == 4 => Some("mdb_set_create"),
                        "jsonb_set" => Some("mdb_set"),
                        "jsonb_typeof" | "json_typeof" => Some("mdb_typeof"),
                        "json_query" => Some("mdb_query"),
                        "json_exists" => Some("mdb_exists"),
                        "jsonb_array_length" | "json_array_length" => Some("mdb_length"),
                        _ => None,
                    };
                    if let Some(n) = rename {
                        f.name = ObjectName::from(Ident::new(n))
                    }
                }
            }
            _ => (),
        }
        Ok(())
    }
}
impl VisitorMut for Rewriter {
    type Break = Error;
    fn post_visit_query(&mut self, query: &mut ast::Query) -> ControlFlow<Error> {
        // A lock is only a conflict at commit, which needs no plan of its own.
        query.locks.clear();
        // A correlated table-function plan otherwise leaves an outer reference
        // in DataFusion's physical plan. Expand within the source projection so
        // grouping, ordering and windowing operate on the expanded rows.
        use ast::{JoinOperator, SelectItem, SetExpr, TableAlias, TableWithJoins};
        let SetExpr::Select(select) = query.body.as_mut() else {
            return ControlFlow::Continue(());
        };
        let [source] = select.from.as_mut_slice() else {
            return ControlFlow::Continue(());
        };
        let [join] = source.joins.as_slice() else {
            return ControlFlow::Continue(());
        };
        if !matches!(join.join_operator, JoinOperator::CrossJoin(_)) {
            return ControlFlow::Continue(());
        }
        let TableFactor::UNNEST {
            array_exprs,
            alias: Some(alias),
            ..
        } = &join.relation
        else {
            return ControlFlow::Continue(());
        };
        let [array] = array_exprs.as_slice() else {
            return ControlFlow::Continue(());
        };
        if !matches!(array,Expr::Function(f) if f.name.to_string()=="mdb_elements") {
            return ControlFlow::Continue(());
        }
        let TableFactor::Table {
            name, alias: base, ..
        } = &source.relation
        else {
            return ControlFlow::Continue(());
        };
        let name = base
            .as_ref()
            .map(|a| a.name.clone())
            .or_else(|| name.0.last()?.as_ident().cloned())
            .unwrap_or_else(|| Ident::new("source"));
        let expanded = alias.name.clone();
        let column = alias
            .columns
            .first()
            .map(|c| c.name.clone())
            .unwrap_or_else(|| Ident::new("value"));
        let Ok(syntax::Sql::Standard(stmt)) = syntax::one("SELECT * FROM placeholder") else {
            unreachable!()
        };
        let Statement::Query(mut inner) = *stmt else {
            unreachable!()
        };
        let SetExpr::Select(projection) = inner.body.as_mut() else {
            unreachable!()
        };
        projection.from = vec![TableWithJoins {
            relation: source.relation.clone(),
            joins: vec![],
        }];
        projection.projection.push(SelectItem::ExprWithAlias {
            expr: call("unnest", vec![array.clone()]),
            alias: column,
        });
        source.joins.clear();
        ast::visit_expressions_mut(query, |expr| {
            if let Expr::CompoundIdentifier(ids) = expr
                && ids.len() == 2
                && syntax::ident(&ids[0]) == syntax::ident(&expanded)
            {
                ids[0] = name.clone()
            }
            ControlFlow::<Error>::Continue(())
        })?;
        let SetExpr::Select(select) = query.body.as_mut() else {
            unreachable!()
        };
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
    }
    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<Self::Break> {
        if let Err(e) = self.rewrite(e) {
            return ControlFlow::Break(e);
        }
        ControlFlow::Continue(())
    }
    fn post_visit_table_factor(&mut self, t: &mut TableFactor) -> ControlFlow<Self::Break> {
        if let TableFactor::Function {
            name,
            args,
            alias,
            with_ordinality: false,
            ..
        } = t
            && matches!(
                name.to_string().to_lowercase().as_str(),
                "jsonb_array_elements_text" | "json_array_elements_text"
            )
            && let [FunctionArg::Unnamed(FunctionArgExpr::Expr(source))] = args.as_slice()
        {
            *t = TableFactor::UNNEST {
                alias: alias.clone(),
                array_exprs: vec![call("mdb_elements", vec![source.clone()])],
                with_offset: false,
                with_offset_alias: None,
                with_ordinality: false,
            };
        }
        ControlFlow::Continue(())
    }
}

fn evaluate(
    name: &str,
    kind: Kind,
    input_is_jsonb: bool,
    args: &[ArrayRef],
    i: usize,
) -> Result<Value> {
    if args.iter().any(|a| a.is_null(i)) {
        return Ok(Value::Null);
    }
    let str_at = |j: usize| -> Result<&str> {
        args[j]
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|a| a.value(i))
            .ok_or_else(|| Error::internal("expected UTF-8 argument"))
    };
    let flag = |j: usize| -> Result<bool> {
        args[j]
            .as_any()
            .downcast_ref::<BooleanArray>()
            .map(|a| a.value(i))
            .ok_or_else(|| Error::internal("expected boolean policy"))
    };
    let s = str_at(0)?;
    let wrap = |d: Option<&Doc>, text: bool| -> Result<Value> {
        Ok(match d {
            None => Value::Null,
            Some(d) if text => d.text()?.map_or(Value::Null, Value::Text),
            Some(d) => Value::Text(d.encode()?),
        })
    };
    if name == "mdb_jsonb" || name == "mdb_json" {
        return Doc::validate(s, name == "mdb_jsonb").map(Value::Text);
    }
    let doc = Doc::parse(
        s,
        matches!(name, "mdb_contains" | "mdb_set" | "mdb_set_create"),
    )?;
    match name {
        "mdb_get" | "mdb_get_text" if args[1].data_type() == &D::Utf8 => {
            let value = if let Doc::Object(m) = &doc {
                m.get(str_at(1)?)
            } else {
                None
            };
            wrap(value, name.ends_with("_text"))
        }
        "mdb_get" | "mdb_get_text" => {
            let n = args[1]
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| Error::invalid("invalid index"))?
                .value(i);
            // PostgreSQL array access sees a JSONB scalar as a one-element
            // array. This does not apply to JSON, object keys or #> paths.
            let d = match &doc {
                Doc::Array(_) => doc.element(&n.to_string()),
                Doc::Object(_) => None,
                _ if input_is_jsonb && matches!(n, -1 | 0) => Some(&doc),
                _ => None,
            };
            wrap(d, name.ends_with("_text"))
        }
        "mdb_path" | "mdb_path_text" => {
            wrap(doc.path(&pg_path(str_at(1)?)?), name.ends_with("_text"))
        }
        "mdb_contains" => Ok(Value::Bool(doc.contains(&Doc::parse(str_at(1)?, true)?)?)),
        "mdb_has" => Ok(Value::Bool(doc.exists(str_at(1)?))),
        "mdb_typeof" => Ok(Value::Text(doc.kind().into())),
        "mdb_exists" | "mdb_query" => {
            let value = select(&doc, &json_path(str_at(1)?)?);
            if name == "mdb_exists" {
                Ok(Value::Bool(value.is_some()))
            } else {
                wrap(value, false)
            }
        }
        "mdb_length" => match doc {
            Doc::Array(a) => Ok(Value::Int(a.len() as i64)),
            _ => Err(Error::invalid("expected JSON array")),
        },
        "mdb_set" | "mdb_set_create" => {
            let mut d = doc;
            d.set(
                &pg_path(str_at(1)?)?,
                Doc::parse(str_at(2)?, true)?,
                args.len() == 3 || flag(3)?,
            )?;
            let result = d.encode()?;
            Doc::parse(&result, true)?;
            Ok(Value::Text(result))
        }
        f if f.starts_with("mdb_value_") => Projection {
            source: 0,
            path: str_at(1)?.into(),
            error_on_empty: flag(2)?,
            error_on_error: flag(3)?,
        }
        .eval(&doc, kind),
        _ => Err(Error::internal("unrecognized JSON operator")),
    }
}

fn elements(values: &ArrayRef) -> Result<ArrayRef> {
    let mut list = ListBuilder::new(StringBuilder::new());
    let a = values
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| Error::invalid("expected JSON array"))?;
    for s in a {
        if let Some(s) = s {
            let Doc::Array(items) = Doc::parse(s, false)? else {
                return Err(Error::invalid("expected JSON array"));
            };
            for d in items {
                list.values().append_option(d.text()?);
            }
        }
        list.append(true);
    }
    Ok(Arc::new(list.finish()))
}

/// Keep logical JSON types with the expression, including in wildcard
/// projections, nested queries and joins between tables with the same names
/// for columns of different document types.
#[derive(Debug, PartialEq, Eq, Hash)]
struct DocumentFunction {
    name: String,
    signature: Signature,
    kind: Kind,
}
impl ScalarUDFImpl for DocumentFunction {
    fn name(&self) -> &str {
        &self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[D]) -> datafusion::common::Result<D> {
        Ok(if self.name == "mdb_elements" {
            D::new_list(D::Utf8, true)
        } else {
            self.kind.arrow()
        })
    }
    fn return_field_from_args(
        &self,
        args: ReturnFieldArgs,
    ) -> datafusion::common::Result<FieldRef> {
        let kind = match self.name.as_str() {
            "mdb_get" | "mdb_path" => args
                .arg_fields
                .first()
                .map(|field| Kind::from_field(field))
                .filter(|kind| kind.document())
                .unwrap_or(Kind::Jsonb),
            _ => self.kind,
        };
        let mut field = Field::new(&self.name, self.return_type(&[])?, true);
        if kind.document() {
            field = field.with_extension_type(arrow_schema::extension::Json::default());
            field.metadata_mut().insert("monsterdb.type", kind.api());
        }
        Ok(Arc::new(field))
    }
    fn invoke_with_args(
        &self,
        values: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        if self.name == "mdb_as_text" {
            return values
                .args
                .into_iter()
                .next()
                .ok_or_else(|| DataFusionError::Execution("missing text argument".into()));
        }
        let scalar = values
            .args
            .iter()
            .all(|v| matches!(v, ColumnarValue::Scalar(_)));
        let args = ColumnarValue::values_to_arrays(&values.args)?;
        let input_is_jsonb = values
            .arg_fields
            .first()
            .is_some_and(|field| Kind::from_field(field) == Kind::Jsonb);
        let result = if self.name == "mdb_elements" {
            elements(&args[0])
        } else {
            (0..args[0].len())
                .map(|i| evaluate(&self.name, self.kind, input_is_jsonb, &args, i))
                .collect::<Result<Vec<_>>>()
                .and_then(|v| array(self.kind, v.iter()))
        }
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &result, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}

fn register_one(ctx: &SessionContext, name: &str, inputs: Vec<D>, kind: Kind) {
    // Defer operator overload selection to the planner, which knows the
    // type of a parameter, column or expression used as the array index.
    let signature = if matches!(name, "mdb_get" | "mdb_get_text") {
        Signature::one_of(
            vec![
                TypeSignature::Exact(vec![D::Utf8, D::Int64]),
                TypeSignature::Exact(inputs),
            ],
            Volatility::Immutable,
        )
    } else {
        Signature::exact(inputs, Volatility::Immutable)
    };
    ctx.register_udf(ScalarUDF::from(DocumentFunction {
        name: name.into(),
        signature,
        kind,
    }))
}
pub fn register(ctx: &SessionContext, rules: &Rewriter) {
    use D::{Boolean as B, Utf8 as S};
    register_one(ctx, "mdb_json", vec![S], Kind::Json);
    register_one(ctx, "mdb_jsonb", vec![S], Kind::Jsonb);
    register_one(ctx, "mdb_query", vec![S, S], Kind::Json);
    for n in ["mdb_as_text", "mdb_typeof", "mdb_elements"] {
        register_one(ctx, n, vec![S], Kind::Text)
    }
    for n in ["mdb_get", "mdb_get_text", "mdb_path", "mdb_path_text"] {
        register_one(ctx, n, vec![S, S], Kind::Text)
    }
    for n in ["mdb_contains", "mdb_has", "mdb_exists"] {
        register_one(ctx, n, vec![S, S], Kind::Bool)
    }
    register_one(ctx, "mdb_length", vec![S], Kind::I32);
    register_one(ctx, "mdb_set", vec![S, S, S], Kind::Jsonb);
    register_one(ctx, "mdb_set_create", vec![S, S, S, B], Kind::Jsonb);
    for (name, &kind) in &rules.extra {
        register_one(ctx, name, vec![S, S, B, B], kind)
    }
}
