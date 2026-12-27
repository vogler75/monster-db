//! Build resolvers from the version-controlled contract, including nested
//! non-null/list types, default values and the two subscription fields.
use super::{App, Error, Identity, J, Result, auth, code, resolve};
use async_graphql::{
    Data, ErrorExtensions, Value,
    dynamic::{
        Enum, Field, FieldFuture, FieldValue, InputObject, InputValue, Object, ResolverContext,
        Scalar, Schema, Subscription, SubscriptionField, SubscriptionFieldFuture, TypeRef,
    },
    parser::{
        parse_schema,
        types::{BaseType, InputValueDefinition, Type, TypeKind, TypeSystemDefinition},
    },
};
use async_graphql_axum::{GraphQLProtocol, GraphQLWebSocket};
use axum::{
    Extension, Json, Router,
    extract::{DefaultBodyLimit, State, WebSocketUpgrade},
    http::{HeaderMap, header},
    response::Response,
    routing::post,
};
use std::time::Duration;

pub const CONTRACT: &str = include_str!("../../api/schema.graphql");
fn kind(t: &Type) -> TypeRef {
    let inner = match &t.base {
        BaseType::Named(n) => TypeRef::named(n.to_string()),
        BaseType::List(elem) => TypeRef::List(Box::new(kind(elem))),
    };
    if t.nullable {
        inner
    } else {
        TypeRef::NonNull(Box::new(inner))
    }
}
fn input(d: InputValueDefinition) -> InputValue {
    let mut field = InputValue::new(d.name.node.to_string(), kind(&d.ty.node));
    if let Some(desc) = d.description {
        field = field.description(desc.node)
    }
    if let Some(default) = d.default_value {
        field = field.default_value(default.node)
    }
    field
}
fn arguments(ctx: &ResolverContext<'_>) -> async_graphql::Result<J> {
    Ok(J::Object(
        ctx.args
            .iter()
            .map(|(k, v)| Ok((k.to_string(), v.deserialize()?)))
            .collect::<async_graphql::Result<_>>()?,
    ))
}
fn error(e: Error) -> async_graphql::Error {
    let message = if e.code == "XX000" {
        tracing::error!("management request failed: {e}");
        "internal error"
    } else {
        &e.message
    };
    async_graphql::Error::new(message).extend_with(|_, ext| ext.set("code", code(&e)))
}
fn root(ctx: ResolverContext<'_>, name: String) -> FieldFuture<'_> {
    FieldFuture::new(async move {
        let data = resolve(
            ctx.data::<App>()?,
            ctx.data::<Identity>()?,
            &name,
            &arguments(&ctx)?,
        )
        .await
        .map_err(error)?;
        if data.is_null() {
            return Ok(None);
        }
        Ok(Some(FieldValue::value(Value::from_json(data)?)))
    })
}
fn subscription(ctx: ResolverContext<'_>, name: String) -> SubscriptionFieldFuture<'_> {
    SubscriptionFieldFuture::new(async move {
        let app = ctx.data::<App>()?.clone();
        let id = ctx.data::<Identity>()?.clone();
        let args = arguments(&ctx)?;
        Ok(async_stream::try_stream! {
            let mut last=J::Null;
            loop{
                let data=resolve(&app,&id,&name,&args).await.map_err(error)?;
                if data.is_null(){Err(async_graphql::Error::new("query no longer available, rerun it"))?}
                let finished=matches!(data["state"].as_str(),Some("SUCCEEDED"|"EXPIRED"|"FAILED"|"CANCELLED"));
                if data!=last {
                    last=data.clone();
                    yield FieldValue::value(Value::from_json(data)?);
                }
                if finished{break}
                tokio::time::sleep(Duration::from_millis(if name=="queryChanged"{250}else{2000})).await;
            }
        })
    })
}
pub fn schema() -> anyhow::Result<Schema> {
    let doc = parse_schema(CONTRACT)?;
    let mut builder = Schema::build("Query", Some("Mutation"), Some("Subscription"))
        .limit_complexity(500)
        .limit_depth(16)
        .limit_recursive_depth(64)
        .limit_directives(20);
    for def in doc.definitions {
        let TypeSystemDefinition::Type(ty) = def else {
            continue;
        };
        let name = ty.node.name.node.to_string();
        let desc = ty.node.description.map(|v| v.node);
        builder = match ty.node.kind {
            TypeKind::Scalar => {
                let mut scalar = Scalar::new(&name);
                if let Some(d) = desc {
                    scalar = scalar.description(d)
                }
                scalar=match name.as_str(){
                    "UInt64"=>scalar.validator(|v| matches!(v,Value::String(s) if s.len()<=20 && s.bytes().all(|c|c.is_ascii_digit()) && s.parse::<u64>().is_ok())),
                    "Instant"=>scalar.validator(|v|matches!(v,Value::String(s) if crate::value::parse_time(s).is_ok())),
                    "Cell"=>scalar.validator(|v|matches!(v,Value::Null|Value::String(_)|Value::Boolean(_)|Value::Number(_))),
                    _=>anyhow::bail!("unknown scalar {name}"),
                };
                builder.register(scalar)
            }
            TypeKind::Enum(e) => {
                let mut m = Enum::new(name);
                for v in e.values {
                    m = m.item(v.node.value.node.to_string())
                }
                builder.register(m)
            }
            TypeKind::InputObject(o) => {
                let mut otype = InputObject::new(name);
                if let Some(d) = desc {
                    otype = otype.description(d)
                }
                for f in o.fields {
                    otype = otype.field(input(f.node))
                }
                builder.register(otype)
            }
            TypeKind::Object(o) if name == "Subscription" => {
                let mut sub = Subscription::new(name);
                for f in o.fields {
                    let n = f.node.name.node.to_string();
                    let mut field =
                        SubscriptionField::new(n.clone(), kind(&f.node.ty.node), move |ctx| {
                            subscription(ctx, n.clone())
                        });
                    for arg in f.node.arguments {
                        field = field.argument(input(arg.node))
                    }
                    sub = sub.field(field);
                }
                builder.register(sub)
            }
            TypeKind::Object(o) => {
                let is_root = matches!(name.as_str(), "Query" | "Mutation");
                let mut obj = Object::new(name);
                if let Some(d) = desc {
                    obj = obj.description(d)
                }
                for f in o.fields {
                    let n = f.node.name.node.to_string();
                    let mut field = Field::new(n.clone(), kind(&f.node.ty.node), move |ctx| {
                        if is_root {
                            return root(ctx, n.clone());
                        }
                        let value = match ctx.parent_value.as_value() {
                            Some(Value::Object(m)) => m
                                .get(n.as_str())
                                .filter(|v| !matches!(v, Value::Null))
                                .cloned(),
                            _ => None,
                        };
                        FieldFuture::from_value(value)
                    });
                    if let Some(d) = f.node.description {
                        field = field.description(d.node)
                    }
                    for a in f.node.arguments {
                        field = field.argument(input(a.node))
                    }
                    obj = obj.field(field)
                }
                builder.register(obj)
            }
            _ => anyhow::bail!("unsupported management type {name}"),
        };
    }
    Ok(builder.finish()?)
}
async fn graphql(
    State(app): State<App>,
    Extension(schema): Extension<Schema>,
    remote: Option<Extension<Identity>>,
    headers: HeaderMap,
    Json(request): Json<async_graphql::Request>,
) -> Result<Json<async_graphql::Response>> {
    let id = match remote {
        Some(Extension(id)) => id,
        None => auth::authenticate(&app.node.config, &headers).await?,
    };
    let request = request.data(id).data(app);
    let response = tokio::time::timeout(Duration::from_secs(60), schema.execute(request))
        .await
        .map_err(|_| Error::unavailable("request timed out, check the operation by ID"))?;
    Ok(Json(response))
}
async fn socket(
    State(app): State<App>,
    Extension(schema): Extension<Schema>,
    remote: Option<Extension<Identity>>,
    protocol: GraphQLProtocol,
    mut headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Response {
    upgrade
        .max_message_size(1 << 20)
        .max_frame_size(1 << 20)
        .protocols(async_graphql::http::ALL_WEBSOCKET_PROTOCOLS)
        .on_upgrade(move |stream| async move {
            GraphQLWebSocket::new(stream, schema, protocol)
                .on_connection_init(move |payload| async move {
                    if let Some(v) = payload["authorization"]
                        .as_str()
                        .or_else(|| payload["Authorization"].as_str())
                    {
                        headers.insert(
                            header::AUTHORIZATION,
                            v.parse().map_err(|_| {
                                async_graphql::Error::new("invalid authorization header")
                            })?,
                        );
                    }
                    let mut data = Data::default();
                    data.insert(match remote {
                        Some(Extension(id)) => id,
                        None => auth::authenticate(&app.node.config, &headers)
                            .await
                            .map_err(error)?,
                    });
                    data.insert(app);
                    Ok(data)
                })
                .serve()
                .await
        })
}
pub fn routes(config: &crate::config::Graphql) -> anyhow::Result<Router<App>> {
    use axum::http::{HeaderValue, Method};
    use tower_http::cors::{AllowHeaders, AllowOrigin, CorsLayer};
    let mut handler = post(graphql).get(socket);
    if !config.allowed_origins.is_empty() {
        let origins = if config.allows("*") {
            AllowOrigin::any()
        } else {
            AllowOrigin::list(
                config
                    .allowed_origins
                    .iter()
                    .map(|s| s.parse::<HeaderValue>())
                    .collect::<std::result::Result<Vec<_>, _>>()?,
            )
        };
        handler = handler.layer::<_, std::convert::Infallible>(
            CorsLayer::new()
                .allow_origin(origins)
                .allow_methods([Method::POST, Method::GET])
                .allow_headers(AllowHeaders::mirror_request()),
        );
    }
    Ok(Router::new()
        .route("/graphql", handler)
        .layer(DefaultBodyLimit::max(2 << 20))
        .layer(Extension(schema()?)))
}
#[cfg(test)]
mod tests {
    #[test]
    fn contract_is_executable() {
        let s = super::schema().unwrap().sdl();
        assert!(
            s.contains("queryPage(")
                && s.contains("rows: [[Cell]!]!")
                && s.contains("queryChanged(")
        );
    }
}
