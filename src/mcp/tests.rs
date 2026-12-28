use super::*;
use crate::config::{Config, NodeFile};

#[test]
fn tool_log_masks_bindings_without_changing_request_and_respects_visibility() {
    let p = Principal {
        id: "__mdb_mcp_token_lab".into(),
        ..Default::default()
    };
    let log = QueryLog::new(4);
    let args = json!({"database":"lab","statement":"SELECT $1","parameters":[{"name":"$1","value":"private","dataType":"TEXT"}]});
    assert!(log_call(&QueryLog::new(0), &p, "run_query", Some("lab"), &args).is_none());
    let call = log_call(&log, &p, "run_query", Some("lab"), &args).unwrap();
    let viewer = crate::query_log::Viewer {
        log: &log,
        user: &p.id,
        admin: false,
        databases: &["lab".into()],
    };
    let entry = viewer.entries().pop().unwrap();
    assert_eq!(entry.state(), "running");
    assert_eq!(entry.origin.language, "MCP");
    assert_eq!(entry.origin.application, "run_query");
    let saved: J = serde_json::from_str(&entry.sql).unwrap();
    assert_eq!(saved["name"], "run_query");
    assert_eq!(saved["arguments"]["parameters"][0]["value"], "[redacted]");
    assert_eq!(args["parameters"][0]["value"], "private");
    call.complete();
    assert_eq!(entry.state(), "succeeded");
    assert_eq!(entry.end().unwrap().rows, None);
    log_call(&log, &p, "get_status", None, &json!({}))
        .unwrap()
        .complete();
    assert_eq!(viewer.entries().len(), 1);
    let admin = crate::query_log::Viewer {
        log: &log,
        user: "root",
        admin: true,
        databases: &[],
    };
    assert_eq!(admin.entries().len(), 2);
}

fn validate(j: J) -> Result<()> {
    let mut node = Config::from(NodeFile::standalone("lab", 18080).unwrap());
    node.mcp = Some(serde_json::from_value(j).map_err(|e| Error::invalid(e.to_string()))?);
    node.validate()
}

fn listener(auth: J) -> J {
    json!({"enabled":true,"listen":"127.0.0.1:18084","auth":auth})
}

#[test]
fn anonymous_is_opt_in_and_never_grants_database_lifecycle() {
    assert!(NodeFile::standalone("lab", 18080).unwrap().mcp.is_none());
    let mut local = listener(json!({"mode":"none","databases":["lab"]}));
    validate(local.clone()).unwrap();
    let config::McpAuth::None { scopes, .. } =
        serde_json::from_value(local["auth"].clone()).unwrap()
    else {
        unreachable!()
    };
    assert_eq!(scopes, vec![Scope::CatalogRead, Scope::Read]);
    for addr in [
        "127.0.0.1:0",
        "127.0.0.1:18080",
        "127.0.0.1:18083",
        "0.0.0.0:18084",
        "[::]:18084",
        "192.0.2.1:18084",
    ] {
        let mut bad = local.clone();
        bad["listen"] = json!(addr);
        assert!(validate(bad).is_err(), "{addr}");
    }
    for key in ["allowed_hosts", "allowed_origins"] {
        let mut bad = local.clone();
        bad[key] = json!(["localhost"]);
        assert!(validate(bad).is_err(), "{key}");
    }
    local["auth"]["scopes"] = json!(["catalog.read", "data.read", "data.write"]);
    assert!(validate(local.clone()).is_err());
    local["auto_approve"] = json!(true);
    validate(local.clone()).unwrap();
    local["auth"]["scopes"] = json!(["catalog.read", "data.read", "database.create"]);
    assert!(validate(local.clone()).is_err());
    local["auth"]["database_targets"] = json!(["lab2"]);
    assert!(validate(local).is_err());
}

#[test]
fn client_grants_are_explicit_and_credentials_cannot_be_reused() {
    let hash = "b".repeat(64);
    let account = json!({"id":"reader","token_hash":hash,"databases":["lab"]});
    let config = listener(json!({"mode":"token","tokens":[account]}));
    validate(config.clone()).unwrap();
    let mut pair = config.clone();
    pair["auth"]["tokens"]
        .as_array_mut()
        .unwrap()
        .push(account.clone());
    assert!(validate(pair.clone()).is_err());
    pair["auth"]["tokens"][1]["id"] = json!("new_name");
    assert!(validate(pair.clone()).is_err());
    pair["auth"]["tokens"][1]["token_hash"] = json!("e".repeat(64));
    validate(pair.clone()).unwrap();
    pair["approval_token_hash"] = json!(hash);
    assert!(validate(pair).is_err());
    for (field, val) in [
        ("token_hash", json!("plaintext-secret")),
        ("databases", json!([])),
        ("scopes", json!([])),
        ("scopes", json!(["data.read"])),
        ("scopes", json!(["data.write"])),
        ("scopes", json!(["admin"])),
        ("preauthorize", json!(["insert"])),
        ("preauthorize", json!(["delete"])),
        ("database_targets", json!(["plant"])),
    ] {
        let mut bad = config.clone();
        bad["auth"]["tokens"][0][field] = val;
        assert!(validate(bad).is_err(), "{field}");
    }
}

#[test]
fn remote_write_grants_require_tls_by_default_and_explicit_opt_in() {
    let mut node = listener(
        json!({"mode":"token","tokens":[{"id":"builder","token_hash":"d".repeat(64),"databases":["lab"],"scopes":["catalog.read","data.read","data.write"]}]}),
    );
    node["listen"] = json!("192.0.2.1:18084");
    node["auto_approve"] = json!(true);
    assert!(validate(node.clone()).is_err());
    node["tls"] = json!({"cert_file":"cert.pem","key_file":"key.pem"});
    validate(node.clone()).unwrap();
    node["auto_approve"] = json!(false);
    assert!(validate(node.clone()).is_err());
    node["auto_approve"] = json!(true);
    node["auth"] = json!({"mode":"none","databases":["lab"],"scopes":["catalog.read","data.read","data.write"]});
    assert!(validate(node).is_err());
}

#[test]
fn plaintext_lan_requires_explicit_private_networks_and_token_auth() {
    let mut node = listener(
        json!({"mode":"token","tokens":[{"id":"reader","token_hash":"d".repeat(64),"databases":["lab"]}]}),
    );
    node["listen"] = json!("0.0.0.0:18084");
    node["allow_insecure_http"] = json!(true);
    assert!(validate(node.clone()).is_err());
    node["allowed_cidrs"] = json!(["192.168.1.0/24", "10.0.0.5/32"]);
    validate(node.clone()).unwrap();
    for (field, value) in [
        ("allow_insecure_http", json!(false)),
        ("allowed_cidrs", json!([])),
        ("allowed_cidrs", json!(["0.0.0.0/0"])),
        ("allowed_cidrs", json!(["10.1.0.0/16", "192.168.1.7/24"])),
        ("allowed_cidrs", json!(["172.16.0.0/11"])),
        ("allowed_cidrs", json!(["127.0.0.1/32"])),
        ("allowed_cidrs", json!(["::/0"])),
        ("allowed_hosts", json!(["*"])),
        ("allowed_origins", json!(["https://example.org"])),
        ("listen", json!("192.0.2.1:18084")),
        ("listen", json!("[::]:18084")),
        ("tls", json!({"cert_file":"cert.pem","key_file":"key.pem"})),
        ("auth", json!({"mode":"none","databases":["lab"]})),
        (
            "auth",
            json!({"mode":"oauth","issuer":"https://login.example.org","resource":"https://linux6:18084/mcp","grants":[]}),
        ),
    ] {
        let mut bad = node.clone();
        bad[field] = value;
        assert!(validate(bad).is_err(), "{field}");
    }
    node["listen"] = json!("192.168.1.7:18084");
    validate(node).unwrap();
}

#[test]
fn oauth_requires_exact_issuer_scope_origin_and_resource() {
    let mut node = listener(
        json!({"mode":"oauth","issuer":"https://login.example.org/realms/factory",
       "resource":"https://db.example.org:18084/mcp","grants":[{"scope":"lab.reader","databases":["lab"],"scopes":["catalog.read","data.read"]}]}),
    );
    node["listen"] = json!("0.0.0.0:18084");
    node["allowed_hosts"] = json!(["db.example.org"]);
    assert!(validate(node.clone()).is_err());
    node["tls"] = json!({"cert_file":"cert.pem","key_file":"key.pem"});
    node["allowed_origins"] = json!(["https://console.example.org"]);
    validate(node.clone()).unwrap();
    node["auth"]["grants"][0]["scopes"] = json!(["catalog.read", "data.read", "data.write"]);
    assert!(validate(node.clone()).is_err());
    node["auto_approve"] = json!(true);
    validate(node.clone()).unwrap();
    for origin in [
        "*",
        "https://*.example.org",
        "null",
        "http://console.example.org",
        "https://console.example.org/other",
        "https://console.example.org?x=1",
    ] {
        let mut bad = node.clone();
        bad["allowed_origins"] = json!([origin]);
        assert!(validate(bad).is_err(), "{origin}");
    }
    for (key, value) in [
        ("issuer", "http://login.example.org"),
        ("issuer", "https://*.example.org"),
        ("issuer", "https://user@login.example.org"),
        ("resource", "https://db.example.org:18084/other"),
        ("resource", "https://db.example.org:18085/mcp"),
        ("resource", "https://another.example.org:18084/mcp"),
    ] {
        let mut bad = node.clone();
        bad["auth"][key] = json!(value);
        assert!(validate(bad).is_err(), "{value}");
    }
    node["auth"]["grants"][0]["scope"] = json!("not a word");
    assert!(validate(node).is_err());
}

#[test]
fn reject_ambiguous_mcp_input_before_dispatch() {
    let check = |tool: &str, args: J| {
        tools::validate(
            tools::definitions()
                .iter()
                .find(|t| t.name == tool)
                .unwrap(),
            &args,
        )
    };
    check(
        "run_query",
        json!({"database":"lab","statement":"SELECT 1","maxRows":10000,"pageSize":500}),
    )
    .unwrap();
    for bad in [
        json!({"database":"lab","statement":"SELECT 1","maxRows":0}),
        json!({"database":"lab","statement":"SELECT 1","pageSize":501}),
        json!({"database":"lab","statement":"SELECT 1","parameters":[{"value":7}]}),
        json!({"language":"SQL","statement":"SELECT 1"}),
    ] {
        assert!(check("run_query", bad).is_err())
    }
    assert!(
        check(
            "execute_change",
            json!({"database":"lab","planId":"a","requestId":"b","confirmed":true})
        )
        .is_err()
    );
    assert!(check("describe_object", json!({"database":"lab","ids":[]})).is_err());
}
