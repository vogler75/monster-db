use super::{Error, J, Replica, Result, State, issue, items, json, str_field, uint};
use crate::{
    engine::{Change, Command},
    settings::{self, SPECS},
};
use std::collections::BTreeMap;

fn target(n: &Replica, scope: &J) -> Result<u64> {
    match str_field(scope, "scope")? {
        "CLUSTER" if scope["nodeId"].is_null() => Ok(0),
        "NODE" => {
            let id = uint(scope, "nodeId")?;
            // Each active-active writer has a one-voter Raft membership.
            // Both configured endpoints are valid administration targets.
            let known = if n.config.dual() {
                (1..=2).contains(&id)
            } else {
                id != 0 && n.metrics().membership_config.get_node(&id).is_some()
            };
            if !known {
                return Err(Error::invalid("unknown node"));
            }
            Ok(id)
        }
        _ => Err(Error::invalid("invalid configuration target")),
    }
}
pub(super) fn command(n: &Replica, s: &State, draft: &J) -> Result<Command> {
    if let Some(policy) = &n.config.active_active
        && policy.catalog_owner != n.config.node_id
    {
        return Err(Error::new(
            "25006",
            format!(
                "settings changes require catalog owner {}",
                policy.catalog_owner
            ),
        ));
    }
    let node = target(n, &draft["target"])?;
    let expected = uint(draft, "expectedRevision")?;
    if s.settings_for(node).revision != expected {
        return Err(Error::conflict());
    }
    let mut entries = BTreeMap::new();
    for change in items(draft, "changes")? {
        let key = str_field(change, "key")?;
        if entries
            .insert(key.to_owned(), uint(change, "value")?)
            .is_some()
        {
            return Err(Error::invalid("duplicate setting"));
        }
    }
    settings::validate(node, &entries)?;
    Ok(Command::new(
        "",
        s.index,
        vec![Change::Configure {
            node,
            expected,
            entries,
        }],
    ))
}
pub(super) fn query(n: &Replica, s: &State, op: &str, args: &J) -> Result<J> {
    if op == "validateSettings" {
        let check = command(n, s, &args["input"]);
        return Ok(
            json!({"valid":check.is_ok(),"restartRequired":false,"issues":check.err().iter().map(issue).collect::<Vec<_>>() }),
        );
    }
    let node = target(n, &args["target"])?;
    let config = s.settings_for(node);
    let entries = SPECS
        .iter()
        .filter(|spec| spec.node == (node != 0))
        .map(|spec| {
            let v = s.setting(node, spec.key, spec.default);
            json!({"key":spec.key,"effectiveValue":v.to_string(),"configuredValue":v.to_string(),
            "minimum":spec.min.to_string(),"maximum":spec.max.to_string(),"activation":"LIVE"})
        })
        .collect::<Vec<_>>();
    Ok(
        json!({"scope":if node==0{"CLUSTER"}else{"NODE"},"nodeId":(node!=0).then(||node.to_string()),"revision":config.revision.to_string(),"entries":entries}),
    )
}
