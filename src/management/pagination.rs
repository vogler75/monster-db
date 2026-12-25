use super::{Error, Identity, J, Result, int, json};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as BASE};
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

pub const PAGE_LIMIT: usize = 500;
type Signature = Hmac<Sha256>;

/// Cursors never grant access. Re-check permissions before applying the
/// position to an already filtered collection. Job cursors are signed with a
/// process secret; catalog cursors are portable between members.
pub fn page(
    id: &Identity,
    scope: &str,
    len: usize,
    args: &J,
    secret: Option<&[u8]>,
) -> Result<(std::ops::Range<usize>, J)> {
    let count = int(args, "first", if secret.is_some() { 100 } else { 50 })?;
    if !(1..=PAGE_LIMIT).contains(&count) {
        return Err(Error::invalid(format!("first must be 1..{PAGE_LIMIT}")));
    }
    let tag = |index: usize| {
        let mut mac = Signature::new_from_slice(secret.unwrap_or(b"monsterdb/catalog/v1"))
            .expect("HMAC permits any key length");
        mac.update(&(id.id.len() as u64).to_be_bytes());
        mac.update(id.id.as_bytes());
        mac.update(scope.as_bytes());
        mac.update(&(index as u64).to_be_bytes());
        mac
    };
    let bad = || {
        Error::new(
            "STALE_CURSOR",
            "invalid or expired cursor, reload this list",
        )
    };
    let start = if args["after"].is_null() {
        0
    } else {
        let after = args["after"].as_str().ok_or_else(bad)?;
        if after.len() > 80 {
            return Err(bad());
        }
        let (index, signature) = after.split_once('.').ok_or_else(bad)?;
        let index = index.parse::<usize>().map_err(|_| bad())?;
        if index > len {
            return Err(bad());
        }
        tag(index)
            .verify_slice(&BASE.decode(signature).map_err(|_| bad())?)
            .map_err(|_| bad())?;
        index
    };
    let end = start.saturating_add(count).min(len);
    let cursor =
        (end > start).then(|| format!("{end}.{}", BASE.encode(tag(end).finalize().into_bytes())));
    Ok((
        start..end,
        json!({"hasNextPage":end<len,"endCursor":cursor}),
    ))
}
pub fn list(id: &Identity, scope: &str, args: &J, values: Vec<J>) -> Result<J> {
    let (range, info) = page(id, scope, values.len(), args, None)?;
    Ok(json!({"items":&values[range],"pageInfo":info}))
}
