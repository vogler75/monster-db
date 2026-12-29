use super::{Error, Identity, J, Result, int, json};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as BASE};
use hmac::{Hmac, KeyInit, Mac};
use serde::{Serialize, de::DeserializeOwned};
use sha2::Sha256;
use std::ops::Range;

pub const PAGE_LIMIT: usize = 500;
type Signature = Hmac<Sha256>;

fn sign(id: &Identity, scope: &str, position: &[u8], secret: Option<&[u8]>) -> Signature {
    let mut mac = Signature::new_from_slice(secret.unwrap_or(b"monsterdb/catalog/v1"))
        .expect("HMAC permits any key length");
    mac.update(&(id.id.len() as u64).to_be_bytes());
    mac.update(id.id.as_bytes());
    mac.update(scope.as_bytes());
    mac.update(position);
    mac
}
fn bad() -> Error {
    Error::new(
        "STALE_CURSOR",
        "invalid or expired cursor, reload this list",
    )
}
fn size(args: &J, fallback: usize) -> Result<usize> {
    let count = int(args, "first", fallback)?;
    if !(1..=PAGE_LIMIT).contains(&count) {
        return Err(Error::invalid(format!("first must be 1..{PAGE_LIMIT}")));
    }
    Ok(count)
}

/// Cursors never grant access. Re-check permissions before applying the
/// position to an already filtered collection. Job cursors are signed with a
/// process secret; catalog cursors are portable between members.
pub fn page(
    id: &Identity,
    scope: &str,
    len: usize,
    args: &J,
    secret: Option<&[u8]>,
) -> Result<(Range<usize>, J)> {
    let count = size(args, if secret.is_some() { 100 } else { 50 })?;
    let tag = |index: usize| sign(id, scope, &(index as u64).to_be_bytes(), secret);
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
/// A page of a list that changes between requests. `items` are sorted by `key`
/// and the cursor holds the key of the last item, which may be gone by now.
pub fn seek<T, K: Ord + Serialize + DeserializeOwned>(
    id: &Identity,
    scope: &str,
    items: &[T],
    args: &J,
    key: impl Fn(&T) -> K,
) -> Result<(Range<usize>, J)> {
    let count = size(args, 50)?;
    let scope = format!("{scope}\0");
    let start = if args["after"].is_null() {
        0
    } else {
        let after = args["after"].as_str().ok_or_else(bad)?;
        let (position, signature) = after.split_once('.').ok_or_else(bad)?;
        let position = BASE.decode(position).map_err(|_| bad())?;
        sign(id, &scope, &position, None)
            .verify_slice(&BASE.decode(signature).map_err(|_| bad())?)
            .map_err(|_| bad())?;
        let last: K = serde_json::from_slice(&position).map_err(|_| bad())?;
        items.partition_point(|item| key(item) <= last)
    };
    let end = start.saturating_add(count).min(items.len());
    let cursor = match items[start..end].last() {
        None => None,
        Some(item) => {
            let position = serde_json::to_vec(&key(item)).map_err(Error::internal)?;
            let signature = sign(id, &scope, &position, None).finalize().into_bytes();
            Some(format!(
                "{}.{}",
                BASE.encode(&position),
                BASE.encode(signature)
            ))
        }
    };
    Ok((
        start..end,
        json!({"hasNextPage":end<items.len(),"endCursor":cursor}),
    ))
}
pub fn list(id: &Identity, scope: &str, args: &J, values: Vec<J>) -> Result<J> {
    let (range, info) = page(id, scope, values.len(), args, None)?;
    Ok(json!({"items":&values[range],"pageInfo":info}))
}
