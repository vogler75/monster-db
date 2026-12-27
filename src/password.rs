//! Argon2id password hashes for accounts. Generated tokens keep plain SHA-256
//! digests, which are safe only because the tokens are random.
use crate::error::{Error, Result};
use argon2::{
    Algorithm, Argon2, Params, PasswordHash, PasswordHasher, PasswordVerifier, Version,
    password_hash::SaltString,
};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::LazyLock,
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;

/// Failed logins in a row before an account pauses further attempts.
const FREE_ATTEMPTS: u32 = 5;
const LONGEST_PAUSE: u64 = 30;

#[derive(Default)]
struct Failures {
    count: u32,
    until: Option<Instant>,
}
/// Both maps are keyed by the salted hash, so configured accounts bound their size.
/// Verified passwords are remembered as keyed digests to keep HTTP requests fast.
static VERIFIED: LazyLock<parking_lot::Mutex<HashMap<String, [u8; 32]>>> =
    LazyLock::new(Default::default);
/// Held during a verification. This also limits the memory and CPU spent on logins.
static FAILURES: LazyLock<tokio::sync::Mutex<HashMap<String, Failures>>> =
    LazyLock::new(Default::default);
static PROCESS_KEY: LazyLock<[u8; 32]> = LazyLock::new(|| {
    let mut key = [0; 32];
    key[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    key[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    key
});

pub fn is_hash(stored: &str) -> bool {
    stored.starts_with("$argon2id$")
}
pub fn hash(secret: &[u8]) -> Result<String> {
    if secret.is_empty() || secret.len() > 1024 {
        return Err(Error::invalid("a password needs 1 to 1024 bytes"));
    }
    let salt = SaltString::encode_b64(uuid::Uuid::new_v4().as_bytes()).map_err(Error::internal)?;
    Ok(Argon2::default()
        .hash_password(secret, &salt)
        .map_err(Error::internal)?
        .to_string())
}
/// Check a configured hash. The limits keep a login from exhausting the server.
pub fn validate(stored: &str) -> Result<()> {
    let valid = PasswordHash::new(stored).ok().is_some_and(|h| {
        h.salt.is_some()
            && h.hash.is_some()
            && h.version == Some(Version::V0x13.into())
            && Algorithm::try_from(h.algorithm) == Ok(Algorithm::Argon2id)
            && Params::try_from(&h)
                .is_ok_and(|p| p.m_cost() <= 256 << 10 && p.t_cost() <= 16 && p.p_cost() <= 16)
    });
    if valid {
        Ok(())
    } else {
        Err(Error::invalid(
            "invalid Argon2id password hash. Create one with monsterdb password",
        ))
    }
}
fn digest(stored: &str, secret: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(*PROCESS_KEY);
    h.update((stored.len() as u64).to_le_bytes());
    h.update(stored);
    h.update(secret);
    h.finalize().into()
}
pub async fn verify(account: &str, stored: &str, secret: &[u8]) -> Result<()> {
    let seen = digest(stored, secret);
    let known = || {
        VERIFIED
            .lock()
            .get(stored)
            .is_some_and(|v| bool::from(v.ct_eq(&seen)))
    };
    if known() {
        return Ok(());
    }
    let mut failures = FAILURES.lock().await;
    if known() {
        return Ok(());
    }
    let now = Instant::now();
    let entry = failures.entry(stored.to_owned()).or_default();
    if entry.until.is_some_and(|t| now < t) {
        return Err(Error::new(
            "28000",
            "too many failed logins, try again later",
        ));
    }
    // Count first, so that a client cannot avoid the limit by disconnecting early.
    entry.count = entry.count.saturating_add(1);
    if entry.count >= FREE_ATTEMPTS {
        let pause = (1 << (entry.count - FREE_ATTEMPTS).min(5)).min(LONGEST_PAUSE);
        entry.until = Some(now + Duration::from_secs(pause));
    }
    let (hash, password) = (stored.to_owned(), secret.to_owned());
    let valid = tokio::task::spawn_blocking(move || {
        PasswordHash::new(&hash)
            .is_ok_and(|h| Argon2::default().verify_password(&password, &h).is_ok())
    })
    .await
    .map_err(Error::internal)?;
    if valid {
        failures.remove(stored);
        VERIFIED.lock().insert(stored.to_owned(), seen);
        return Ok(());
    }
    if let Some(Failures {
        count,
        until: Some(_),
    }) = failures.get(stored)
    {
        tracing::warn!(%account, failures = count, "repeated failed logins, pausing new attempts");
    }
    Err(Error::new("28000", "invalid credentials"))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn hashes_are_salted_and_bounded() {
        let a = hash(b"manager").unwrap();
        assert_ne!(a, hash(b"manager").unwrap());
        assert!(is_hash(&a));
        validate(&a).unwrap();
        assert!(hash(b"").is_err());
        for bad in [
            "$argon2id$",
            &a.replace("$argon2id$", "$argon2i$"),
            &a.replace("m=19456", "m=1048576"),
            &a.replace("t=2", "t=1000"),
            &a[..a.rfind('$').unwrap()],
        ] {
            assert!(validate(bad).is_err(), "{bad}");
        }
    }
    #[tokio::test]
    async fn repeated_failures_pause_new_logins_but_not_known_ones() {
        let stored = hash(b"short").unwrap();
        for _ in 0..3 {
            assert!(verify("a", &stored, b"wrong").await.is_err());
        }
        // A success starts the count again.
        verify("a", &stored, b"short").await.unwrap();
        for _ in 0..FREE_ATTEMPTS {
            let e = verify("a", &stored, b"wrong").await.unwrap_err();
            assert_eq!(e.message, "invalid credentials");
        }
        let e = verify("a", &stored, b"other").await.unwrap_err();
        assert!(e.message.contains("too many"), "{e:?}");
        verify("a", &stored, b"short").await.unwrap();

        let fresh = hash(b"short").unwrap();
        for _ in 0..FREE_ATTEMPTS {
            assert!(verify("b", &fresh, b"wrong").await.is_err());
        }
        assert!(verify("b", &fresh, b"short").await.is_err());
        tokio::time::sleep(Duration::from_millis(1100)).await;
        verify("b", &fresh, b"short").await.unwrap();
    }
}
