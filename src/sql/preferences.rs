//! Session settings understood by PostgreSQL clients. A transaction operates
//! on a private copy and publishes it only when COMMIT succeeds.
use super::syntax;
use crate::error::{Error, Result};
use sqlparser::ast::{ContextModifier, Expr, Reset, Set, Value};

#[derive(Debug, Clone)]
pub struct Preferences {
    pub application_name: String,
    pub timeout_ms: u64,
    /// After a conflict, an UPDATE or DELETE may find fewer rows than it reported.
    pub lower_counts: bool,
    extra_float_digits: i8,
    messages: String,
}
impl Default for Preferences {
    fn default() -> Self {
        Self {
            application_name: String::new(),
            timeout_ms: 0,
            lower_counts: false,
            extra_float_digits: 1,
            messages: "notice".into(),
        }
    }
}
const CONFLICT_COUNTS: &str = "monsterdb.conflict_counts";
fn key(name: &sqlparser::ast::ObjectName) -> Result<String> {
    let full = name.to_string().to_lowercase();
    if full == CONFLICT_COUNTS {
        return Ok(full);
    }
    syntax::name(name)
}
fn setting(e: &Expr) -> Result<String> {
    match e {
        Expr::Identifier(id) => Ok(id.value.clone()),
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(s) | Value::Number(s, _) => Ok(s.clone()),
            Value::Boolean(b) => Ok(b.to_string()),
            _ => Err(Error::unsupported("expected a constant session setting")),
        },
        _ => Err(Error::unsupported("expected a constant session setting")),
    }
}
fn duration_ms(input: &str) -> Result<u64> {
    let s = input.trim();
    let first = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let multiplier = match s[first..].trim() {
        "" | "ms" => 1,
        "s" => 1000,
        "min" => 60_000,
        "h" => 3_600_000,
        _ => return Err(Error::invalid("timeout units are ms, s, min or h")),
    };
    s[..first]
        .parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(multiplier))
        .filter(|n| *n <= i32::MAX as u64)
        .ok_or_else(|| {
            Error::invalid(
                "statement_timeout must fit a nonnegative signed 32-bit millisecond value",
            )
        })
}
impl Preferences {
    pub fn set(&mut self, change: &Set) -> Result<()> {
        let (key, value) = match change {
            Set::SingleAssignment {
                scope: None | Some(ContextModifier::Session),
                variable,
                values,
                hivevar: false,
            } if !values.is_empty() => {
                let name = key(variable)?;
                if values.len() == 1
                    && matches!(&values[0], Expr::Identifier(id) if id.quote_style.is_none() && id.value.eq_ignore_ascii_case("default"))
                {
                    return self.reset_key(&name);
                }
                (
                    name,
                    values
                        .iter()
                        .map(setting)
                        .collect::<Result<Vec<_>>>()?
                        .join(","),
                )
            }
            Set::SetTimeZone {
                local: false,
                value,
            } => ("timezone".into(), setting(value)?),
            Set::SetNames { charset_name, .. } => {
                ("client_encoding".into(), charset_name.value.clone())
            }
            _ => return Err(Error::unsupported("unsupported SET form")),
        };
        let norm = value.trim().to_ascii_lowercase();
        match key.as_str() {
            "application_name" if value.len() <= 1024 => self.application_name = value,
            "statement_timeout" => self.timeout_ms = duration_ms(&norm)?,
            CONFLICT_COUNTS if matches!(norm.as_str(), "exact" | "lower") => {
                self.lower_counts = norm == "lower"
            }
            "extra_float_digits" => {
                self.extra_float_digits = norm
                    .parse::<i8>()
                    .ok()
                    .filter(|n| (1..=3).contains(n))
                    .ok_or_else(|| {
                        Error::unsupported(
                            "only shortest round-trip floating point output is supported",
                        )
                    })?
            }
            "client_min_messages"
                if matches!(
                    norm.as_str(),
                    "debug"
                        | "debug1"
                        | "debug2"
                        | "debug3"
                        | "debug4"
                        | "debug5"
                        | "log"
                        | "notice"
                        | "warning"
                        | "error"
                ) =>
            {
                self.messages = norm
            }
            "timezone"
                if matches!(
                    norm.as_str(),
                    "utc" | "etc/utc" | "gmt" | "etc/gmt" | "+00:00" | "0"
                ) => {}
            "client_encoding" if matches!(norm.as_str(), "utf8" | "utf-8" | "unicode") => (),
            "standard_conforming_strings" if matches!(norm.as_str(), "true" | "on" | "1") => (),
            "datestyle"
                if matches!(
                    norm.replace(' ', "").as_str(),
                    "iso" | "iso,mdy" | "mdy,iso"
                ) => {}
            "search_path"
                if matches!(
                    norm.replace(' ', "").as_str(),
                    "public" | "$user,public" | "\"$user\",public" | "pg_catalog,public"
                ) => {}
            _ => {
                return Err(Error::unsupported(format!(
                    "unsupported session setting or value for {key}"
                )));
            }
        }
        Ok(())
    }
    fn reset_key(&mut self, key: &str) -> Result<()> {
        match key {
            "application_name" => self.application_name.clear(),
            "statement_timeout" => self.timeout_ms = 0,
            CONFLICT_COUNTS => self.lower_counts = false,
            "extra_float_digits" => self.extra_float_digits = 1,
            "client_min_messages" => self.messages = "notice".into(),
            "client_encoding"
            | "timezone"
            | "standard_conforming_strings"
            | "datestyle"
            | "search_path" => (),
            _ => return Err(Error::new("42704", "unrecognized configuration parameter")),
        }
        Ok(())
    }
    pub fn reset(&mut self, change: &Reset) -> Result<()> {
        match change {
            Reset::ALL => *self = Self::default(),
            Reset::ConfigurationParameter(n) => self.reset_key(&key(n)?)?,
            _ => return Err(Error::unsupported("cannot change the session identity")),
        }
        Ok(())
    }
    pub fn show(&self, name: &str, readonly: bool, default_readonly: bool) -> Result<String> {
        let on = |flag: bool| if flag { "on" } else { "off" };
        Ok(match name {
            "application_name" => return Ok(self.application_name.clone()),
            "extra_float_digits" => return Ok(self.extra_float_digits.to_string()),
            "client_min_messages" => &self.messages,
            "statement_timeout" if self.timeout_ms > 0 => {
                return Ok(format!("{}ms", self.timeout_ms));
            }
            "statement_timeout" => "0",
            CONFLICT_COUNTS => {
                if self.lower_counts {
                    "lower"
                } else {
                    "exact"
                }
            }
            "timezone" | "time zone" => "UTC",
            "server_version" => "16.0",
            "server_version_num" => "160000",
            "client_encoding" | "server_encoding" => "UTF8",
            "transaction_isolation" | "default_transaction_isolation" => "repeatable read",
            "transaction_read_only" => on(readonly),
            "default_transaction_read_only" => on(default_readonly),
            "standard_conforming_strings" | "integer_datetimes" => "on",
            "search_path" => "public",
            "datestyle" => "ISO, MDY",
            _ => return Err(Error::new("42704", "unrecognized configuration parameter")),
        }
        .to_owned())
    }
}
