use serde::{Deserialize, Serialize};

pub type Result<T> = std::result::Result<T, Error>;

/// The same error travels through the state machine, SQL and HTTP.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("{message}")]
pub struct Error {
    pub code: String,
    pub message: String,
}

impl Error {
    pub fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new("22023", message)
    }
    pub fn syntax(message: impl Into<String>) -> Self {
        Self::new("42601", message)
    }
    pub fn unsupported(message: impl Into<String>) -> Self {
        Self::new("0A000", message)
    }
    pub fn conflict() -> Self {
        Self::new("40001", "concurrent change, retry the transaction")
    }
    pub fn limit(message: impl Into<String>) -> Self {
        Self::new("54000", message)
    }
    pub fn unavailable(message: impl Into<String>) -> Self {
        Self::new("57P03", message)
    }
    pub fn internal(e: impl std::fmt::Display) -> Self {
        Self::new("XX000", e.to_string())
    }
    /// Stored rows could not be read. A replica must not treat this as the
    /// outcome of a committed command.
    pub fn storage(e: impl std::fmt::Display) -> Self {
        Self::new("58030", e.to_string())
    }
    pub fn missing(table: &str) -> Self {
        Self::new("42P01", format!("unknown table or measurement {table}"))
    }
    pub fn column(col: &str) -> Self {
        Self::new("42703", format!("unknown column {col}"))
    }
    pub fn forbidden() -> Self {
        Self::new("42501", "permission denied")
    }
    /// Translate the write gate at HTTP and GraphQL write boundaries only. A
    /// read-only mapped measurement is still a normal validation error.
    pub fn public_write_gate(mut self) -> Self {
        if self.code == "25006" {
            self.code = "READ_ONLY".into();
        }
        self
    }
    /// Say where an error happened, keeping its code.
    pub fn context(self, place: &str) -> Self {
        Self::new(&self.code, format!("{place}: {}", self.message))
    }
    pub fn status(&self) -> u16 {
        match self.code.as_str() {
            "57P03" | "08006" | "53300" => 503,
            "57014" => 408,
            "42501" => 403,
            "28000" => 401,
            "READ_ONLY" | "40001" | "23505" | "42P07" => 409,
            "54000" => 413,
            "XX000" | "58030" => 500,
            _ => 400,
        }
    }
}
