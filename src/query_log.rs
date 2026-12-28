//! Recent statements and MCP tool calls on this node, in memory only. Entries start when a
//! statement arrives, so the log also shows what is running now. Parameter
//! values are never recorded.
use crate::{
    error::{Error, Result},
    value::{Output, now},
};
use parking_lot::Mutex;
use std::{
    collections::VecDeque,
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};

/// Bytes kept of a statement and of an error message. With the largest
/// configured log this bounds its memory to about 50 MB.
const MAX_SQL: usize = 4096;
const MAX_ERROR: usize = 512;

pub struct QueryLog {
    capacity: usize,
    list: Mutex<List>,
}
#[derive(Default)]
struct List {
    last: i64,
    entries: VecDeque<Arc<Entry>>,
}

/// Who sent a statement and how.
#[derive(Clone, Default)]
pub struct Origin {
    pub user: String,
    pub admin: bool,
    pub database: String,
    pub application: String,
    pub client: Option<String>,
    /// `SQL`, `INFLUXQL`, `PROMQL` or `MCP`, as in the management API.
    pub language: &'static str,
    pub source: &'static str,
    pub in_transaction: bool,
}
pub struct Entry {
    pub id: i64,
    pub started: i64,
    begun: Instant,
    pub origin: Origin,
    pub sql: String,
    pub truncated: bool,
    pub parameters: usize,
    end: OnceLock<End>,
}
pub struct End {
    elapsed: Duration,
    pub state: &'static str,
    pub rows: Option<i64>,
    /// Code and message.
    pub error: Option<(String, String)>,
}
impl Entry {
    pub fn end(&self) -> Option<&End> {
        self.end.get()
    }
    pub fn state(&self) -> &'static str {
        self.end().map_or("running", |e| e.state)
    }
    /// The final duration, or the time so far of a running statement.
    pub fn milliseconds(&self) -> f64 {
        let elapsed = self
            .end()
            .map_or_else(|| self.begun.elapsed(), |e| e.elapsed);
        elapsed.as_micros() as f64 / 1000.
    }
}

fn shorten(text: &str, limit: usize) -> String {
    if text.len() <= limit {
        return text.to_owned();
    }
    let mut end = limit;
    while !text.is_char_boundary(end) {
        end -= 1
    }
    format!("{}…", &text[..end])
}

impl QueryLog {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            list: Mutex::default(),
        }
    }
    pub fn capacity(&self) -> usize {
        self.capacity
    }
    pub fn begin(&self, origin: Origin, sql: &str, parameters: usize) -> Running {
        if self.capacity == 0 {
            return Running(None);
        }
        let sql = sql.trim();
        let truncated = sql.len() > MAX_SQL;
        let sql = shorten(sql, MAX_SQL);
        let mut list = self.list.lock();
        list.last += 1;
        let entry = Arc::new(Entry {
            id: list.last,
            started: now(),
            begun: Instant::now(),
            origin,
            sql,
            truncated,
            parameters,
            end: OnceLock::new(),
        });
        while list.entries.len() >= self.capacity {
            list.entries.pop_front();
        }
        list.entries.push_back(entry.clone());
        Running(Some(entry))
    }
}

/// Completes its entry. A client can disconnect or cancel at any time, which
/// drops the statement without a result.
#[must_use]
pub struct Running(Option<Arc<Entry>>);
impl Running {
    pub fn finish(mut self, result: &Result<Output>) {
        match result {
            Ok(out) if !out.fields.is_empty() => {
                self.end("succeeded", Some(out.rows.len() as i64), None)
            }
            // Command tags end with the number of rows changed.
            Ok(out) => self.end(
                "succeeded",
                out.tag.rsplit(' ').next().and_then(|n| n.parse().ok()),
                None,
            ),
            Err(e) => self.end("failed", None, Some(e)),
        }
    }
    pub fn succeed(mut self, rows: usize) {
        self.end("succeeded", Some(rows as i64), None)
    }
    pub fn complete(mut self) {
        self.end("succeeded", None, None)
    }
    pub fn fail(mut self, error: &Error) {
        self.end("failed", None, Some(error))
    }
    fn end(&mut self, state: &'static str, rows: Option<i64>, error: Option<&Error>) {
        if let Some(entry) = self.0.take() {
            let _ = entry.end.set(End {
                elapsed: entry.begun.elapsed(),
                state,
                rows,
                error: error.map(|e| {
                    // Engine messages can echo a bound value. Keep only the code for MCP.
                    let message = if entry.origin.language == "MCP" {
                        "MCP tool call failed".into()
                    } else if entry.origin.source == "mcp" {
                        "MCP statement failed".into()
                    } else {
                        shorten(&e.message, MAX_ERROR)
                    };
                    (e.code.to_string(), message)
                }),
            });
        }
    }
}
impl Drop for Running {
    fn drop(&mut self) {
        self.end("cancelled", None, None)
    }
}

/// The log as one account sees it. Administrators see all statements in their
/// databases, everyone else only their own.
pub struct Viewer<'a> {
    pub log: &'a QueryLog,
    pub user: &'a str,
    pub admin: bool,
    /// Databases of the account. Empty for unrestricted administrators.
    pub databases: &'a [String],
}
impl Viewer<'_> {
    pub fn entries(&self) -> Vec<Arc<Entry>> {
        let list = self.log.list.lock();
        list.entries
            .iter()
            .filter(|e| {
                if self.admin {
                    self.databases.is_empty() || self.databases.contains(&e.origin.database)
                } else {
                    // Anonymous readers can share their name with the local
                    // administrator.
                    !e.origin.admin
                        && e.origin.user == self.user
                        && (e.origin.source != "mcp" || self.databases.contains(&e.origin.database))
                }
            })
            .cloned()
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn origin(user: &str, admin: bool, database: &str) -> Origin {
        Origin {
            user: user.into(),
            admin,
            database: database.into(),
            ..Origin::default()
        }
    }
    fn seen(log: &QueryLog, user: &str, admin: bool, databases: &[String]) -> Vec<i64> {
        let viewer = Viewer {
            log,
            user,
            admin,
            databases,
        };
        viewer.entries().iter().map(|e| e.id).collect()
    }

    #[test]
    fn keeps_the_last_statements_and_their_outcome() {
        let log = QueryLog::new(3);
        log.begin(origin("a", true, "lab"), "SELECT 0", 0)
            .finish(&Ok(Output::command("SELECT 1")));
        let running = log.begin(origin("a", true, "lab"), "SELECT 1", 2);
        log.begin(origin("a", true, "lab"), "INSERT", 0)
            .finish(&Ok(Output::command("INSERT 0 5")));
        log.begin(origin("a", true, "lab"), "SELECT", 0)
            .finish(&Err(Error::syntax("é".repeat(MAX_ERROR))));
        drop(log.begin(origin("a", true, "lab"), &"é".repeat(MAX_SQL), 0));
        assert_eq!(seen(&log, "a", true, &[]), [3, 4, 5]);
        let list = log.list.lock().entries.clone();
        let end = |i: usize| list[i].end().unwrap();
        assert_eq!((end(0).state, end(0).rows), ("succeeded", Some(5)));
        assert_eq!(end(1).state, "failed");
        assert_eq!(end(1).error.as_ref().unwrap().0, "42601");
        assert_eq!(end(2).state, "cancelled");
        assert!(list[2].sql.ends_with('…') && list[2].sql.len() < MAX_SQL + 4);
        // Its entry has already left the log.
        running.finish(&Ok(Output::command("SELECT 1")));
        let off = QueryLog::new(0);
        off.begin(origin("a", true, "lab"), "SELECT 1", 0)
            .finish(&Ok(Output::default()));
        assert!(seen(&off, "a", true, &[]).is_empty());
    }

    #[test]
    fn mcp_log_respects_current_database_grants_and_masks_errors() {
        let log = QueryLog::new(4);
        for db in ["lab", "other"] {
            let mut who = origin("__mdb_mcp_token_example", false, db);
            who.source = "mcp";
            log.begin(who, "SELECT $1", 1)
                .fail(&Error::invalid("secret binding"));
        }
        assert_eq!(
            seen(&log, "__mdb_mcp_token_example", false, &["lab".into()]),
            [1]
        );
        let list = log.list.lock();
        assert_eq!(
            list.entries[0].end().unwrap().error.as_ref().unwrap().1,
            "MCP statement failed"
        );
    }

    #[test]
    fn accounts_see_only_what_they_may() {
        let log = QueryLog::new(10);
        for (user, admin, db) in [
            ("lab", true, "lab"),
            ("lab", false, "lab"),
            ("eve", false, "lab"),
            ("root", true, "other"),
        ] {
            drop(log.begin(origin(user, admin, db), "SELECT 1", 0));
        }
        assert_eq!(seen(&log, "root", true, &[]), [1, 2, 3, 4]);
        assert_eq!(seen(&log, "root", true, &["lab".into()]), [1, 2, 3]);
        assert_eq!(seen(&log, "lab", false, &["lab".into()]), [2]);
        assert_eq!(seen(&log, "eve", false, &["lab".into()]), [3]);
    }
}
