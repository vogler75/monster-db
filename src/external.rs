//! Read-only external tables. Only the definition is replicated. File handles,
//! metadata caches and worker limits belong to the responding node.
mod files;
mod reader;
#[cfg(test)]
mod tests;

use crate::{
    engine::Database,
    error::{Error, Result},
    schema::{MAX_COLUMNS, Role, Schema, validate_name},
    value::Kind,
};
use datafusion::catalog::TableProvider;
pub(crate) use files::{Files, TIMEOUT, check_roots};
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, sync::Arc};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Identity {
    pub bytes: u64,
    pub footer: [u8; 32],
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Definition {
    pub schema: Arc<Schema>,
    pub location: String,
    pub rows: u64,
    pub identity: Identity,
}

impl Definition {
    // This check must work for a snapshot or log entry with no file mounted.
    pub(crate) fn validate(&self, name: &str) -> Result<()> {
        files::validate_location(&self.location)?;
        validate_name(name)?;
        let s = &self.schema;
        if s.name != name
            || !s.id.starts_with("ext-")
            || s.revision != 1
            || s.series
            || !s.primary.is_empty()
            || !s.extras.is_empty()
            || !(1..=MAX_COLUMNS).contains(&s.columns.len())
        {
            return Err(Error::invalid("invalid external table definition"));
        }
        let mut names = HashSet::new();
        for c in &s.columns {
            validate_name(&c.name)?;
            if !names.insert(&c.name) {
                return Err(Error::new(
                    "42701",
                    format!("duplicate external column {}", c.name),
                ));
            }
            if c.role != Role::Attribute
                || c.generated.is_some()
                || c.default.is_some()
                || matches!(c.kind, Kind::Bytes | Kind::TextArray | Kind::IntArray)
                || matches!(c.kind, Kind::Decimal(p, r) if p == 0 || p > 38 || r > p)
            {
                return Err(Error::invalid(format!(
                    "invalid external column {}",
                    c.name
                )));
            }
        }
        Ok(())
    }

    pub(crate) fn source(self: &Arc<Self>, files: &Arc<Files>) -> Arc<dyn TableProvider> {
        Arc::new(reader::Source::new(self.clone(), files.clone()))
    }
}

impl Database {
    pub(crate) fn check_external_name(&self, name: &str) -> Result<()> {
        validate_name(name)?;
        if self.external.contains_key(name)
            || self.views.contains_key(name)
            || self.sql_views.contains_key(name)
            || self.tables.contains_key(name)
            || self
                .tables
                .values()
                .any(|t| t.schema.extras.indexes.iter().any(|i| i.name == name))
        {
            return Err(Error::new(
                "42P07",
                format!("relation {name} already exists"),
            ));
        }
        Ok(())
    }

    pub(crate) fn external_source(&self, name: &str) -> Option<Arc<dyn TableProvider>> {
        self.external.get(name).map(|d| d.source(&self.files))
    }
}
