//! What the engine hands to an output sink (Postgres, SQLite, ...), and the rules
//! every sink follows. Sinks are dumb on purpose: they apply row changes to a
//! table and remember how far they got.
//!
//! The engine computes, for each view and batch, the rows that changed: the old
//! version of a row as [`Change::Delete`] and the new version as
//! [`Change::Insert`]. A sink has to apply that batch atomically, together with
//! its own record of the batch number, so that a batch sent twice (after a
//! crash, say) is applied once.

pub mod contract;
pub mod secret;
pub mod status;

pub use secret::{Connection, Endpoint, Resolved, Secret, SecretRef, TlsFiles};
pub use status::{FeedState, Limits, SinkState, Status};

/// One changed document, as the source delivers it.
#[derive(Clone, Debug, PartialEq)]
pub struct DocChange {
    pub id: String,
    /// The revision of `doc`.
    pub rev: String,
    pub deleted: bool,
    /// The document itself. A deletion carries only its tombstone.
    pub doc: serde_json::Value,
}

/// Changes read in one request. `seq` is the position to resume from after them.
#[derive(Clone, Debug, PartialEq)]
pub struct Batch {
    pub seq: String,
    pub changes: Vec<DocChange>,
}

use std::collections::{HashMap, HashSet};
use std::fmt;

use async_trait::async_trait;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColumnType {
    Text,
    Integer,
    Real,
    Boolean,
    /// A date and time without a time zone: `YYYY-MM-DD[ T]HH:MM[:SS[.fff]]`,
    /// or just a date. A trailing `Z` is accepted and dropped. Other offsets
    /// are refused, because sinks disagree about what to do with them.
    Timestamp,
}

impl ColumnType {
    /// Reads the type names used in config files, ignoring case.
    pub fn parse(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "text" => Some(Self::Text),
            "integer" => Some(Self::Integer),
            "real" => Some(Self::Real),
            "boolean" => Some(Self::Boolean),
            "timestamp" => Some(Self::Timestamp),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Column {
    pub name: String,
    pub ty: ColumnType,
}

#[derive(Clone, Debug)]
pub struct ViewSchema {
    pub name: String,
    pub columns: Vec<Column>,
    /// Columns that identify a row. Key values may be NULL; two NULLs are the same key.
    pub key: Vec<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
    Boolean(bool),
    Integer(i64),
    Real(f64),
    Text(String),
}

/// A whole row, with values in the order of [`ViewSchema::columns`].
#[derive(Clone, Debug, PartialEq)]
pub enum Change {
    Insert(Vec<Value>),
    Delete(Vec<Value>),
}

#[derive(Debug)]
pub enum SinkError {
    /// The destination table does not match the view.
    Layout(String),
    /// A row does not fit its column types.
    Data(String),
    /// The database failed.
    Backend(String),
}

impl fmt::Display for SinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SinkError::Layout(m) | SinkError::Data(m) | SinkError::Backend(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for SinkError {}

#[async_trait]
pub trait Sink: Send + Sync {
    /// Creates the view's table if it is missing. A table that has only the
    /// first of the view's columns gets the others added, as NULL. Any other
    /// difference fails with [`SinkError::Layout`]. Safe to repeat.
    async fn prepare(&self, schema: &ViewSchema) -> Result<(), SinkError>;

    /// The last batch applied to a view, or 0.
    async fn position(&self, view: &str) -> Result<u64, SinkError>;

    /// Applies one batch (numbered from 1) and records it, all or nothing.
    ///
    /// - A batch at or below the view's position is ignored.
    /// - Batch numbers may skip: a batch that changed nothing need not be sent.
    /// - Within a batch every delete is applied before any insert, so the
    ///   old and new version of a row can arrive in any order.
    /// - If several inserts share a key, the last one wins.
    async fn apply(
        &self,
        schema: &ViewSchema,
        batch: u64,
        changes: &[Change],
    ) -> Result<(), SinkError>;

    /// Applies changes without a batch number, all or nothing, and leaves the
    /// view's position where it is. A snapshot of a big view is sent as many
    /// of these, followed by an [`apply`](Sink::apply) with no changes, which
    /// records where the snapshot was taken. The changes are written the same
    /// way, so one that was applied before and is sent again does no harm.
    async fn apply_part(&self, schema: &ViewSchema, changes: &[Change]) -> Result<(), SinkError>;
}

/// What a sink has to do for one batch, once rows are checked and converted.
pub struct Plan {
    /// Keys to delete, each once, in the order the schema's `key` lists them.
    pub deletes: Vec<Vec<Value>>,
    /// Rows to insert, at most one per key.
    pub inserts: Vec<Vec<Value>>,
}

impl ViewSchema {
    pub fn validate(&self) -> Result<(), SinkError> {
        let bad = |m: String| Err(SinkError::Layout(format!("view {}: {m}", self.name)));
        let mut names = HashSet::new();
        for column in &self.columns {
            if !names.insert(column.name.as_str()) {
                return bad(format!("duplicate column {}", column.name));
            }
        }
        if self.columns.is_empty() || self.key.is_empty() {
            return bad("needs columns and a key".into());
        }
        match self.key.iter().find(|k| !names.contains(k.as_str())) {
            Some(k) => bad(format!("key column {k} is not a column")),
            None => Ok(()),
        }
    }

    fn key_indexes(&self) -> Vec<usize> {
        let position = |k: &String| self.columns.iter().position(|c| &c.name == k).unwrap();
        self.key.iter().map(position).collect()
    }

    /// Checks a row against the schema and converts values that fit the column
    /// (`"42"` into an integer column, `1` into a boolean one, and so on).
    pub fn coerce_row(&self, row: &[Value]) -> Result<Vec<Value>, SinkError> {
        if row.len() != self.columns.len() {
            return Err(SinkError::Data(format!(
                "view {}: row has {} values for {} columns",
                self.name,
                row.len(),
                self.columns.len()
            )));
        }
        self.columns
            .iter()
            .zip(row)
            .map(|(column, value)| {
                coerce(column.ty, value).map_err(|why| {
                    SinkError::Data(format!("view {}, column {}: {why}", self.name, column.name))
                })
            })
            .collect()
    }
}

pub fn plan(schema: &ViewSchema, changes: &[Change]) -> Result<Plan, SinkError> {
    let key_indexes = schema.key_indexes();
    let mut deletes = Vec::new();
    let mut deleted = HashSet::new();
    let mut inserts: Vec<Vec<Value>> = Vec::new();
    let mut inserted_at = HashMap::new();

    for change in changes {
        let (Change::Insert(row) | Change::Delete(row)) = change;
        let row = schema.coerce_row(row)?;
        let key: Vec<Value> = key_indexes.iter().map(|&i| row[i].clone()).collect();
        let id = format!("{key:?}");
        // An insert replaces whatever has its key, so its key is deleted too.
        if deleted.insert(id.clone()) {
            deletes.push(key);
        }
        if let Change::Insert(_) = change {
            match inserted_at.get(&id) {
                Some(&i) => inserts[i] = row,
                None => {
                    inserted_at.insert(id, inserts.len());
                    inserts.push(row);
                }
            }
        }
    }
    Ok(Plan { deletes, inserts })
}

/// A name, quoted for use in SQL. Both SQLite and Postgres accept this form.
pub fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn coerce(ty: ColumnType, value: &Value) -> Result<Value, String> {
    use ColumnType as T;
    use Value as V;
    Ok(match (ty, value) {
        (_, V::Null) => V::Null,

        (T::Text, V::Text(s)) => V::Text(s.clone()),
        (T::Text, V::Integer(i)) => V::Text(i.to_string()),
        (T::Text, V::Real(f)) => V::Text(f.to_string()),
        (T::Text, V::Boolean(b)) => V::Text(b.to_string()),

        (T::Integer, V::Integer(i)) => V::Integer(*i),
        (T::Integer, V::Real(f)) if f.fract() == 0.0 && f.abs() < 9.0e15 => V::Integer(*f as i64),
        (T::Integer, V::Text(s)) => match s.trim().parse() {
            Ok(i) => V::Integer(i),
            Err(_) => return Err(format!("{s:?} is not an integer")),
        },
        (T::Integer, V::Boolean(b)) => V::Integer(*b as i64),

        (T::Real, V::Real(f)) if f.is_finite() => V::Real(*f),
        (T::Real, V::Integer(i)) => V::Real(*i as f64),
        (T::Real, V::Text(s)) => match s.trim().parse::<f64>() {
            Ok(f) if f.is_finite() => V::Real(f),
            _ => return Err(format!("{s:?} is not a number")),
        },

        (T::Boolean, V::Boolean(b)) => V::Boolean(*b),
        (T::Boolean, V::Integer(0)) => V::Boolean(false),
        (T::Boolean, V::Integer(1)) => V::Boolean(true),
        (T::Boolean, V::Text(s)) => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "t" | "1" => V::Boolean(true),
            "false" | "f" | "0" => V::Boolean(false),
            _ => return Err(format!("{s:?} is not a boolean")),
        },

        (T::Timestamp, V::Text(s)) => V::Text(timestamp(s)?),

        (ty, value) => return Err(format!("{value:?} does not fit {ty:?}")),
    })
}

/// Whether `YYYY-MM-DD` is a day that exists. Leap seconds are not accepted
/// either, since the databases do not agree on them.
fn real_date(date: &str) -> bool {
    let number = |s: &str| s.parse::<u32>().unwrap_or(0);
    let mut parts = date.split('-').map(number);
    let (Some(year), Some(month), Some(day)) = (parts.next(), parts.next(), parts.next()) else {
        return false;
    };
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };
    year >= 1 && (1..=days).contains(&day)
}

/// `YYYY-MM-DD HH:MM:SS[.fff]`, from the forms described on [`ColumnType::Timestamp`].
fn timestamp(text: &str) -> Result<String, String> {
    let bad =
        || format!("{text:?} is not a timestamp (a trailing Z is fine, other offsets are not)");
    let text = text.trim();
    let text = text.strip_suffix('Z').unwrap_or(text);
    let digits = |s: &str, n: usize| s.len() == n && s.bytes().all(|b| b.is_ascii_digit());

    let (date, time) = match text.split_once(['T', ' ']) {
        Some((date, time)) => (date, time),
        None => (text, "00:00:00"),
    };
    let mut d = date.split('-');
    let date_ok = matches!(
        (d.next(), d.next(), d.next(), d.next()),
        (Some(y), Some(m), Some(day), None) if digits(y, 4) && digits(m, 2) && digits(day, 2)
    );
    let date_ok = date_ok && real_date(date);
    let (clock, fraction) = match time.split_once('.') {
        Some((clock, fraction)) => (clock, Some(fraction)),
        None => (time, None),
    };
    let mut parts: Vec<&str> = clock.split(':').collect();
    if parts.len() == 2 {
        parts.push("00");
    }
    let time_ok = parts.len() == 3
        && parts.iter().all(|p| digits(p, 2))
        && parts[0] < "24"
        && parts[1] < "60"
        && parts[2] < "60"
        && fraction.is_none_or(|f| !f.is_empty() && f.bytes().all(|b| b.is_ascii_digit()));
    if !date_ok || !time_ok || d.next().is_some() {
        return Err(bad());
    }
    let fraction = fraction.map(|f| format!(".{f}")).unwrap_or_default();
    Ok(format!("{date} {}{fraction}", parts.join(":")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ColumnType as T;
    use Value::*;

    fn schema() -> ViewSchema {
        ViewSchema {
            name: "v".into(),
            columns: vec![
                Column {
                    name: "id".into(),
                    ty: T::Text,
                },
                Column {
                    name: "n".into(),
                    ty: T::Integer,
                },
            ],
            key: vec!["id".into()],
        }
    }

    fn row(id: &str, n: i64) -> Vec<Value> {
        vec![Text(id.into()), Integer(n)]
    }

    #[test]
    fn deletes_come_from_every_change_and_inserts_keep_the_last_per_key() {
        let changes = [
            Change::Delete(row("a", 1)),
            Change::Insert(row("a", 2)),
            Change::Insert(row("b", 1)),
            Change::Insert(row("b", 2)),
            Change::Delete(row("c", 1)),
        ];
        let plan = plan(&schema(), &changes).unwrap();
        assert_eq!(
            plan.deletes,
            [
                vec![Text("a".into())],
                vec![Text("b".into())],
                vec![Text("c".into())]
            ]
        );
        assert_eq!(plan.inserts, [row("a", 2), row("b", 2)]);
    }

    #[test]
    fn null_keys_are_one_key() {
        let null = |n| vec![Null, Integer(n)];
        let changes = [Change::Insert(null(1)), Change::Insert(null(2))];
        let plan = plan(&schema(), &changes).unwrap();
        assert_eq!(plan.deletes, [vec![Null]]);
        assert_eq!(plan.inserts, [null(2)]);
    }

    #[test]
    fn values_are_converted_or_refused() {
        let s = schema();
        assert_eq!(
            s.coerce_row(&[Integer(7), Text(" 42 ".into())]).unwrap(),
            [Text("7".into()), Integer(42)]
        );
        assert_eq!(coerce(T::Integer, &Real(3.0)).unwrap(), Integer(3));
        assert!(coerce(T::Integer, &Real(3.5)).is_err());
        assert!(coerce(T::Integer, &Text("many".into())).is_err());
        assert!(coerce(T::Real, &Real(f64::NAN)).is_err());
        assert_eq!(coerce(T::Boolean, &Integer(1)).unwrap(), Boolean(true));
        assert!(coerce(T::Boolean, &Integer(2)).is_err());
        assert!(s.coerce_row(&[Null]).is_err());
    }

    #[test]
    fn timestamps_are_normalised() {
        let ok = |s: &str| match coerce(T::Timestamp, &Text(s.into())).unwrap() {
            Text(t) => t,
            other => panic!("{other:?}"),
        };
        assert_eq!(ok("2026-01-10"), "2026-01-10 00:00:00");
        assert_eq!(ok("2024-02-29"), "2024-02-29 00:00:00");
        assert_eq!(ok("2000-02-29"), "2000-02-29 00:00:00");
        assert!(coerce(T::Timestamp, &Text("1900-02-29".into())).is_err());
        assert_eq!(ok("2026-01-10T08:30"), "2026-01-10 08:30:00");
        assert_eq!(ok("2026-01-10T08:30:15.250Z"), "2026-01-10 08:30:15.250");
        for bad in [
            "2026-01-10T08:30:00+03:00",
            "10/01/2026",
            "2026-1-10",
            "2026-01-10 25:00",
            "2026-02-31",
            "2026-13-45",
            "2026-00-10",
            "2026-04-31",
            "2025-02-29",
            "0000-01-01",
            "2026-01-01 23:59:60",
            "",
        ] {
            assert!(coerce(T::Timestamp, &Text(bad.into())).is_err(), "{bad}");
        }
    }

    #[test]
    fn type_names_are_read() {
        assert_eq!(ColumnType::parse("TIMESTAMP"), Some(T::Timestamp));
        assert_eq!(ColumnType::parse("text"), Some(T::Text));
        assert_eq!(ColumnType::parse("varchar"), None);
    }

    #[test]
    fn schemas_are_validated() {
        let mut s = schema();
        assert!(s.validate().is_ok());
        s.key = vec!["nope".into()];
        assert!(s.validate().is_err());
        s.key = vec![];
        assert!(s.validate().is_err());
    }
}
