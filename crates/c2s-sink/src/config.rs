//! The YAML config, and its validation into [`View`] definitions.

use std::collections::HashSet;

use serde::Deserialize;

use crate::{Aggregate, Column, Function, GroupKey, View, ViewKind};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub id: String,
    pub feeds: Vec<Feed>,
    views: Vec<ViewSpec>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Feed {
    pub id: String,
    pub selector: String,
    pub fields: Vec<Column>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ViewSpec {
    name: String,
    from: String,
    // copy views
    key: Option<Vec<String>>,
    fields: Option<Vec<String>>,
    // aggregate views
    group_by: Option<Vec<GroupKey>>,
    aggregates: Option<Vec<AggregateSpec>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AggregateSpec {
    name: String,
    count: Option<String>,
    sum: Option<String>,
    #[serde(rename = "where")]
    filter: Option<String>,
}

impl Config {
    /// Every view, paired with the id of the feed it reads from.
    pub fn views(&self) -> Result<Vec<(String, View)>, String> {
        for feed in &self.feeds {
            identifiers("field", feed.fields.iter().map(|f| &f.name))?;
        }
        identifiers("view", self.views.iter().map(|v| &v.name))?;

        self.views
            .iter()
            .map(|spec| {
                let fail = |reason: &str| format!("view {}: {reason}", spec.name);
                if ["log", "doc", "sequences"].contains(&spec.name.as_str()) {
                    return Err(fail("the name is reserved"));
                }
                let feed = self
                    .feeds
                    .iter()
                    .find(|f| f.id == spec.from)
                    .ok_or_else(|| fail("`from` is not a known feed"))?;
                let kind = spec.kind(&feed.fields).map_err(|e| fail(&e))?;
                let view = View {
                    name: spec.name.clone(),
                    fields: feed.fields.clone(),
                    kind,
                };
                Ok((feed.id.clone(), view))
            })
            .collect()
    }
}

impl ViewSpec {
    fn kind(&self, fields: &[Column]) -> Result<ViewKind, String> {
        match (&self.group_by, &self.aggregates) {
            (None, None) => {
                let known: Vec<String> = fields.iter().map(|f| f.name.clone()).collect();
                let columns = self.fields.clone().unwrap_or_else(|| known.clone());
                identifiers("column", columns.iter())?;
                if let Some(unknown) = columns.iter().find(|c| !known.contains(c)) {
                    return Err(format!("unknown field {unknown}"));
                }
                let key = self.key.clone().unwrap_or_default();
                if key.is_empty() || key.iter().any(|k| !columns.contains(k)) {
                    return Err("`key` must name one or more of the view's columns".into());
                }
                Ok(ViewKind::Copy { columns, key })
            }
            (Some(group_by), Some(aggregates)) => {
                if self.key.is_some() || self.fields.is_some() {
                    return Err("`key` and `fields` do not apply to aggregate views".into());
                }
                if group_by.is_empty() || aggregates.is_empty() {
                    return Err("`group_by` and `aggregates` must not be empty".into());
                }
                let names = group_by.iter().map(|g| &g.name);
                identifiers("column", names.chain(aggregates.iter().map(|a| &a.name)))?;
                let aggregates = aggregates
                    .iter()
                    .map(|a| {
                        let function = match (&a.count, &a.sum) {
                            (Some(expr), None) => Function::Count(expr.clone()),
                            (None, Some(expr)) => Function::Sum(expr.clone()),
                            _ => return Err(format!("{} needs one of `count` or `sum`", a.name)),
                        };
                        Ok(Aggregate {
                            name: a.name.clone(),
                            function,
                            filter: a.filter.clone(),
                        })
                    })
                    .collect::<Result<_, _>>()?;
                Ok(ViewKind::Aggregate {
                    group_by: group_by.clone(),
                    aggregates,
                })
            }
            _ => Err("`group_by` and `aggregates` go together".into()),
        }
    }
}

/// Names are spliced into SQL, and a leading `_` is reserved for the sink.
fn identifiers<'a>(what: &str, names: impl Iterator<Item = &'a String>) -> Result<(), String> {
    let mut seen = HashSet::new();
    for name in names {
        let valid = name.starts_with(|c: char| c.is_ascii_alphabetic())
            && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        if !valid {
            return Err(format!("invalid {what} name {name:?}"));
        }
        if !seen.insert(name.to_ascii_lowercase()) {
            return Err(format!("duplicate {what} name {name:?}"));
        }
    }
    Ok(())
}
