//! What a source whose definition changed needs, worked out from the
//! definition that was stored when its table was built.
//!
//! Documents are not kept, so a change is made good by reading the feed again
//! from the start. Every document then goes through the same steps as a new
//! one: the stored row and the new row are compared, and only the difference
//! reaches the views. Rows that did not change cost nothing, rows that did
//! are corrected, and views follow without being rebuilt.

use crate::config::{Field, Source};
use serde_json::Value;

#[derive(Debug, Default)]
pub struct Plan {
    /// Fields the table does not have yet.
    pub add: Vec<Field>,
    /// Whether the rows already stored are out of date, so that the feeds
    /// that filled them have to be read again.
    pub reprocess: bool,
    /// The source was filled by one feed and now is by several, which needs
    /// a `feed` column in its table.
    pub share: bool,
    /// Fields the table has that the source no longer does.
    pub gone: Vec<String>,
    /// Fields that have another type now. They are among `add`: the column
    /// is made again with the new type and filled by reading the feeds again.
    pub retyped: Vec<String>,
    /// The fields the stored table has.
    pub stored: Vec<String>,
}

fn text(value: &Value) -> Option<&str> {
    value.as_str()
}

/// Compares the stored definition with the source as configured now.
pub fn plan(stored: &str, source: &Source) -> Result<Plan, String> {
    let old: Value = serde_json::from_str(stored).map_err(|e| format!("unreadable: {e}"))?;
    let old_fields: Vec<(&str, &str, &str)> = old["fields"]
        .as_array()
        .ok_or("unreadable: no fields")?
        .iter()
        .filter_map(|f| Some((text(&f[0])?, text(&f[1])?, text(&f[2])?)))
        .collect();
    let old_feeds = old["feeds"].as_array();

    // The `feed` column comes with sharing, which is dealt with below.
    let counted = |name: &str| !(source.shared() && name == "feed");
    let mut plan = Plan {
        stored: old_fields
            .iter()
            .map(|(name, ..)| name.to_string())
            .collect(),
        ..Plan::default()
    };
    for field in source.fields.iter().filter(|f| counted(&f.name)) {
        match old_fields.iter().find(|(name, ..)| *name == field.name) {
            Some((_, _, ty)) if *ty != format!("{:?}", field.ty) => {
                plan.retyped.push(field.name.clone());
                plan.add.push(field.clone());
                plan.reprocess = true;
            }
            Some((_, expr, _)) => plan.reprocess |= *expr != field.expr,
            None => {
                plan.add.push(field.clone());
                plan.reprocess = true;
            }
        }
    }
    // A field that went away is dropped from the table. The rows keep all
    // their other values, so nothing has to be read again for it.
    let kept = |name: &str| source.fields.iter().any(|f| f.name == name);
    plan.gone = old_fields
        .iter()
        .map(|(name, ..)| name.to_string())
        .filter(|name| counted(name) && !kept(name))
        .collect();
    plan.reprocess |= old["where"].as_str() != source.filter.as_deref();

    match (old_feeds, source.shared()) {
        (None, true) => plan.share = true,
        (Some(_), false) => {
            return Err("a source filled by several feeds cannot go back to one".into())
        }
        (Some(old), true) => {
            let gone = old
                .iter()
                .filter_map(text)
                .find(|feed| !source.feeds.iter().any(|f| f == feed));
            if let Some(feed) = gone {
                return Err(format!("feed {feed} cannot be taken out of a source"));
            }
        }
        (None, false) => {}
    }
    Ok(plan)
}

#[cfg(test)]
mod tests {
    use super::*;
    use c2s_core::ColumnType;

    fn field(name: &str, expr: &str, ty: ColumnType) -> Field {
        Field {
            name: name.into(),
            expr: expr.into(),
            ty,
        }
    }

    fn source(fields: Vec<Field>, filter: Option<&str>, feeds: &[&str]) -> Source {
        Source {
            id: "s".into(),
            feeds: feeds.iter().map(|f| f.to_string()).collect(),
            filter: filter.map(String::from),
            fields,
        }
    }

    fn base() -> Source {
        source(
            vec![
                field("id", "doc->>'_id'", ColumnType::Text),
                field("n", "doc->>'n'", ColumnType::Integer),
            ],
            None,
            &["a"],
        )
    }

    #[test]
    fn nothing_changed_needs_nothing() {
        let p = plan(&base().definition(), &base()).unwrap();
        assert!(p.add.is_empty() && !p.reprocess && !p.share);
    }

    #[test]
    fn a_new_field_is_added_and_read_again() {
        let mut changed = base();
        changed
            .fields
            .push(field("m", "doc->>'m'", ColumnType::Real));
        let plan = plan(&base().definition(), &changed).unwrap();
        assert_eq!(plan.add.len(), 1);
        assert!(plan.reprocess && !plan.share);
    }

    #[test]
    fn a_new_expression_or_condition_is_read_again() {
        let mut changed = base();
        changed.fields[1].expr = "doc->>'other'".into();
        assert!(plan(&base().definition(), &changed).unwrap().reprocess);

        let mut changed = base();
        changed.filter = Some("doc->>'type' = 'x'".into());
        let p = plan(&base().definition(), &changed).unwrap();
        assert!(p.reprocess && p.add.is_empty());
    }

    #[test]
    fn a_removed_field_is_dropped_without_reading_again() {
        let mut changed = base();
        changed.fields.pop();
        let plan = plan(&base().definition(), &changed).unwrap();
        assert_eq!(plan.gone, ["n"]);
        assert!(!plan.reprocess && plan.add.is_empty());
    }

    #[test]
    fn a_renamed_field_is_one_dropped_and_one_added() {
        let mut changed = base();
        changed.fields[1].name = "count".into();
        let plan = plan(&base().definition(), &changed).unwrap();
        assert_eq!(plan.gone, ["n"]);
        assert_eq!(plan.add.len(), 1);
        assert!(plan.reprocess);
    }

    #[test]
    fn a_new_type_makes_the_column_again_and_reads_the_feed_again() {
        let mut changed = base();
        changed.fields[1].ty = ColumnType::Text;
        let plan = plan(&base().definition(), &changed).unwrap();
        assert_eq!(plan.retyped, ["n"]);
        assert_eq!(plan.add.len(), 1);
        assert!(plan.reprocess && plan.gone.is_empty());
    }

    #[test]
    fn a_second_feed_shares_the_source() {
        let mut shared = source(vec![field("feed", "", ColumnType::Text)], None, &["a", "b"]);
        shared.fields.extend(base().fields);
        let p = plan(&base().definition(), &shared).unwrap();
        assert!(p.share && !p.reprocess && p.add.is_empty());
        // A feed added to a shared source needs nothing more.
        let mut three = shared.clone();
        three.feeds.push("c".into());
        let p = plan(&shared.definition(), &three).unwrap();
        assert!(p.add.is_empty() && !p.reprocess && !p.share);
        // Taking one away, or going back to one, is refused.
        let mut fewer = shared.clone();
        fewer.feeds.pop();
        assert!(plan(&shared.definition(), &fewer).is_err());
        assert!(plan(&shared.definition(), &base()).is_err());
    }
}
