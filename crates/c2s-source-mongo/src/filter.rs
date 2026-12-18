//! The `selector` of a MongoDB feed is a query filter, such as
//! `{"type": "order", "total": {"$gt": 10}}`. Reading the collection uses it
//! as it is. The change stream has to apply it to `fullDocument` instead.

use serde_json::{Map, Value};

/// The filter as a stage that keeps the changes it matches. Changes that carry
/// no document (deletions, and a collection being dropped) always pass, since a
/// deleted document cannot be tested.
pub fn for_stream(filter: &Value) -> Result<Value, String> {
    let wanted = prefixed(filter)?;
    Ok(serde_json::json!({
        "$or": [
            { "operationType": { "$nin": ["insert", "update", "replace"] } },
            wanted,
        ]
    }))
}

/// Puts `fullDocument.` in front of each field the filter names. Only the
/// logical operators are looked into: for the others, what is under them
/// belongs to the field.
fn prefixed(filter: &Value) -> Result<Value, String> {
    let object = filter
        .as_object()
        .ok_or("a selector must be a JSON object")?;
    let mut out = Map::new();
    for (key, value) in object {
        match key.as_str() {
            "$and" | "$or" | "$nor" => {
                let parts = value
                    .as_array()
                    .ok_or_else(|| format!("{key} must be a list"))?;
                let parts = parts.iter().map(prefixed).collect::<Result<_, _>>()?;
                out.insert(key.clone(), Value::Array(parts));
            }
            other if other.starts_with('$') => {
                return Err(format!(
                    "the operator {other} cannot be used at the top of a selector"
                ));
            }
            _ => {
                out.insert(format!("fullDocument.{key}"), value.clone());
            }
        }
    }
    Ok(Value::Object(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn fields_are_looked_up_in_the_full_document() {
        let got = prefixed(&json!({"type": "order", "total": {"$gt": 10}})).unwrap();
        assert_eq!(
            got,
            json!({"fullDocument.type": "order", "fullDocument.total": {"$gt": 10}})
        );
    }

    #[test]
    fn logical_operators_are_followed() {
        let got =
            prefixed(&json!({"$or": [{"a": 1}, {"$and": [{"b": 2}, {"c": {"$exists": true}}]}]}))
                .unwrap();
        assert_eq!(
            got,
            json!({"$or": [{"fullDocument.a": 1}, {"$and": [{"fullDocument.b": 2}, {"fullDocument.c": {"$exists": true}}]}]})
        );
    }

    #[test]
    fn other_top_level_operators_are_refused() {
        assert!(prefixed(&json!({"$expr": {"$gt": ["$a", 1]}})).is_err());
        assert!(prefixed(&json!([1])).is_err());
    }

    #[test]
    fn deletions_always_pass() {
        let stage = for_stream(&json!({})).unwrap();
        assert_eq!(
            stage["$or"][0],
            json!({"operationType": {"$nin": ["insert", "update", "replace"]}})
        );
    }
}
