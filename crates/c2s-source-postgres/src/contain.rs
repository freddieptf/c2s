//! JSON containment, as `jsonb @>` decides it. The selector of a Postgres
//! feed is a document that every wanted document contains.

use serde_json::Value;

/// Whether `doc` contains `wanted`: every key of an object in `wanted` is in
/// the object of `doc`, with a value that contains it; every element of an
/// array is contained by some element of the other array; anything else is
/// equal.
pub fn contains(doc: &Value, wanted: &Value) -> bool {
    match (doc, wanted) {
        (Value::Object(have), Value::Object(want)) => want
            .iter()
            .all(|(key, inner)| have.get(key).is_some_and(|found| contains(found, inner))),
        (Value::Array(have), Value::Array(want)) => want
            .iter()
            .all(|inner| have.iter().any(|found| contains(found, inner))),
        (Value::Number(a), Value::Number(b)) => a.as_f64() == b.as_f64(),
        (a, b) => a == b,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn an_empty_filter_matches_every_object() {
        assert!(contains(&json!({"a": 1}), &json!({})));
        assert!(contains(&json!({}), &json!({})));
    }

    #[test]
    fn objects_are_matched_by_the_keys_the_filter_has() {
        let doc = json!({"kind": "order", "n": 2, "inner": {"x": 1, "y": 2}});
        assert!(contains(&doc, &json!({"kind": "order"})));
        assert!(contains(&doc, &json!({"inner": {"y": 2}})));
        assert!(!contains(&doc, &json!({"kind": "item"})));
        assert!(!contains(&doc, &json!({"missing": null})));
        assert!(!contains(&doc, &json!({"inner": {"z": 1}})));
    }

    #[test]
    fn arrays_hold_what_the_filter_lists_in_any_order() {
        let doc = json!({"tags": ["a", "b", "c"], "rows": [{"k": 1, "v": 2}]});
        assert!(contains(&doc, &json!({"tags": ["c", "a"]})));
        assert!(!contains(&doc, &json!({"tags": ["d"]})));
        assert!(contains(&doc, &json!({"rows": [{"k": 1}]})));
    }

    #[test]
    fn a_number_is_the_same_whichever_way_it_is_written() {
        assert!(contains(&json!({"n": 1}), &json!({"n": 1.0})));
        assert!(!contains(&json!({"n": 1}), &json!({"n": "1"})));
    }
}
