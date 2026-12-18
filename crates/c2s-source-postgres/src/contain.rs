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
        (Value::Number(a), Value::Number(b)) => same_number(a, b),
        (a, b) => a == b,
    }
}

/// Postgres compares jsonb numbers exactly, so whole numbers are compared as
/// whole numbers, and `1` equals `1.0`. Going through `f64` would make
/// 9007199254740993 equal to 9007199254740992.
fn same_number(a: &serde_json::Number, b: &serde_json::Number) -> bool {
    match (whole(a), whole(b)) {
        (Some(x), Some(y)) => x == y,
        _ => a.as_f64() == b.as_f64(),
    }
}

/// The number as an integer, if it is one.
fn whole(n: &serde_json::Number) -> Option<i128> {
    if let Some(i) = n.as_i64() {
        return Some(i128::from(i));
    }
    if let Some(u) = n.as_u64() {
        return Some(i128::from(u));
    }
    let f = n.as_f64()?;
    (f.fract() == 0.0 && f.abs() < 1e30).then_some(f as i128)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn whole_numbers_are_compared_exactly() {
        let big = |n: u64| json!({ "n": n });
        assert!(!contains(
            &big(9_007_199_254_740_993),
            &big(9_007_199_254_740_992)
        ));
        assert!(contains(
            &big(9_007_199_254_740_993),
            &big(9_007_199_254_740_993)
        ));
        assert!(contains(&json!({"n": 1.0}), &json!({"n": 1})));
        assert!(contains(&json!({"n": 1}), &json!({"n": 1.0})));
        assert!(!contains(&json!({"n": 1.5}), &json!({"n": 1})));
        assert!(!contains(&json!({"n": -1}), &json!({"n": u64::MAX})));
        assert!(contains(&json!({"n": 0.1}), &json!({"n": 0.1})));
    }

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
