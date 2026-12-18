//! Turns BSON values into the JSON the engine reads fields from.
//!
//! Values that JSON has no type for become what a view can use: an object id
//! is its hex string, a date is an RFC 3339 string, a decimal is its text.
//! What is left (timestamps, regular expressions, ...) keeps its extended
//! JSON form.

use mongodb::bson::spec::BinarySubtype;
use mongodb::bson::{Bson, Document};
use serde_json::{Map, Number, Value};

pub fn json(value: &Bson) -> Value {
    match value {
        Bson::Null => Value::Null,
        Bson::Boolean(b) => Value::Bool(*b),
        Bson::String(s) => Value::String(s.clone()),
        Bson::Int32(n) => Value::from(*n),
        Bson::Int64(n) => Value::from(*n),
        Bson::Double(f) => {
            Number::from_f64(*f).map_or_else(|| Value::String(f.to_string()), Value::Number)
        }
        Bson::ObjectId(id) => Value::String(id.to_hex()),
        Bson::DateTime(date) => date
            .try_to_rfc3339_string()
            .map_or_else(|_| Value::from(date.timestamp_millis()), Value::String),
        Bson::Decimal128(number) => Value::String(number.to_string()),
        Bson::Array(items) => Value::Array(items.iter().map(json).collect()),
        Bson::Document(doc) => Value::Object(object(doc)),
        Bson::Binary(bytes) if bytes.subtype == BinarySubtype::Uuid => bytes.to_uuid().map_or_else(
            |_| value.clone().into_relaxed_extjson(),
            |u| Value::String(u.to_string()),
        ),
        other => other.clone().into_relaxed_extjson(),
    }
}

pub fn object(doc: &Document) -> Map<String, Value> {
    doc.iter().map(|(k, v)| (k.clone(), json(v))).collect()
}

/// The id a document is kept under: the text itself for a string, the hex
/// for an object id, and extended JSON for anything else.
pub fn id_text(id: &Bson) -> String {
    match json(id) {
        Value::String(s) => s,
        Value::Number(n) => n.to_string(),
        _ => id.clone().into_canonical_extjson().to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mongodb::bson::{doc, oid::ObjectId, DateTime};

    #[test]
    fn plain_values_stay_as_they_are() {
        let doc = doc! { "a": 1_i32, "b": 2_i64, "c": 1.5, "d": "x", "e": true, "f": Bson::Null, "g": [1, 2], "h": { "i": 3 } };
        let want = serde_json::json!({"a": 1, "b": 2, "c": 1.5, "d": "x", "e": true, "f": null, "g": [1, 2], "h": {"i": 3}});
        assert_eq!(Value::Object(object(&doc)), want);
    }

    #[test]
    fn ids_dates_and_decimals_become_strings() {
        let id = ObjectId::parse_str("507f1f77bcf86cd799439011").unwrap();
        assert_eq!(json(&Bson::ObjectId(id)), "507f1f77bcf86cd799439011");
        let date = DateTime::parse_rfc3339_str("2024-05-06T07:08:09.123Z").unwrap();
        assert_eq!(json(&Bson::DateTime(date)), "2024-05-06T07:08:09.123Z");
        let number: mongodb::bson::Decimal128 = "12.50".parse().unwrap();
        assert_eq!(json(&Bson::Decimal128(number)), "12.50");
    }

    #[test]
    fn a_number_that_json_cannot_hold_becomes_text() {
        assert_eq!(json(&Bson::Double(f64::NAN)), "NaN");
    }

    #[test]
    fn ids_are_kept_as_text() {
        let id = ObjectId::parse_str("507f1f77bcf86cd799439011").unwrap();
        assert_eq!(id_text(&Bson::ObjectId(id)), "507f1f77bcf86cd799439011");
        assert_eq!(id_text(&Bson::String("a-1".into())), "a-1");
        assert_eq!(id_text(&Bson::Int32(7)), "7");
        assert_eq!(
            id_text(&Bson::Document(doc! {"k": 1})),
            r#"{"k":{"$numberInt":"1"}}"#
        );
    }
}
