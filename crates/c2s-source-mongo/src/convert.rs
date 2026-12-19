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

/// The same as [`json`] for a value that is not needed again, so that its
/// strings and keys move into the result and are not copied.
pub fn into_json(value: Bson) -> Value {
    match value {
        Bson::String(s) => Value::String(s),
        Bson::Array(items) => Value::Array(items.into_iter().map(into_json).collect()),
        Bson::Document(doc) => Value::Object(into_object(doc)),
        other => json(&other),
    }
}

pub fn into_object(doc: Document) -> Map<String, Value> {
    doc.into_iter().map(|(k, v)| (k, into_json(v))).collect()
}

pub fn object(doc: &Document) -> Map<String, Value> {
    doc.iter().map(|(k, v)| (k.clone(), json(v))).collect()
}

/// The id a document is kept under: the text itself for a string, the hex
/// for an object id, and extended JSON for anything else. A double with no
/// fraction reads as the integer, since MongoDB counts 7 and 7.0 as one id.
pub fn id_text(id: &Bson) -> String {
    match (id, json(id)) {
        (Bson::Double(d), _) if d.fract() == 0.0 && d.abs() < 9_007_199_254_740_992.0 => {
            format!("{}", *d as i64)
        }
        (_, Value::String(s)) => s,
        (_, Value::Number(n)) => n.to_string(),
        _ => id.clone().into_canonical_extjson().to_string(),
    }
}

/// What kind of id this is, for telling ids that would read alike apart.
fn id_kind(id: &Bson) -> &'static str {
    match id {
        Bson::String(_) => "string",
        Bson::ObjectId(_) => "object id",
        Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_) => "number",
        _ => "other",
    }
}

/// Remembers the kind of the first id seen. Ids are kept as text, so the
/// string "7" and the number 7, or an object id and a string of its hex,
/// would be one document. A collection that mixes them is refused.
#[derive(Default)]
pub struct IdKinds(std::sync::Mutex<Option<&'static str>>);

impl IdKinds {
    /// Whether `id` can be one that was stored: true if it is of the kind
    /// learned, or none is known yet. It learns nothing.
    pub fn agrees(&self, id: &Bson) -> bool {
        self.0
            .lock()
            .unwrap()
            .is_none_or(|kind| kind == id_kind(id))
    }

    pub fn check(&self, id: &Bson) -> Result<(), String> {
        let kind = id_kind(id);
        let mut first = self.0.lock().unwrap();
        match *first {
            None => *first = Some(kind),
            Some(seen) if seen != kind => {
                return Err(format!(
                    "the collection has ids of more than one kind ({seen} and {kind}), \
                     which would be read as the same document. Only a collection whose \
                     ids are all of one kind can be followed"
                ))
            }
            Some(_) => {}
        }
        Ok(())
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
    fn a_document_that_is_moved_gives_what_one_that_is_borrowed_does() {
        let doc = doc! {
            "s": "text", "n": 7_i32, "id": ObjectId::new(), "when": DateTime::now(),
            "list": ["a", { "b": "c" }, 1.5], "inner": { "d": "e", "deep": { "f": [true] } },
        };
        assert_eq!(into_object(doc.clone()), object(&doc));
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
        assert_eq!(id_text(&Bson::Int64(7)), "7");
        assert_eq!(id_text(&Bson::Double(7.0)), "7");
        assert_eq!(id_text(&Bson::Double(7.5)), "7.5");
    }

    #[test]
    fn ids_of_two_kinds_are_refused() {
        let kinds = IdKinds::default();
        assert!(kinds.check(&Bson::Int32(7)).is_ok());
        assert!(kinds.check(&Bson::Int64(8)).is_ok());
        assert!(kinds.check(&Bson::Double(9.0)).is_ok());
        let error = kinds.check(&Bson::String("7".into())).unwrap_err();
        assert!(error.contains("number and string"), "{error}");
        let kinds = IdKinds::default();
        let oid = ObjectId::parse_str("507f1f77bcf86cd799439011").unwrap();
        assert!(kinds.check(&Bson::ObjectId(oid)).is_ok());
        assert!(kinds.check(&Bson::String(oid.to_hex())).is_err());
    }

    #[test]
    fn other_ids_are_extended_json() {
        assert_eq!(
            id_text(&Bson::Document(doc! {"k": 1})),
            r#"{"k":{"$numberInt":"1"}}"#
        );
    }
}
