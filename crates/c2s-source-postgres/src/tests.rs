use super::*;
use serde_json::json;

#[test]
fn a_table_name_is_quoted_with_its_schema() {
    let table = |name: &str| Table {
        name: name.into(),
        id_column: "id".into(),
        doc_column: "doc".into(),
        slot: "s".into(),
    };
    assert_eq!(table("docs").sql_name(), "\"docs\"");
    assert_eq!(table("app.docs").sql_name(), "\"app\".\"docs\"");
    assert_eq!(table("a\"b").sql_name(), "\"a\"\"b\"");
}

#[test]
fn a_document_carries_its_id_and_a_deletion_says_so() {
    let kept = document("a".into(), json!({"n": 1}), "5-pg".into());
    assert_eq!(kept.doc, json!({"n": 1, "_id": "a"}));
    assert!(!kept.deleted);
    let gone = deletion("a".into(), 9);
    assert!(gone.deleted);
    assert_eq!(gone.rev, "9-pg");
    assert_eq!(gone.doc, json!({"_id": "a", "_deleted": true}));
}

#[test]
fn a_changed_id_is_found_from_the_old_key() {
    let cols = Columns { id: 0, doc: 1 };
    let row = |id: &str| vec![Cell::Text(id.into()), Cell::Null];
    assert_eq!(moved(&cols, &row("a"), &row("b")), Some("a".into()));
    assert_eq!(moved(&cols, &row("a"), &row("a")), None);
}

#[test]
fn a_row_without_an_id_is_an_error() {
    let cols = Columns { id: 0, doc: 1 };
    assert!(id_of(&cols, &vec![Cell::Null, Cell::Null]).is_err());
    assert!(id_of(&cols, &vec![]).is_err());
}
