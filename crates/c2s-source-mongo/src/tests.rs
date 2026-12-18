use super::*;

#[test]
fn a_start_time_and_a_token_both_survive_the_round_trip() {
    let at = Position::At((1_700_000_000_u64 << 32) | 5).encode();
    match Position::parse(&at).unwrap() {
        Position::At(n) => assert_eq!(n, (1_700_000_000_u64 << 32) | 5),
        _ => panic!("not a time"),
    }
    let token = r#"{"_data":"8265A1B2C3000000012B022C0100296E5A1004"}"#;
    match Position::parse(token).unwrap() {
        Position::After(t) => assert_eq!(Position::After(t).encode(), token),
        _ => panic!("not a token"),
    }
}

#[test]
fn a_position_of_another_kind_is_refused() {
    assert!(Position::parse("12-abc").is_err());
    assert!(Position::parse("0").is_err());
}

#[test]
fn a_time_splits_into_seconds_and_a_counter() {
    let t = timestamp((7_u64 << 32) | 9);
    assert_eq!((t.time, t.increment), (7, 9));
    assert_eq!(stamp(t), (7_u64 << 32) | 9);
}

#[test]
fn secrets_are_taken_out_of_messages() {
    let password = Secret::new("hunter2");
    let none: Option<&Secret> = None;
    assert_eq!(
        scrub(
            "bad uri mongodb://u:hunter2@h".into(),
            &[Some(&password), none]
        ),
        "bad uri mongodb://u:***@h"
    );
}

#[test]
fn a_document_read_is_a_change_with_its_id_as_text() {
    let id = mongodb::bson::oid::ObjectId::parse_str("507f1f77bcf86cd799439011").unwrap();
    let got = read(doc! { "_id": id, "n": 1 }, &convert::IdKinds::default()).unwrap();
    assert_eq!(got.id, "507f1f77bcf86cd799439011");
    assert_eq!(
        got.doc,
        serde_json::json!({"_id": "507f1f77bcf86cd799439011", "n": 1})
    );
    assert!(!got.deleted);
}
