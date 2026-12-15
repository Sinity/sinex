use super::*;

#[devkit::test]
fn double_encoded_values() {
    let (_, header) = SmsParser
        .parse(
            &&b"\xef\xbb\xbfITEM_DATA,FILE_LIST,TIMESTAMP,SIZE,VALUE,CREATETIME,KEY\n"[..],
            &vec![],
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    let row = br#""",,1659525740863,723,"""{\""_id\"":\""639\"",\""thread_id\"":\""59\"",\""address\"":\""4860\"",\""date\"":\""1659525740863\"",\""type\"":\""1\"",\""body\"":\""Hi\\n\""}""",1,k
"#;
    let (out, _) = SmsParser
        .parse(
            &&row[..],
            &header,
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    let m = &out[0];
    // A phone database row ID, reused across phones, is not the service's ID.
    assert_eq!(m.message_id, None);
    assert_eq!(m.sender, "4860");
    assert_eq!(m.kind.as_deref(), Some("received"));
    assert_eq!(m.text.as_deref(), Some("Hi\n"));
    assert_eq!(m.sent_at, fields::from_unix_ms(1_659_525_740_863).unwrap());
}

fn parse_value(value: &str) -> Result<ConversationMessage, RecordError> {
    let header: Vec<String> = ["ITEM_DATA", "FILE_LIST", "TIMESTAMP", "SIZE", "VALUE"]
        .map(str::to_owned)
        .to_vec();
    let inner = serde_json::to_string(value).unwrap();
    let row = format!(",,1,1,{}\n", fields_csv(&inner));
    SmsParser
        .parse(
            &row.as_bytes(),
            &header,
            &sinex_source_core::RecordContext::none(),
        )
        .map(|(mut out, _)| out.remove(0))
}

/// One CSV cell holding `text`.
fn fields_csv(text: &str) -> String {
    format!("\"{}\"", text.replace('"', "\"\""))
}

#[devkit::test]
fn a_message_without_an_address_keeps_its_thread_and_no_invented_party() {
    let draft = parse_value(
        r#"{"_id":"7","thread_id":"59","date":"1659525740863","type":"3","body":"draft"}"#,
    )
    .unwrap();
    assert_eq!(draft.thread, "sms-thread:59");
    assert!(draft.participants.is_empty());
    assert_eq!(draft.sender, "me");
    assert!(
        parse_value(r#"{"_id":"8","thread_id":"59","date":"1659525740863","type":"1","body":"x"}"#)
            .is_err()
    );
    assert!(parse_value(r#"{"_id":"9","date":"1659525740863","type":"3"}"#).is_err());
    let addressed = parse_value(
        r#"{"_id":"10","thread_id":"59","address":"4860","date":"1659525740863","type":"1"}"#,
    )
    .unwrap();
    assert_eq!(addressed.thread, "sms:4860");
    assert_eq!(addressed.participants, vec!["4860"]);
}
