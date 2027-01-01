use super::*;
use serde_json::json;

fn run(path: &str, rows: &[&[u8]]) -> Vec<SamsungEvent> {
    let manifest = sinex_model::Manifest::from_json(json!({"path": path}));
    let context = RecordContext {
        location: None,
        manifest: &manifest,
        member: None,
    };
    let mut carry = Carry::default();
    let mut out = Vec::new();
    for row in rows {
        let (events, next) = SamsungCloudParser.parse(row, &carry, &context).unwrap();
        out.extend(events);
        carry = next;
    }
    out
}

#[devkit::test]
fn health_tables_become_health_records() {
    let out = run(
        "/x/samsungcloud_gk000066110879_20260329_access/Step Count/Step Count(3).csv",
        &[
            "\u{feff}create_time,time_offset,end_time,count,start_time,datauuid\n".as_bytes(),
            b"2026-03-12 17:23,3600000,2026-03-12 17:24,21,2026-03-12 17:23,e03a\n",
        ],
    );
    let SamsungEvent::Health(h) = &out[0] else {
        panic!()
    };
    assert_eq!((h.category(), h.native_id.as_str()), ("Step Count", "e03a"));
    assert_eq!(h.offset_minutes, Some(60));
    assert_eq!(
        serde_json::to_value(h.values()).unwrap()["count"],
        json!(21)
    );
    assert_eq!(h.start, fields::rfc3339("2026-03-12T17:23:00Z").ok());
}

#[devkit::test]
fn other_tables_keep_every_column_with_json_decoded() {
    let out = run(
        "/x/samsungcloud_gk000066110887_20260329_access/Alarm/Alarm_1.csv",
        &[
            b"ITEM_DATA,TIMESTAMP,VALUE,KEY\n",
            br#""",1682494230881,"""{\""_id\"":\""1\"",\""active\"":\""0\""}""",abc"#,
        ],
    );
    let SamsungEvent::Account(a) = &out[0] else {
        panic!()
    };
    assert_eq!(
        (a.service.as_str(), a.table.as_str(), a.native_id.as_str()),
        ("samsungcloud", "Alarm", "abc")
    );
    assert_eq!(a.values["VALUE"]["active"], json!("0"));
    assert_eq!(a.at, fields::from_unix_ms(1_682_494_230_881).ok());
    assert!(!is_table(Path::new(
        "/x/samsungcloud_gk1/Samsung Pass/Samsung Pass.csv"
    )));
    assert!(is_table(Path::new("/x/SmartThings_gk1/a.csv")));
}

#[devkit::test]
fn health_unknown_columns_and_categories_remain_captured() {
    for category in ["Step Count", "New Health Category"] {
        let path = format!("/x/samsungcloud_gk1/{category}/{category}.csv");
        let out = run(
            &path,
            &[
                b"datauuid,count,new_column\n",
                b"synthetic-id,0042,{\"raw\":true}\n",
            ],
        );
        let SamsungEvent::Health(record) = &out[0] else {
            panic!("not health")
        };
        let wire = serde_json::to_value(record).unwrap();
        assert_eq!(wire["values"]["count"], json!("0042"));
        assert_eq!(wire["values"]["new_column"], json!({"raw":true}));
        if category == "Step Count" {
            assert_eq!(wire["unknown_fields"], json!(["/values/new_column"]));
        } else {
            assert_eq!(wire["untyped"], true);
        }
    }
}

#[devkit::test]
fn malformed_known_health_fields_are_record_failures() {
    let manifest = sinex_model::Manifest::from_json(
        json!({"path":"/x/samsungcloud_gk1/Step Count/Step Count.csv"}),
    );
    let context = RecordContext {
        location: None,
        manifest: &manifest,
        member: None,
    };
    let (_, carry) = SamsungCloudParser
        .parse(&&b"datauuid,count\n"[..], &Carry::default(), &context)
        .unwrap();
    assert!(
        SamsungCloudParser
            .parse(&&b"synthetic-id,[]\n"[..], &carry, &context)
            .is_err()
    );
}

#[devkit::test]
fn nul_cleanup_and_numeric_times_keep_the_previous_normalization() {
    let out = run(
        "/x/samsungcloud_gk1/Step Count/Step Count.csv",
        &[
            b"datauuid,start_time,time_offset,count\n",
            b"synthetic-id,123,3600000,2\0\n",
        ],
    );
    let SamsungEvent::Health(record) = &out[0] else {
        panic!("not health")
    };
    assert!(record.start.is_none());
    assert_eq!(record.offset_minutes, Some(60));
    let wire = serde_json::to_value(record).unwrap();
    assert_eq!(
        wire["values"],
        json!({"datauuid":"synthetic-id","start_time":123,"time_offset":3600000,"count":2,"count__nul_removed":true})
    );
}

#[devkit::test]
fn generic_account_tables_report_untyped_without_changing_values_or_keys() {
    let rows = run(
        "/x/samsungcloud_gk1/Synthetic Table/Synthetic Table.csv",
        &[
            b"KEY,TIMESTAMP,VALUE,padded,number,empty\n",
            b"synthetic-id,1767225600000,[],0042,9007199254740993,\n",
        ],
    );
    let SamsungEvent::Account(account) = &rows[0] else {
        panic!("not account")
    };
    let output = serde_json::to_value(account).unwrap();
    assert_eq!(account.native_id, "synthetic-id");
    assert_eq!(account.at, fields::rfc3339("2026-01-01T00:00:00Z").ok());
    assert_eq!(output["untyped"], true);
    assert_eq!(
        output["values"],
        json!({"KEY":"synthetic-id","TIMESTAMP":1767225600000_i64,"VALUE":[],"padded":"0042","number":9007199254740993_i64})
    );
}

#[devkit::test]
fn unkeyed_account_rows_keep_the_original_row_hash_identity() {
    let data = b"synthetic,[]\n";
    let rows = run(
        "/x/SmartThings_gk1/Synthetic Table/Synthetic Table.csv",
        &[b"label,VALUE\n", data],
    );
    let SamsungEvent::Account(account) = &rows[0] else {
        panic!("not account")
    };
    assert_eq!(
        account.native_id,
        format!("blake3:{}", blake3::hash(data).to_hex())
    );
    assert!(account.at.is_none());
    assert_eq!(serde_json::to_value(account).unwrap()["untyped"], true);
}

#[devkit::test]
fn the_call_log_is_read_as_calls() {
    let header = b"\xef\xbb\xbfITEM_DATA,FILE_LIST,TIMESTAMP,SIZE,VALUE,CREATETIME,KEY\n";
    let missed = br#""",,1755081462183,468,"""{\""_id\"":\""12\"",\""date\"":\""1737110847678\"",\""duration\"":\""0\"",\""number\"":\""+10000000000\"",\""type\"":\""3\"",\""logtype\"":\""100\"",\""name\"":\""Synthetic Person\"",\""is_read\"":\""1\""}""",1755081462183,k1"#;
    let message = br#""",,1755081462183,468,"""{\""_id\"":\""13\"",\""date\"":\""1737110847000\"",\""duration\"":\""0\"",\""number\"":\""\"",\""type\"":\""1\"",\""logtype\"":\""300\"",\""cnap_name\"":\""Service\"",\""m_content\"":\""synthetic text\""}""",1755081462183,k2"#;
    let out = run(
        "/x/samsungcloud_gk000066110887_20260329_access/Call Log/CALLLOGS_1.csv",
        &[header, missed, message],
    );
    let SamsungEvent::Call(call) = &out[0] else {
        panic!("not a call: {out:?}")
    };
    assert_eq!(call.account_key, "k1");
    assert_eq!(call.direction.as_deref(), Some("missed"));
    assert_eq!(call.duration_seconds, Some(0));
    assert_eq!(call.name.as_deref(), Some("Synthetic Person"));
    assert_eq!(call.at, fields::from_unix_ms(1_737_110_847_678).ok());
    assert_eq!(call.extra["is_read"], json!("1"));
    assert!(!call.extra.contains_key("number"));
    let SamsungEvent::Call(text) = &out[1] else {
        panic!("not a call")
    };
    assert_eq!(text.number, None, "an empty number is unknown");
    assert_eq!(text.name.as_deref(), Some("Service"));
    assert_eq!(text.text.as_deref(), Some("synthetic text"));
    assert_eq!(text.log_type, Some(300));
}

#[devkit::test]
fn reminders_are_tasks_identified_by_their_record_id() {
    let out = run(
        "/x/samsungcloud_gk000066110887_20260329_access/Reminder/Reminder(1).csv",
        &[
            "\u{feff}time_create,last_modified_time,item_status,title,record_id,category_id,plainText,alarm_reminde_time,event_status\n".as_bytes(),
            b"1720926006171,1720926007000,2,Check in,9719e057-0000,LOCAL_SPACE,\"Check in\n\",1720926000000,3\n",
        ],
    );
    let SamsungEvent::Task(task) = &out[0] else {
        panic!("a task")
    };
    assert_eq!(task.service, "samsung-reminder");
    assert_eq!(task.task_id, "9719e057-0000");
    assert_eq!(task.list_id, "LOCAL_SPACE");
    assert_eq!(task.title.as_deref(), Some("Check in"));
    assert_eq!(task.notes.as_deref(), Some("Check in"));
    assert_eq!(task.status.as_deref(), Some("2"));
    assert_eq!(
        task.created_at,
        fields::from_unix_ms(1_720_926_006_171).ok()
    );
    assert_eq!(
        task.updated_at,
        fields::from_unix_ms(1_720_926_007_000).ok()
    );
    assert_eq!(task.due.as_deref(), Some("2024-07-14T03:00:00Z"));
    assert_eq!(task.extra["event_status"], json!(3));
    assert_eq!(task.extra.len(), 1);
}

#[devkit::test]
fn malformed_call_fields_fail_instead_of_becoming_unknown() {
    for (field, value) in [
        ("number", json!(42)),
        ("date", json!({})),
        ("duration", json!("bad")),
    ] {
        let row = Map::from_iter([("VALUE".into(), json!({field: value}))]);
        assert!(call("synthetic-id".into(), &row).is_err(), "{field}");
    }
}

#[devkit::test]
fn a_daily_row_written_to_the_minute_starts_at_local_midnight() {
    let out = run(
        "/x/samsungcloud_synthetic_20300101_access/Step Daily/Step Daily(1).csv",
        &[
            b"day_time,time_offset,create_time,count,datauuid\n",
            b"2030-01-02 00:00,7200000,2030-01-02 21:15,4200,d1\n",
        ],
    );
    let SamsungEvent::Health(h) = &out[0] else {
        panic!()
    };
    assert_eq!(h.start, fields::rfc3339("2030-01-01T22:00:00Z").ok());
}
