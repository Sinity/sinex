use super::*;
use serde_json::json;

const ICS: &str = "BEGIN:VEVENT\r\nDTSTART;TZID=Europe/Warsaw:20110128T150000\r\nDTEND;TZID=Europe/Warsaw:20110128T160000\r\nRRULE:FREQ=WEEKLY;COUNT=100;BYDAY=SU,FR\r\nDTSTAMP:20260508T144252Z\r\nUID:a1@google.com\r\nATTENDEE;CUTYPE=INDIVIDUAL;CN=\"A, B\";X-NUM-GUE\r\n STS=0:mailto:a@example.org\r\nCREATED:00010101T000000Z\r\nDESCRIPTION:line one\\nline\\, two\r\nLAST-MODIFIED:20221220T050634Z\r\nSEQUENCE:2\r\nSTATUS:CONFIRMED\r\nSUMMARY:Reading\r\nX-GOOGLE-CONFERENCE:https://meet.example\r\nBEGIN:VALARM\r\nACTION:DISPLAY\r\nEND:VALARM\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n";

fn read(ics: &str) -> CalendarEvent {
    let ev = <VEvent as RecordShape>::decode(ics.as_bytes()).unwrap();
    let manifest =
        sinex_model::Manifest::from_json(json!({"path": "Takeout/Calendar/me@example.org.ics"}));
    let ctx = RecordContext {
        manifest: &manifest,
        member: None,
    };
    let parser = CalendarParser {
        zone: jiff::tz::TimeZone::UTC,
    };
    parser.parse(&ev, &ctx).unwrap().remove(0)
}

#[devkit::test]
fn reads_a_recurring_zoned_event() {
    let e = read(ICS);
    assert_eq!(e.calendar, "me@example.org");
    assert_eq!(e.uid, "a1@google.com");
    assert_eq!(e.zone, "Europe/Warsaw");
    assert_eq!(
        e.start,
        Timestamp::from_unix_secs(1_296_223_200).ok(),
        "15:00 CET is 14:00 UTC"
    );
    assert_eq!(
        e.end.unwrap().unix_ns() - e.start.unwrap().unix_ns(),
        3_600_000_000_000
    );
    assert_eq!(
        e.rrule.as_deref(),
        Some("FREQ=WEEKLY;COUNT=100;BYDAY=SU,FR")
    );
    assert_eq!(e.description.as_deref(), Some("line one\nline, two"));
    assert_eq!(e.attendees, vec!["mailto:a@example.org"]);
    assert_eq!(e.created_at, None, "year 1 is Google's placeholder");
    assert!(e.extra.contains_key("X-GOOGLE-CONFERENCE"));
    assert!(
        !e.extra.contains_key("ACTION"),
        "the alarm is not the event's own"
    );
    assert!(!e.extra.contains_key("DTSTAMP"));
}

#[devkit::test]
fn whole_days_floating_times_durations_and_cancellations() {
    let ics = "BEGIN:VEVENT\nUID:d\nDTSTART;VALUE=DATE:20240301\nDURATION:P1D\nSTATUS:CANCELLED\nLAST-MODIFIED:20240302T000000Z\nEND:VEVENT\n";
    let e = read(ics);
    assert!(e.all_day);
    assert_eq!(e.zone, "date");
    assert_eq!(
        e.end.unwrap().unix_ns() - e.start.unwrap().unix_ns(),
        86_400_000_000_000
    );
    assert!(e.cancelled);
    assert_eq!(
        e.cancelled_at, None,
        "the export gives no cancellation time"
    );
    assert!(e.last_modified.is_some());
    assert_eq!(
        sinex_model::EventPayload::evaluate(&e, sinex_model::Class::Open)
            .unwrap()
            .record_state,
        sinex_model::RecordState::Removed
    );
    // Cancelled without LAST-MODIFIED: still removed, and no time is made up.
    let undated =
        read("BEGIN:VEVENT\nUID:c\nDTSTART:20240301T090000\nSTATUS:CANCELLED\nEND:VEVENT\n");
    assert!(undated.cancelled);
    assert_eq!((undated.cancelled_at, undated.last_modified), (None, None));
    assert_eq!(
        sinex_model::EventPayload::evaluate(&undated, sinex_model::Class::Open)
            .unwrap()
            .record_state,
        sinex_model::RecordState::Removed
    );
    let floating = read("BEGIN:VEVENT\nUID:f\nDTSTART:20240301T090000\nEND:VEVENT\n");
    assert_eq!(floating.zone, "floating");
}

#[devkit::test]
fn the_export_stamp_does_not_revise_an_event() {
    let later = ICS.replace("DTSTAMP:20260508T144252Z", "DTSTAMP:20270101T000000Z");
    let hash = |raw: &str| {
        VEvent::decode(raw.as_bytes())
            .unwrap()
            .revision(blake3::hash(raw.as_bytes()), &[])
    };
    assert_eq!(hash(ICS), hash(&later));
    let framed =
        "BEGIN:VEVENT\r\nUID:u\r\nDTSTAMP:ignored\r\nSUMMARY:one\r\n two\r\nEND:VEVENT\r\n";
    assert_eq!(
        hash(framed),
        blake3::hash(b"BEGIN:VEVENT\nUID:u\nSUMMARY:onetwo\nEND:VEVENT\n\n")
    );
}

#[devkit::test]
fn frames_one_record_per_event() {
    let doc = format!(
        "BEGIN:VCALENDAR\nX-WR-CALNAME:Me\n{ICS}{}",
        ICS.replace("a1@", "a2@")
    );
    let (records, _) = frame(doc.as_bytes());
    assert_eq!(records.len(), 2);
}

fn read_in(ics: &str, zone: &str) -> CalendarEvent {
    let ev = <VEvent as RecordShape>::decode(ics.as_bytes()).unwrap();
    let parser = CalendarParser {
        zone: jiff::tz::TimeZone::get(zone).unwrap(),
    };
    parser
        .parse(&ev, &sinex_source_core::RecordContext::none())
        .unwrap()
        .remove(0)
}

fn at(text: &str) -> Timestamp {
    let t: jiff::Timestamp = text.parse().unwrap();
    Timestamp::from_unix_ns(t.as_nanosecond()).unwrap()
}

#[devkit::test]
fn exceptions_are_read_in_their_own_zone() {
    let ics = "BEGIN:VEVENT\nUID:s\nDTSTART;TZID=Europe/Warsaw:20240301T090000\nRRULE:FREQ=DAILY;COUNT=10\nEXDATE;TZID=Europe/Warsaw:20240303T090000,20240305T090000\nEXDATE:20240307T080000Z\nRDATE;VALUE=DATE:20240320\nRDATE:20240321T120000Z/PT1H\nEND:VEVENT\n";
    let e = read_in(ics, "America/New_York");
    assert_eq!(
        e.excluded_starts,
        vec![
            at("2024-03-03T08:00:00Z"),
            at("2024-03-05T08:00:00Z"),
            at("2024-03-07T08:00:00Z")
        ]
    );
    assert_eq!(
        e.exdates,
        vec!["20240303T090000,20240305T090000", "20240307T080000Z"],
        "the values stay as written"
    );
    assert_eq!(
        e.added_starts,
        vec![at("2024-03-20T04:00:00Z"), at("2024-03-21T12:00:00Z")],
        "a date is read in the configured zone; a period counts by its start"
    );
    assert_eq!(e.local_zone.as_deref(), Some("America/New_York"));
}

#[devkit::test]
fn a_changed_instance_names_the_start_it_replaces() {
    let ics = "BEGIN:VEVENT\nUID:s\nRECURRENCE-ID;TZID=Europe/Warsaw:20240331T090000\nDTSTART;TZID=Europe/Warsaw:20240331T113000\nDTEND;TZID=Europe/Warsaw:20240331T123000\nSUMMARY:Moved\nEND:VEVENT\n";
    let e = read_in(ics, "UTC");
    assert_eq!(e.recurrence_id.as_deref(), Some("20240331T090000"));
    // 31 March 2024 is the spring change: 09:00 is already summer time.
    assert_eq!(e.recurrence_start, Some(at("2024-03-31T07:00:00Z")));
    assert_eq!(e.start, Some(at("2024-03-31T09:30:00Z")));
}

#[devkit::test]
fn a_time_in_the_spring_gap_moves_forward() {
    let e = read_in(
        "BEGIN:VEVENT\nUID:g\nDTSTART;TZID=Europe/Warsaw:20240331T023000\nEND:VEVENT\n",
        "UTC",
    );
    assert_eq!(e.start, Some(at("2024-03-31T01:30:00Z")));
}

#[devkit::test]
fn an_unknown_zone_is_a_record_failure() {
    let ev = <VEvent as RecordShape>::decode(
        b"BEGIN:VEVENT\nUID:z\nDTSTART;TZID=Nowhere/Else:20240301T090000\nEND:VEVENT\n",
    )
    .unwrap();
    let parser = CalendarParser {
        zone: jiff::tz::TimeZone::UTC,
    };
    let error = parser
        .parse(&ev, &sinex_source_core::RecordContext::none())
        .unwrap_err();
    assert!(error.to_string().contains("unknown TZID"), "{error}");
}

fn ends(start: &str, rest: &str) -> (Timestamp, Timestamp) {
    let e = read(&format!(
        "BEGIN:VEVENT\nUID:d\nDTSTART;TZID=Europe/Warsaw:{start}\n{rest}\nEND:VEVENT\n"
    ));
    (e.start.unwrap(), e.end.unwrap())
}

/// RFC 5545, 3.3.6: a duration's days and weeks are calendar days in the
/// start's zone; its hours are elapsed time. Warsaw moved its clocks forward
/// on 2025-03-30 and back on 2025-10-26.
#[devkit::test]
fn day_durations_keep_the_clock_time_and_hour_durations_the_elapsed_time() {
    let hour = 3_600_000_000_000_i128;
    let at = |text: &str| crate::sources::fields::rfc3339(text).unwrap();
    // Noon the day before the clocks go forward: the next noon is 23 hours on.
    let (start, end) = ends("20250329T120000", "DURATION:P1D");
    assert_eq!(start, at("2025-03-29T11:00:00Z"));
    assert_eq!(end, at("2025-03-30T10:00:00Z"));
    assert_eq!(
        end,
        ends(
            "20250329T120000",
            "DTEND;TZID=Europe/Warsaw:20250330T120000"
        )
        .1
    );
    // Noon the day before the clocks go back: the next noon is 25 hours on.
    let (start, end) = ends("20251025T120000", "DURATION:P1D");
    assert_eq!(start, at("2025-10-25T10:00:00Z"));
    assert_eq!(end, at("2025-10-26T11:00:00Z"));
    assert_eq!(
        end,
        ends(
            "20251025T120000",
            "DTEND;TZID=Europe/Warsaw:20251026T120000"
        )
        .1
    );
    // Twenty-four hours stay twenty-four hours, ending at 13:00 local.
    let (start, end) = ends("20250329T120000", "DURATION:PT24H");
    assert_eq!(end.unix_ns() - start.unix_ns(), 24 * hour);
    assert_eq!(
        end,
        ends(
            "20250329T120000",
            "DTEND;TZID=Europe/Warsaw:20250330T130000"
        )
        .1
    );
    // A week is seven calendar days; the time part is added after them.
    let (start, end) = ends("20250324T120000", "DURATION:P1WT1H");
    assert_eq!(end.unix_ns() - start.unix_ns(), (7 * 24 - 1 + 1) * hour);
    assert_eq!(end, at("2025-03-31T11:00:00Z"));
}
