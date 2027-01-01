use super::*;
use crate::sources::tests::shared_read;
use sinex_model::{EventPayload, Member};

const TRANSACTION: &[u8] = b"2030-01-05=2030-01-06 * Example|sample ; header\n  Assets:Example\n  Expenses:Example  -40.00000000000000000001 TEST ; posting\n\n";

fn driver(path: &str) -> sinex_source_core::drivers::export_archive::ExportArchive {
    let settings = sinex_source_core::Settings {
        host: "example-host".into(),
        ..Default::default()
    };
    let binding = sinex_source_core::Binding::of(&SPEC, std::path::Path::new(path), settings);
    SPEC.framer.archive_driver(&binding, |_| true).unwrap()
}

fn parser() -> HledgerParser {
    HledgerParser {
        host: "example-host".into(),
        journal: "example.journal".into(),
        initial_year: None,
        input_format: "journal".into(),
        included_from: None,
        includes: Default::default(),
    }
}

fn transaction(input: &[u8]) -> TransactionPosted {
    let (mut records, _) = parser()
        .parse(&input, &Carry::default(), &RecordContext::none())
        .unwrap();
    let JournalRecord::Transaction(record) = records.remove(0) else {
        panic!("transaction")
    };
    record
}

#[devkit::test]
fn civil_dates_status_comments_implicit_amounts_and_precision_survive() {
    let event = transaction(TRANSACTION);
    assert_eq!(event.date, "2030-01-05");
    assert_eq!(event.effective_date.as_deref(), Some("2030-01-06"));
    assert_eq!(event.resolved_date.as_deref(), Some("2030-01-05"));
    assert_eq!(event.status.as_deref(), Some("*"));
    assert_eq!(event.description, "Example");
    assert_eq!(event.narration.as_deref(), Some("sample"));
    assert_eq!(event.comment.as_deref(), Some("header"));
    assert_eq!(event.postings[0].amount, None);
    assert_eq!(event.postings[0].currency, None);
    assert_eq!(
        event.postings[1].amount.as_deref(),
        Some("-40.00000000000000000001")
    );
    assert_eq!(event.postings[1].comment.as_deref(), Some("posting"));
    assert_eq!(
        event.evaluate(sinex_model::Class::Open).unwrap().ts_orig.at,
        None
    );
}

#[devkit::test]
fn equal_blocks_are_numbered_across_other_records_and_restart() {
    let (_, carry) = parser()
        .parse(&TRANSACTION, &Carry::default(), &RecordContext::none())
        .unwrap();
    let changed = String::from_utf8(TRANSACTION.to_vec())
        .unwrap()
        .replace("Expenses:Example", "Expenses:Other");
    let (third, carry) = parser()
        .parse(&changed.as_bytes(), &carry, &RecordContext::none())
        .unwrap();
    let saved = serde_json::to_vec(&carry).unwrap();
    let (second, _) = parser()
        .parse(
            &TRANSACTION,
            &serde_json::from_slice(&saved).unwrap(),
            &RecordContext::none(),
        )
        .unwrap();
    let JournalRecord::Transaction(second) = &second[0] else {
        panic!()
    };
    assert_eq!(second.duplicate, 1);
    let JournalRecord::Transaction(third) = &third[0] else {
        panic!()
    };
    assert_ne!(second.block_hash, third.block_hash);
    let member = Member {
        path: "second.journal".into(),
        details: serde_json::from_value(serde_json::json!({"member_index":1,"member_duplicate":0}))
            .unwrap(),
        ..Default::default()
    };
    let context = RecordContext {
        location: None,
        manifest: RecordContext::none().manifest,
        member: Some(&member),
    };
    let (fourth, _) = parser().parse(&TRANSACTION, &carry, &context).unwrap();
    let JournalRecord::Transaction(fourth) = &fourth[0] else {
        panic!()
    };
    assert_eq!(fourth.duplicate, 0);
    assert_eq!(fourth.member.as_deref(), Some("second.journal"));
}

#[devkit::test]
fn comments_directives_and_rules_are_records_and_keep_their_bytes() {
    for input in [
        "; example\n",
        "  ; example\n\t# another comment\n",
        "# comment\n",
        "comment\nfree text\n\nend comment\n",
        "account Assets:Example\n  type: A\n",
        "commodity 1,000.00 TEST\n",
        "P 2030/1/2 TEST 2 OTHER\n",
        "D 1.00 TEST\n",
        "alias A = B\n",
        "~ monthly\n  Assets:Example  10 TEST\n",
        "= expr\n  Assets:Example  *0.1\n",
        "include other.journal\n",
        "decimal-mark ,\n",
    ] {
        let records = parser()
            .parse(&input.as_bytes(), &Carry::default(), &RecordContext::none())
            .unwrap()
            .0;
        assert_eq!(records.len(), 1);
        let JournalRecord::Directive(record) = &records[0] else {
            panic!("{input}")
        };
        assert_eq!(record.text, input);
    }
}

#[devkit::test]
fn all_date_separators_partial_dates_years_codes_and_empty_descriptions() {
    for date in ["2030-1-5", "2030/01/05", "2030.1.05", "1/5", "01.05"] {
        let text = format!("{date} ! (sample-1) Payee|memo\n  Assets:Example\n");
        let event = transaction(text.as_bytes());
        assert_eq!(event.date, date);
        assert_eq!(event.code.as_deref(), Some("sample-1"));
        assert_eq!(event.resolved_date.is_some(), date.starts_with("2030"));
    }
    let mut carry = Carry::default();
    for input in ["Y2032\n", "02/29=03/01\n  Assets:Example\n"] {
        let (records, next) = parser()
            .parse(&input.as_bytes(), &carry, &RecordContext::none())
            .unwrap();
        carry = next;
        if let JournalRecord::Transaction(record) = &records[0] {
            assert_eq!(record.resolved_date.as_deref(), Some("2032-02-29"));
            assert_eq!(
                record.resolved_effective_date.as_deref(),
                Some("2032-03-01")
            );
            assert!(record.description.is_empty());
        }
    }
}

#[devkit::test]
fn postings_preserve_status_virtual_accounts_prices_assertions_and_exact_numbers() {
    let event = transaction(b"2030/1/5 Example\n  * (Assets:Example)  1.000,2300 \"TEST 2\" @@ 4.50 OTHER ==* 9,000 TEST\n  ! [Expenses:Example]  = 10 TEST\n  Assets:Example  -$1,234.567890 @ 2 TEST\n");
    let first = &event.postings[0];
    assert_eq!(first.account, "Assets:Example");
    assert_eq!(first.virtual_account.as_deref(), Some("()"));
    assert_eq!(first.status.as_deref(), Some("*"));
    assert_eq!(first.amount.as_deref(), Some("1.000,2300"));
    assert_eq!(first.currency.as_deref(), Some("\"TEST 2\""));
    assert_eq!(first.price.as_ref().unwrap().operator, "@@");
    assert_eq!(first.price.as_ref().unwrap().amount, "4.50");
    assert_eq!(first.assertion.as_ref().unwrap().operator, "==*");
    assert_eq!(event.postings[1].amount, None);
    assert_eq!(event.postings[1].virtual_account.as_deref(), Some("[]"));
    assert_eq!(event.postings[2].amount.as_deref(), Some("-1,234.567890"));
    for amount in [
        ".5",
        "-.50",
        "+.00",
        "1.",
        "001.00",
        "1,000,000",
        "1 000 000.00",
        "1\u{a0}000,00",
        "9,99,99,999.00",
    ] {
        let value = posting::parse(&format!("Assets:Example  {amount} TEST")).unwrap();
        assert_eq!(value.amount.as_deref(), Some(amount));
    }
}

#[devkit::test]
fn malformed_records_fail_and_authored_imbalances_stay_authored() {
    for input in [
        "2030-02-30 Bad\n  Assets:Example\n",
        "2030-01-01=bad Bad\n  Assets:Example\n",
        "2030-01-01 Number\n  Assets:Example  1.2.3 TEST\n",
        "2030-01-01 Number\n  Assets:Example  1garbage TEST\n",
        "unknown-directive value\n",
    ] {
        assert!(
            parser()
                .parse(&input.as_bytes(), &Carry::default(), &RecordContext::none())
                .is_err(),
            "{input}"
        );
    }
    assert!(
        parser()
            .parse(
                &b"\xff".as_slice(),
                &Carry::default(),
                &RecordContext::none()
            )
            .is_err()
    );
    let event =
        transaction(b"2030-01-01 Example\n  Assets:Example  1 TEST\n  Expenses:Example  3 OTHER\n");
    assert_eq!(event.postings.len(), 2);
    assert_eq!(event.postings[1].amount.as_deref(), Some("3"));
}

#[devkit::test]
fn indented_comments_quoted_semicolons_and_attached_commodities() {
    let event = transaction(b"2030-01-01 Example\n  ; header detail\n  Assets:Example  TEST-12.00 ; first\n  ; second\n  Expenses:Example  12.00\"TEST;2\"");
    assert_eq!(event.comment.as_deref(), Some("header detail"));
    assert_eq!(event.postings[0].amount.as_deref(), Some("-12.00"));
    assert_eq!(event.postings[0].comment.as_deref(), Some("first\nsecond"));
    assert_eq!(event.postings[1].currency.as_deref(), Some("\"TEST;2\""));
}

#[devkit::test]
fn streaming_export_ranges_equal_slice_even_for_oversized_blocks() {
    let input = format!(
        "2030-01-01 Café\n  Assets:Example\n  Expenses:Example  1 TEST ; {}\n\ninclude other.journal\n2030-01-02 Last\n  Assets:Example",
        "x".repeat(200_000)
    );
    assert_eq!(
        SPEC.framer
            .ranges(&mut std::io::Cursor::new(input.as_bytes()))
            .unwrap(),
        SPEC.framer.frame(input.as_bytes()).0
    );
}

#[devkit::test]
fn shared_read_restart_and_replay_keep_duplicate_transactions_and_directives() {
    let input = [TRANSACTION, TRANSACTION, b"include other.journal\n"].concat();
    let events = shared_read::export_restart(
        &input,
        driver("example.journal"),
        &SPEC.with_parser(parser()),
        3,
        0,
    );
    assert_eq!(events[0].payload["duplicate"], 0);
    assert_eq!(events[1].payload["duplicate"], 1);
    assert_ne!(events[0].equivalence_key, events[1].equivalence_key);
    assert_eq!(events[2].event_type, "journal.directive");
}

fn archive(names: &[&str]) -> Vec<u8> {
    let mut builder = tar::Builder::new(Vec::new());
    for name in names {
        let bytes = [TRANSACTION, TRANSACTION].concat();
        let mut header = tar::Header::new_gnu();
        header.set_size(bytes.len() as u64);
        header.set_mode(0o600);
        header.set_cksum();
        builder
            .append_data(&mut header, *name, bytes.as_slice())
            .unwrap();
    }
    builder.into_inner().unwrap()
}

#[devkit::test]
fn archived_members_reset_counts_and_reordering_preserves_keys() {
    let parse = |names: &[&str]| {
        let mut driver = driver("example.tar");
        driver.part_bytes = 8;
        shared_read::export_restart(
            &archive(names),
            driver,
            &SPEC.with_parser(HledgerParser {
                journal: "example.tar".into(),
                ..parser()
            }),
            4,
            0,
        )
    };
    let events = parse(&["same.journal", "same.journal"]);
    assert_eq!(
        events
            .iter()
            .map(|e| e.payload["duplicate"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [0, 1, 0, 1]
    );
    assert_ne!(events[0].equivalence_key, events[2].equivalence_key);
    let keys = |names: &[&str]| {
        let mut keys = parse(names)
            .iter()
            .map(|e| e.equivalence_key.clone())
            .collect::<Vec<_>>();
        keys.sort();
        keys
    };
    assert_eq!(
        keys(&["first.journal", "second.journal"]),
        keys(&["second.journal", "first.journal"])
    );
}

#[devkit::test]
fn parser_carry_measurement_preserves_nonadjacent_duplicates_without_a_record_limit() {
    let mut carry = Carry::default();
    let mut measurements = vec![];
    for n in 0..1000 {
        let text = format!("2030-01-01 Example {n}\n  Assets:Example\n");
        carry = parser()
            .parse(&text.as_bytes(), &carry, &RecordContext::none())
            .unwrap()
            .1;
        if [0, 9, 99, 999].contains(&n) {
            measurements.push((n + 1, serde_json::to_vec(&carry).unwrap().len()));
        }
    }
    println!("journal parser carry (distinct records, serialized bytes): {measurements:?}");
    assert_eq!(carry.seen.len(), 1000);
    assert_eq!(
        measurements,
        [(1, 105), (10, 726), (100, 6936), (1000, 69036)]
    );
    assert!(measurements.windows(2).all(|pair| pair[1].1 > pair[0].1));
}

#[devkit::test]
fn three_authored_transactions_keep_multicurrency_postings_and_optional_narration() {
    let input=b"; example\n\n2030-01-01 First\n  Assets:Example\n  Expenses:Example  TEST 10.50\n\n2030-01-02 ! Second|two\n  Assets:Example  -2 TEST\n  Expenses:Example  1 TEST\n  Expenses:Other  1 OTHER\n\n2030-01-03 Third\n  Assets:Example  0\n  Expenses:Example";
    let mut carry = Carry::default();
    let mut transactions = vec![];
    let mut comments = 0;
    for (start, end) in SPEC.framer.frame(input).0 {
        let (records, next) = parser()
            .parse(&&input[start..end], &carry, &RecordContext::none())
            .unwrap();
        carry = next;
        for record in records {
            match record {
                JournalRecord::Transaction(record) => transactions.push(record),
                JournalRecord::Directive(record) => {
                    assert_eq!(record.directive, "comment");
                    comments += 1;
                }
                JournalRecord::Imported(_) => panic!("authored journal"),
            }
        }
    }
    assert_eq!(transactions.len(), 3);
    assert_eq!(comments, 1);
    assert_eq!(transactions[0].postings[1].amount.as_deref(), Some("10.50"));
    assert_eq!(
        transactions[0].postings[1].currency.as_deref(),
        Some("TEST")
    );
    assert_eq!(transactions[0].narration, None);
    assert_eq!(transactions[1].status.as_deref(), Some("!"));
    assert_eq!(transactions[1].postings.len(), 3);
    assert_eq!(
        transactions[1].postings[2].currency.as_deref(),
        Some("OTHER")
    );
    assert_eq!(transactions[2].postings[0].currency, None);
    assert!(transaction(b"2030-01-01\n").postings.is_empty());
    assert_eq!(
        transaction(b"2030-01-01=02/01\n")
            .resolved_effective_date
            .as_deref(),
        Some("2030-02-01")
    );
}

#[devkit::test]
fn default_year_affects_identity_only_when_used_by_the_date() {
    let read = |year| {
        let raw = format!(
            "Y{year}\n03/01 Partial\n  Assets:Example\n\n2030-01-01 Complete\n  Assets:Example\n"
        );
        shared_read::export_restart(
            raw.as_bytes(),
            driver("example.journal"),
            &SPEC.with_parser(parser()),
            3,
            0,
        )
    };
    let first = read(2032);
    let second = read(2036);
    assert_eq!(first[1].payload["resolved_date"], "2032-03-01");
    assert_eq!(second[1].payload["resolved_date"], "2036-03-01");
    assert_ne!(first[1].equivalence_key, second[1].equivalence_key);
    assert_eq!(first[2].equivalence_key, second[2].equivalence_key);
}

#[devkit::test]
fn ledger_prices_annotations_and_assertion_costs_keep_the_written_values() {
    let input = b"2030-01-01 Example\n  Assets:Example  1 A {= 2 B} [2030/1/1] (note; @ = text) ((x @ 4; raw)) (@@) 3 C ==* 4 A (@) 5 B ; comment\n  Assets:Example  = 1 A @ 2 B\n";
    let event = transaction(input);
    let posting = &event.postings[0];
    assert_eq!(posting.amount.as_deref(), Some("1"));
    assert_eq!(posting.currency.as_deref(), Some("A"));
    assert_eq!(
        posting.annotations,
        [
            "{= 2 B}",
            "[2030/1/1]",
            "(note; @ = text)",
            "((x @ 4; raw))"
        ]
    );
    assert_eq!(posting.price.as_ref().unwrap().operator, "(@@)");
    assert_eq!(posting.price.as_ref().unwrap().amount, "3");
    assert_eq!(posting.assertion.as_ref().unwrap().operator, "==*");
    assert_eq!(posting.assertion_price.as_ref().unwrap().operator, "(@)");
    assert_eq!(posting.assertion_price.as_ref().unwrap().amount, "5");
    assert_eq!(posting.comment.as_deref(), Some("comment"));
    assert_eq!(event.postings[1].amount, None);
    assert_eq!(
        event.postings[1].assertion_price.as_ref().unwrap().amount,
        "2"
    );
    for annotation in [
        "{1B}",
        "{=1B}",
        "{{1B}}",
        "{{ = 1B }}",
        "{}",
        "[2030-01-01]",
        "(example)",
        "((value 2))",
    ] {
        for amounts in [
            format!("1 A {annotation} @ 2 B"),
            format!("1 A @ 2 B {annotation}"),
        ] {
            let value = posting::parse(&format!("Assets:Example  {amounts}")).unwrap();
            assert_eq!(value.annotations, [annotation]);
            assert_eq!(value.price.as_ref().unwrap().amount, "2");
        }
    }
    for amounts in [
        "1 A = 1 A {1 B}",
        "1 A @ 2 B @ 3 B",
        "1 A = 2 B = 3 B",
        "1 A (unfinished",
        "1 A [2030-02-30]",
        "1 A {nonsense}",
        "1 A ((nested(value)))",
        "1 A {} {}",
    ] {
        assert!(
            posting::parse(&format!("Assets:Example  {amounts}")).is_err(),
            "{amounts}"
        );
    }
}

#[devkit::test]
fn ignored_declarations_remain_records_and_prefixed_years_are_context() {
    for input in [
        "bucket Equity:Example\n",
        "A Equity:Example\n",
        "capture example\n",
        "define example = 2\n",
        "eval example\n",
        "expr example\n",
        "value example\n",
        "N TEST\n",
        "C 1 TEST = 2 OTHER\n",
        "--forecast\n",
        "!account Assets:Example\n",
        "@commodity TEST\n",
        "!python\n  raise Exception('must remain data')\n\n  another_line\n",
    ] {
        let (records, _) = parser()
            .parse(&input.as_bytes(), &Carry::default(), &RecordContext::none())
            .unwrap();
        let JournalRecord::Directive(record) = &records[0] else {
            panic!()
        };
        assert_eq!(record.text, input);
    }
    let (_, carry) = parser()
        .parse(
            &b"@Y2032\n".as_slice(),
            &Carry::default(),
            &RecordContext::none(),
        )
        .unwrap();
    let (records, _) = parser()
        .parse(
            &b"02/29 Example\n  Assets:Example\n".as_slice(),
            &carry,
            &RecordContext::none(),
        )
        .unwrap();
    let JournalRecord::Transaction(record) = &records[0] else {
        panic!()
    };
    assert_eq!(record.resolved_date.as_deref(), Some("2032-02-29"));
}

#[devkit::test]
fn an_initial_year_outside_the_year_range_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let journal = dir.path().join("main.journal");
    std::fs::write(&journal, TRANSACTION).unwrap();
    let mut settings = sinex_source_core::Settings::new("example-host");
    settings.options = serde_json::json!({"initial_year": 40000});
    let binding = sinex_source_core::binding::Binding::of(&SPEC, &journal, settings.clone());
    let Err(error) = (FORMAT.source)(&binding) else {
        panic!("an unrepresentable year was accepted")
    };
    assert!(error.contains("initial_year"), "{error}");
    settings.options = serde_json::json!({"initial_year": 2030});
    let binding = sinex_source_core::binding::Binding::of(&SPEC, &journal, settings);
    assert!((FORMAT.source)(&binding).is_ok());
}
