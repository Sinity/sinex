use super::*;

fn cp1250(s: &str) -> Vec<u8> {
    encoding_rs::WINDOWS_1250.encode(s).0.into_owned()
}

#[devkit::test]
fn csv_rows_are_windows_1250_with_polish_headers() {
    let header = cp1250(
        "\"Temat\",\"Treść\",\"Od: (imię/nazwisko)\",\"Od: (adres)\",\"Od: (rodzaj)\",\"Do: (imię/nazwisko)\",\"Do: (adres)\",\"Do: (rodzaj)\",\"DW: (imię/nazwisko)\",\"DW: (adres)\",\"DW: (rodzaj)\",\"Kategorie\"\n",
    );
    let (_, h) = CsvParser
        .parse(
            &header.as_slice(),
            &Header::default(),
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    let row = cp1250(
        "\"Studia, umowa\",\"Zażółć\nlinia\",\"Jan Kowalski\",\"jan@x.pl\",\"SMTP\",\"Anna\",\"anna@y.pl\",\"SMTP\",\"\",\"\",\"\",\"Praca\"\n",
    );
    let (out, _) = CsvParser
        .parse(
            &row.as_slice(),
            &h,
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    let m = &out[0];
    assert_eq!(m.subject.as_deref(), Some("Studia, umowa"));
    assert_eq!(m.text.as_deref(), Some("Zażółć\nlinia"));
    assert_eq!(m.from, vec!["Jan Kowalski <jan@x.pl>"]);
    assert_eq!(m.to, vec!["Anna <anna@y.pl>"]);
    assert_eq!(m.labels, vec!["Praca"]);
    assert_eq!(m.date, None);
    assert_eq!(m.message_id, None);
    assert_eq!(m.native_id, None);
    assert!(
        CsvParser
            .parse(
                &row.as_slice(),
                &Header::default(),
                &sinex_source_core::RecordContext::none()
            )
            .is_err()
    );
}

#[devkit::test]
fn blind_copies_are_distinct_from_visible_copies() {
    let header = cp1250("Temat,DW: (adres),UDW: (adres)\n");
    let (_, header) = CsvParser
        .parse(
            &header.as_slice(),
            &Header::default(),
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    let (messages, _) = CsvParser
        .parse(
            &b"Subject,cc@example.org,bcc@example.org\n".as_slice(),
            &header,
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    assert_eq!(messages[0].cc, ["cc@example.org"]);
    assert_eq!(messages[0].bcc, ["bcc@example.org"]);
}

/// Each member's rows read in order through the drain, the header carried
/// from one part of a member to the next: the outcome at each row, the
/// message's subject, body and recipients or the failure.
fn read_parts(
    parts: &[(&str, &[u8])],
) -> Vec<Result<(Option<String>, Option<String>, Vec<String>), String>> {
    use sinex_model::{MaterialId, ReadingOrder, RecordOutcome};
    let mut carry = serde_json::Value::Null;
    let mut out = Vec::new();
    for (member, bytes) in parts {
        let manifest = sinex_model::Manifest::from_json(serde_json::json!({"path": member}));
        let (records, covered) = frame_csv(bytes);
        assert_eq!(covered, bytes.len());
        for chunk in sinex_source_core::drain(
            &CsvParser,
            sinex_source_core::DrainInput {
                manifest: &manifest,
                source: CSV.name,
                class: sinex_model::Class::Open,
                material: MaterialId(uuid::Uuid::nil()),
                bytes: (*bytes).into(),
                records: &records,
                carry: carry.clone(),
                reading_order: &|offset| ReadingOrder(offset as i64),
                limits: sinex_source_core::Limits::default(),
            },
        )
        .unwrap()
        {
            for outcome in &chunk.outcomes {
                match outcome {
                    RecordOutcome::Events { events, .. } => out.extend(events.iter().map(|e| {
                        let m: MailMessage = serde_json::from_value(e.payload.clone()).unwrap();
                        Ok((m.subject, m.text, m.to))
                    })),
                    RecordOutcome::Failure { reason, .. } => out.push(Err(reason.clone())),
                }
            }
            carry = chunk.carry;
        }
    }
    out
}

fn message(
    subject: &str,
    body: &str,
    to: &str,
) -> Result<(Option<String>, Option<String>, Vec<String>), String> {
    Ok((Some(subject.into()), Some(body.into()), vec![to.into()]))
}

/// The header is the first row only: a message whose subject is the header's
/// label is a message, and the rows after it keep the header's columns.
#[devkit::test]
fn a_message_whose_subject_is_the_header_label_is_read_as_a_message() {
    let file = cp1250(
        "\"Temat\",\"Treść\",\"Do: (adres)\"\n\"Temat\",\"pierwsza treść\",\"anna@example.org\"\n\"Odpowiedź\",\"druga treść\",\"jan@example.org\"\n",
    );
    assert_eq!(
        read_parts(&[("export.csv", &file)]),
        vec![
            message("Temat", "pierwsza treść", "anna@example.org"),
            message("Odpowiedź", "druga treść", "jan@example.org"),
        ]
    );
}

/// Two archive members with different column orders, the first read in two
/// parts: each member's rows use its own header, and the header survives the
/// part boundary.
#[devkit::test]
fn each_member_uses_its_own_header_across_its_parts() {
    let first_start = cp1250("Temat,Treść,Do: (adres)\nPierwszy,treść A,a@example.org\n");
    let first_rest = cp1250("Temat,treść B,b@example.org\nTrzeci,treść C,c@example.org\n");
    let second = cp1250("Do: (adres),Temat,Treść\nd@example.org,Czwarty,treść D\n");
    let headless = cp1250("Piąty,treść E,e@example.org\nSzósty,treść F,f@example.org\n");
    assert_eq!(
        read_parts(&[
            ("mail/Inbox.csv", &first_start),
            ("mail/Inbox.csv", &first_rest),
            ("mail/Sent.csv", &second),
            ("mail/Broken.csv", &headless),
        ]),
        vec![
            message("Pierwszy", "treść A", "a@example.org"),
            message("Temat", "treść B", "b@example.org"),
            message("Trzeci", "treść C", "c@example.org"),
            message("Czwarty", "treść D", "d@example.org"),
            Err("the first row is not an Outlook header: it has no Temat column".into()),
            Err("the first row is not an Outlook header: it has no Temat column".into()),
        ]
    );
}
