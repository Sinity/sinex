use super::*;
use sinex_derivations::fusion::{Fusion, mail};
use sinex_model::event_types::{communication::MailMessage, fused::MailFused};
use sinex_source_core::{Binding, DrainInput, Settings};
use sinex_sources::sources::{mail as mbox, mail_imap};

/// The RFC message is identical. The provider owns its UID and mutable flags.
fn message(account: &str, imap: bool, seen: bool) -> Event {
    let bytes=b"Message-ID: <fixture@example.test>\r\nDate: Sat, 15 Jun 2024 08:00:00 +0000\r\nFrom: sender@example.test\r\nSubject: synthetic\r\n\r\nbody\r\n";
    let mut settings = Settings::new("fixture");
    let mut details = json!({});
    if imap {
        details["account"] = json!(account);
    } else {
        settings.options = json!({"account":account});
    }
    let spec = if imap { &mail_imap::SPEC } else { &mbox::MBOX };
    let binding = Binding::of(spec, std::path::Path::new("fixture"), settings);
    let source = sinex_sources::sources::source_for(&binding).unwrap();
    if imap {
        let flags: Vec<_> = if seen { vec!["\\Seen"] } else { vec![] };
        details["members"] = json!([{"path":"7","stream_offset":0,"length":bytes.len(),"native_id":json!(["imap",format!("imap://{account}@imap.example.test/INBOX"),91,7]).to_string(),"flags":flags}]);
    }
    let input = DrainInput {
        manifest: &sinex_model::Manifest::from_json(details),
        source: spec.name,
        class: Class::Guarded,
        material: MaterialId::new(),
        bytes: bytes.as_slice().into(),
        records: &[(0, bytes.len())],
        carry: Value::Null,
        reading_order: &|_| ReadingOrder(if seen { 2 } else { 1 }),
        limits: sinex_source_core::Limits::default(),
    };
    let chunks = source.drain(input).unwrap();
    let RecordOutcome::Events { events, .. } = &chunks[0].outcomes[0] else {
        panic!("no message")
    };
    assert_eq!(events.len(), 1);
    events[0].clone()
}

/// A single family and a single changed message must settle. A cycle
/// between keys would otherwise keep revising the same output forever.
async fn settle(runner: &mut DerivationRunner) {
    for _ in 0..4 {
        if runner.pass().await.unwrap() == 0 {
            return;
        }
    }
    panic!("mail fusion still dirty after four passes");
}

#[devkit::test]
async fn one_fused_message_in_either_order_keeps_each_providers_flags(
    db: devkit::pg::TestDatabase,
) {
    let keyed = || -> Vec<Box<dyn AnyKeyed>> { vec![Box::new(Fusion(mail()))] };
    let world = World::with_keys(db, keyed()).await;
    let mut runner = world.driver_with(keyed(), vec![]).await;
    for (account, imap_first) in [("a@example.test", true), ("b@example.test", false)] {
        for imap in [imap_first, !imap_first] {
            world.admit(vec![message(account, imap, false)]).await;
            settle(&mut runner).await;
        }
        let fused = world.live::<MailFused>().await;
        let found: Vec<_> = fused.iter().filter(|m| m.account == account).collect();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].members.len(), 2);
        let identity = &found[0].record;
        world.admit(vec![message(account, true, true)]).await;
        settle(&mut runner).await;
        // A restart can offer the same provider observation again.
        world.admit(vec![message(account, true, true)]).await;
        settle(&mut runner).await;
        let updated = world.live::<MailFused>().await;
        let found: Vec<_> = updated.iter().filter(|m| m.account == account).collect();
        assert_eq!(found.len(), 1);
        assert_eq!(&found[0].record, identity);
        let original = world.live::<MailMessage>().await;
        let pair: Vec<_> = original
            .iter()
            .filter(|m| m.account.as_deref() == Some(account))
            .collect();
        assert_eq!(pair.len(), 2);
        assert_eq!(
            pair.iter().find(|m| m.native_id.is_some()).unwrap().flags,
            ["\\Seen"]
        );
        assert!(
            pair.iter()
                .find(|m| m.native_id.is_none())
                .unwrap()
                .flags
                .is_empty()
        );
    }
    assert_eq!(world.live::<MailFused>().await.len(), 2);
}
