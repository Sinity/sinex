use super::*;
use serde_json::json;
use sinex_protocol::rows::{ReadView, Step};

#[test]
fn lifecycle_steps_share_typed_flags_and_write_access() {
    for verb in ["archive", "restore"] {
        let _: Step = serde_json::from_value(
            steps()
                .parse_step(verb, &["--all".into(), "--dry-run".into()])
                .unwrap(),
        )
        .unwrap();
        let declared = steps().verbs().iter().find(|entry| entry.verb() == verb);
        assert_eq!(
            declared.map(|entry| entry.access()),
            Some(command_surface::Access::Write)
        );
        assert!(steps().parse_step(verb, &["--all=yes".into()]).is_err());
        assert!(steps().parse_step(verb, &["events".into()]).is_err());
    }
}

#[test]
fn read_arguments_have_one_strict_typed_owner() {
    let words = [
        "--view",
        "trace",
        "--direction",
        "both",
        "--depth",
        "1",
        "--page-size",
        "2",
    ]
    .map(str::to_owned);
    let parsed = steps().parse_step("read", &words).unwrap();
    let Step::Read(read) = serde_json::from_value::<Step>(parsed).unwrap() else {
        panic!("expected read step")
    };
    assert_eq!(read.view, ReadView::Trace);
    assert_eq!(serde_json::to_value(read.direction).unwrap(), json!("both"));
    assert_eq!(read.depth, Some(1));
    assert_eq!(read.page_size, Some(2));
    assert_eq!(read.cursor, None);
    assert!(serde_json::from_value::<Step>(json!({"verb":"read", "veiw":"trace"})).is_err());
    assert!(steps().parse_step("read", &["unexpected".into()]).is_err());
}

#[test]
fn read_wait_is_a_typed_query_step() {
    let fields = ["--wait", "10s", "--hold", "2s"].map(str::to_owned);
    let Step::Read(read) =
        serde_json::from_value::<Step>(steps().parse_step("read", &fields).unwrap()).unwrap()
    else {
        panic!("expected read")
    };
    assert_eq!(read.wait.as_deref(), Some("10s"));
    assert_eq!(read.hold.as_deref(), Some("2s"));
    assert!(!read.until_empty);
}
