use super::*;
use serde_json::json;

fn read(path: &str, csv: &str) -> Result<NoteObserved, RecordError> {
    let manifest = sinex_model::Manifest::from_json(json!({ "path": path }));
    let context = RecordContext {
        location: None,
        manifest: &manifest,
        member: None,
    };
    AssistantParser
        .parse(&csv.as_bytes(), &context)
        .map(|mut out| out.remove(0))
}

#[devkit::test]
fn a_list_without_items_has_no_items() {
    let empty = read(
        "Takeout/Assistant Notes and Lists/Shopping list2019-02-10T20_35_18.476.csv",
        "List title,List state\nShopping list,Active\nItem content,Item state\n",
    )
    .unwrap();
    assert!(empty.items.is_empty());
}

#[devkit::test]
fn a_file_without_a_time_or_header_fails() {
    assert!(
        read(
            "Takeout/Assistant Notes and Lists/notes.csv",
            "Note title\n"
        )
        .is_err()
    );
    assert!(
        read(
            "Takeout/Assistant Notes and Lists/2019-02-10T20_35_06.574.csv",
            "Something,else\n"
        )
        .is_err()
    );
    assert!(select(
        "Takeout/Assistant Notes and Lists/2019-02-10T20_35_06.574.csv"
    ));
    assert!(!select("Takeout/My Activity/Assistant/MyActivity.html"));
}
