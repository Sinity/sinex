use super::*;
use crate::test_support::NOW;
use std::cell::RefCell;

/// An API over a list: the cursor is how many items were read.
struct List(RefCell<Vec<&'static str>>);

impl Api for List {
    fn remote(&self) -> bool {
        false
    }

    fn input(&self) -> InputRef {
        InputRef {
            kind: "api".into(),
            locator: "test".into(),
            host: "h".into(),
        }
    }
    fn fetch(&self, _clock: crate::Clock, cursor: &Value) -> Result<Page, DriverError> {
        let from = cursor.as_u64().unwrap_or(0) as usize;
        let items = self.0.borrow();
        Ok(Page {
            records: items[from..]
                .iter()
                .map(|s| json!({"v": s}).as_object().unwrap().clone())
                .collect(),
            next: json!(items.len()),
        })
    }
}

#[devkit::test]
fn each_answer_is_one_material_and_the_cursor_moves_only_at_its_end() {
    let mut d = ApiCursor {
        api: List(RefCell::new(vec!["a", "b"])),
    };
    let first = d.poll(NOW, &Value::Null).unwrap();
    let m = first.material.as_ref().unwrap();
    assert_eq!(m.records.len(), 2);
    let middle = (m.cursor_at)(m.records[0].1).unwrap();
    assert_eq!(middle["api"], Value::Null, "half stored: ask again");
    let end = (m.cursor_at)(m.bytes.len()).unwrap();
    assert_eq!(end["api"], json!(2));

    assert!(d.poll(NOW, &end).unwrap().material.is_none());
    d.api.0.borrow_mut().push("c");
    let next = d.poll(NOW, &end).unwrap();
    let n = next.material.as_ref().unwrap();
    assert_eq!((n.part_index, n.previous_part), (1, Some(m.id)));
    assert_eq!(n.records.len(), 1);
    assert!((n.reading_order)(0) > (m.reading_order)(m.records[1].0));
}

#[devkit::test]
fn a_later_part_records_its_cursor_as_a_change_from_the_previous_part() {
    let mut d = ApiCursor {
        api: List(RefCell::new(vec!["a"])),
    };
    let mut cursor = Value::Null;
    let mut manifests = Vec::new();
    for item in ["b", "c"] {
        let acquired = d.poll(NOW, &cursor).unwrap();
        let m = acquired.material.as_ref().unwrap();
        cursor = (m.cursor_at)(m.bytes.len()).unwrap();
        manifests.push(m.manifest.clone());
        d.api.0.borrow_mut().push(item);
    }
    let last = d.poll(NOW, &cursor).unwrap();
    manifests.push(last.material.as_ref().unwrap().manifest.clone());

    // A null cursor gives the next part no base, so the first two are whole.
    assert_eq!(manifests[1].detail("asked_with"), &json!(1));
    let third = &manifests[2];
    assert!(!third.details.contains_key("asked_with"));
    let asked = cursor_delta::apply(&json!(1), third.detail("asked_with_change")).unwrap();
    assert_eq!(asked, json!(2));
    assert_eq!(
        third.detail("asked_with_blake3"),
        &json!(cursor_delta::digest(&asked))
    );
}
