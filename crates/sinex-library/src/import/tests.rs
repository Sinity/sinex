use super::*;
use serde_json::json;

#[devkit::test]
fn gallery_dl_booru_metadata() {
    let s = gallery_dl(&json!({
        "category": "danbooru",
        "id": 123,
        "md5": "ABCDEF",
        "rating": "s",
        "source": "https://example.org/art/1",
        "tag_string_artist": "some_artist",
        "tag_string_general": "1girl solo",
        "tags": ["1girl", "solo"],
    }));
    let tags: Vec<&str> = s
        .values
        .iter()
        .filter(|v| v.field == "tag")
        .map(|v| v.value.as_str())
        .collect();
    assert!(tags.contains(&"artist:some_artist"));
    assert!(tags.contains(&"general:1girl"));
    assert!(tags.contains(&"solo"));
    assert!(s.values.contains(&Imported {
        field: "content_rating".into(),
        value: "general".into()
    }));
    assert_eq!(s.md5.as_deref(), Some("abcdef"));
    assert_eq!(s.source_ref.as_deref(), Some("danbooru:123"));
}

#[devkit::test]
fn reddit_and_twitter_metadata_keep_text_and_urls() {
    let s = gallery_dl(&json!({
        "category": "reddit", "title": "A title", "url": "https://i.redd.it/x.jpg"
    }));
    assert!(s.values.contains(&Imported {
        field: "title".into(),
        value: "A title".into()
    }));
    assert_eq!(s.source_ref.as_deref(), Some("https://i.redd.it/x.jpg"));
}

#[devkit::test]
fn hydrus_tag_lines() {
    let s = tag_lines("creator:someone\n\nseries:thing\nplain tag\n");
    assert_eq!(s.values.len(), 3);
    assert_eq!(s.values[2].value, "plain tag");
}

#[devkit::test]
fn sidecar_names() {
    let names: Vec<String> = sidecars_of(std::path::Path::new("/r/a.jpg"))
        .into_iter()
        .map(|(p, _)| p.display().to_string())
        .collect();
    assert_eq!(names, ["/r/a.jpg.json", "/r/a.json", "/r/a.jpg.txt"]);
}

#[devkit::test]
fn an_absent_sidecar_is_none_and_an_unreadable_one_is_an_error() {
    let dir = std::env::temp_dir().join(format!("sinex-import-read-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let absent = dir.join("absent.png.json");
    assert!(read(&absent, Format::GalleryDl).unwrap().is_none());
    let foreign = dir.join("foreign.png.json");
    std::fs::write(&foreign, "[1, 2]").unwrap();
    assert!(read(&foreign, Format::GalleryDl).unwrap().is_none());
    // A directory where the sidecar would be cannot be read as one.
    let unreadable = dir.join("unreadable.png.json");
    std::fs::create_dir(&unreadable).unwrap();
    let result = read(&unreadable, Format::GalleryDl);
    std::fs::remove_dir_all(&dir).unwrap();
    assert!(result.is_err());
}

#[devkit::test]
fn a_linked_sidecar_is_not_followed() {
    let dir = std::env::temp_dir().join(format!("sinex-import-link-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let outside = dir.join("elsewhere.txt");
    std::fs::write(&outside, "kept_tag\n").unwrap();
    let sidecar = dir.join("image.png.txt");
    std::os::unix::fs::symlink(&outside, &sidecar).unwrap();
    assert!(read(&sidecar, Format::TagLines).unwrap().is_none());
    std::fs::remove_file(&sidecar).unwrap();
    std::fs::copy(&outside, &sidecar).unwrap();
    let copied = read(&sidecar, Format::TagLines);
    std::fs::remove_dir_all(&dir).unwrap();
    assert!(copied.unwrap().is_some());
}
