use super::*;
use sinex_model::event_types::library::{item_id, item_key};

#[devkit::test]
async fn library_open_finds_verified_reference_and_released_copies(db: devkit::pg::TestDatabase) {
    let scratch = tempfile::tempdir().unwrap();
    let scratch_root = std::fs::canonicalize(scratch.path()).unwrap();
    let referenced = scratch_root.join("a-reference");
    let released = scratch_root.join("b-released");
    let content = format!("blake3:{}", blake3::hash(b"same bytes").to_hex());
    let w = world(db).await;
    for (root, reference) in [(&referenced, true), (&released, false)] {
        std::fs::create_dir(root).unwrap();
        std::fs::write(root.join("file.txt"), b"same bytes").unwrap();
        let (_, added) = domain(
            &w,
            Some(OPERATOR),
            "library_add",
            json!({"path":root, "reference":reference}),
        )
        .await;
        assert_eq!(added["outcome"], "ok", "{added}");
    }
    let request = |root: &std::path::Path| json!({"item": item_id(&item_key("h", root.to_str().unwrap(), "file.txt"))});
    let (_, held) = domain(&w, Some(READ), "library_item", request(&released)).await;
    let copy = &held["value"]["copies"][0];
    assert_eq!(copy["stored"], true, "{held}");
    assert!(copy["release_operation"].is_null());
    let event = &copy["event"];
    let (_, original) = read_event(&w, READ, event.as_str().unwrap()).await;
    assert_eq!(
        super::event(&original)["current_file"],
        json!({"stored":true,"release_operation":null})
    );
    let release = json!({"event":event, "content":content});
    let (status, _) = domain(&w, Some(READ), "library_release_copy", release.clone()).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (_, retired) = domain(&w, Some(OPERATOR), "library_release_copy", release).await;
    assert_eq!(retired["outcome"], "ok", "{retired}");
    assert_eq!(retired["value"]["bytes_removed"], true);
    assert!(
        !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM core.blob_extents WHERE hash=$1)"
        )
        .bind(&content)
        .fetch_one(&w.reads)
        .await
        .unwrap()
    );

    // Equal content at a different location has never been released.
    let (_, located) = domain(&w, Some(READ), "library_item", request(&referenced)).await;
    let reference = &located["value"]["copies"][0];
    assert_eq!(reference["stored"], false, "{located}");
    assert!(reference["release_operation"].is_null());
    let request = request(&released);
    let (_, shown) = domain(&w, Some(READ), "library_item", request.clone()).await;
    let released_copy = &shown["value"]["copies"][0];
    assert_eq!(&released_copy["event"], event);
    assert_eq!(released_copy["stored"], false, "{shown}");
    assert_eq!(
        released_copy["release_operation"],
        retired["value"]["operation"]
    );
    for copy in [reference, released_copy] {
        let (_, reply) = read_event(&w, READ, copy["event"].as_str().unwrap()).await;
        let row = super::event(&reply);
        assert_eq!(
            row["current_file"],
            json!({
                "stored":copy["stored"], "release_operation":copy["release_operation"]
            }),
            "{reply}"
        );
        assert_eq!(row["payload"]["content"], content);
        if copy["event"] == *event {
            assert_eq!(row["payload"], super::event(&original)["payload"]);
            assert_eq!(row["payload"]["stored"], true);
        }
    }
    let (status, _) = domain(&w, None, "library_open", request.clone()).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (_, opened) = domain(&w, Some(READ), "library_open", request.clone()).await;
    assert_eq!(opened["outcome"], "ok", "{opened}");
    assert_eq!(opened["value"]["verified_copy_on_disk"], true);
    assert_eq!(opened["value"]["path"], json!(referenced.join("file.txt")));
    assert_eq!(opened["value"]["content"], content);

    // The old reading is still in the database. The bytes at its path no
    // longer match, even though its length does, so use the released copy.
    std::fs::write(referenced.join("file.txt"), b"bad! bytes").unwrap();
    let (_, opened) = domain(&w, Some(READ), "library_open", request).await;
    assert_eq!(opened["outcome"], "ok", "{opened}");
    assert_eq!(opened["value"]["verified_copy_on_disk"], true);
    assert_eq!(opened["value"]["path"], json!(released.join("file.txt")));
    assert_eq!(opened["value"]["content"], content);
}

/// Posting an identical statement without a request ID asks the planner
/// again. The second answer names the existing statement as already held.
#[devkit::test]
async fn http_curation_without_an_id_distinguishes_a_no_op_from_a_retry(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let body = json!({
        "operation": "library_curate", "deadline": null,
        "arguments": {"writes":[{"act":"relate","relation":"implies","tag":"blue","other":"colour"}]}
    });
    let submit = || post_json(&w, "/v1/library-curate", Some(OPERATOR), body.clone());
    let (status, first) = submit().await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let (status, second) = submit().await;
    assert_eq!(status, StatusCode::OK, "{second}");
    let first = &first["value"];
    let second = &second["value"];
    assert_ne!(first["request"], second["request"]);
    assert_eq!(first["written"].as_array().unwrap().len(), 1);
    assert_eq!(second["written"], json!([]));
    assert_eq!(
        second["writes"][0]["already"],
        json!([first["written"][0]["record"]])
    );
}

#[devkit::test]
async fn implicit_http_curation_changes_state_but_never_duplicates_a_note(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let root = tempfile::tempdir().unwrap();
    let dir = std::fs::canonicalize(root.path()).unwrap();
    std::fs::write(dir.join("sample.txt"), "synthetic").unwrap();
    let (_, added) = domain(&w, Some(OPERATOR), "library_add", json!({"path":dir})).await;
    assert_eq!(added["outcome"], "ok", "{added}");
    let item = item_id(&item_key("h", dir.to_str().unwrap(), "sample.txt"));
    let send = |writes: Value| {
        post_json(
            &w,
            "/v1/library-curate",
            Some(OPERATOR),
            json!({
                "operation": "library_curate", "deadline": null, "arguments": {"writes":writes}
            }),
        )
    };
    let tag = |act: &str| json!({"act":act,"target":{"item":item},"tag":"blue"});
    for act in ["tag", "untag", "tag"] {
        let (status, reply) = send(json!([tag(act)])).await;
        assert_eq!(status, StatusCode::OK, "{reply}");
        assert_ne!(reply["value"]["repeat"], true, "{reply}");
        assert_eq!(reply["value"]["written"].as_array().unwrap().len(), 1);
    }
    let (_, shown) = domain(&w, Some(OPERATOR), "library_item", json!({"item":item})).await;
    assert_eq!(shown["value"]["tags"][0]["state"], "applies", "{shown}");
    let mixed = json!([tag("untag"), {"act":"note","target":{"item":item},"text":"synthetic"}]);
    let (status, first) = send(mixed.clone()).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["value"]["written"].as_array().unwrap().len(), 2);
    let (_, repeated) = send(mixed).await;
    assert_eq!(repeated["value"]["repeat"], true, "{repeated}");
    assert_eq!(repeated["value"]["written"], first["value"]["written"]);
}
