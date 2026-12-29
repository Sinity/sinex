use super::*;

#[devkit::test]
async fn command_examples_run_on_fixture(db: devkit::pg::TestDatabase) {
    use age::secrecy::ExposeSecret;
    let directory = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(directory.path()).unwrap();
    let media = root.join("media");
    std::fs::create_dir(&media).unwrap();
    let image = media.join("example.png");
    let history = root.join("history.zsh");
    let sidecar = media.join("example.png.json");
    let identity_file = root.join("identity.age");
    let png: &[u8] = &[
        0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0, 0, 0, 0x0d, 0x49, 0x48, 0x44, 0x52, 0,
        0, 0, 1, 0, 0, 0, 1, 8, 2, 0, 0, 0, 0x90, 0x77, 0x53, 0xde, 0, 0, 0, 0x0c, 0x49, 0x44,
        0x41, 0x54, 0x78, 0x9c, 0x63, 0xf8, 0xcf, 0xc0, 0, 0, 3, 1, 1, 0, 0xc9, 0xfe, 0x92, 0xef,
        0, 0, 0, 0, 0x49, 0x45, 0x4e, 0x44, 0xae, 0x42, 0x60, 0x82,
    ];
    std::fs::write(&image, png).unwrap();
    std::fs::write(&history, ": 1600000000:0;synthetic staged command\n").unwrap();
    std::fs::write(
        &sidecar,
        json!({"category":"danbooru","id":7,"tags":["red","square"]}).to_string(),
    )
    .unwrap();
    let identity = sinex_sealing::Identity::generate();
    std::fs::write(&identity_file, identity.to_string().expose_secret()).unwrap();
    let world = world(db).await;
    let (_, added) = domain(&world, Some(OPERATOR), "library_add", json!({"path":image})).await;
    assert_eq!(added["outcome"], "ok", "{added}");
    let copies = sinex_library::reads::copies_at(
        &mut world.reads.acquire().await.unwrap(),
        &[format!("h:{}", image.display())],
    )
    .await
    .unwrap();
    let item = copies[0].item.clone();
    let copy_event: uuid::Uuid = sqlx::query_scalar(
        "SELECT id FROM core.events WHERE event_type = 'library.copy' AND payload->>'path' = $1",
    )
    .bind(image.display().to_string())
    .fetch_one(&world.reads)
    .await
    .unwrap();
    let copy_id = copy_event.to_string();
    let a = "sinex:ev/00000000-0000-7000-8000-000000000001";
    let b = "sinex:ev/00000000-0000-7000-8000-000000000002";
    let examples: &[&[&str]] = &[
        &["status"],
        &["brief", "--day", "2026-09-14", "--bytes", "4000"],
        &["watch", "list"],
        &[
            "forecast-issue",
            "The sample completes",
            "0.7",
            "The sample reports completion",
            "2099-01-01T00:00:00Z",
            "2026-09-14T00:00:00Z",
        ],
        &["forecast-resolve", a, "true", "--evidence", a],
        &["forecast-report"],
        &["replay", "--dry-run"],
        &["recompute", "shell.sessions", "--compare"],
        &["comparisons", "--page-size", "10"],
        &["crawl", "--limit", "20"],
        &["same", a, b],
        &["distinct", a, b],
        &["withdraw-decision", a, b],
        &["tombstone", "--source", "terminal.atuin", "--dry-run"],
        &["backup", "list"],
        &["stage", history.to_str().unwrap(), "--follow"],
        &["stage-list"],
        &["stage-show", "00000000-0000-7000-8000-000000000001"],
        &["resume", "00000000-0000-7000-8000-000000000001"],
        &["privacy-rules"],
        &[
            "privacy-rule",
            "sample-rule",
            "--source",
            "terminal.atuin",
            "--kind",
            "command.executed",
            "--field",
            "/command",
            "--matcher",
            "terms",
            "--pattern",
            "sample",
            "--class",
            "open",
            "--action",
            "mask",
        ],
        &["privacy-end", "sample-rule"],
        &["privacy-class", "terminal.atuin", "open"],
        &["privacy-verify"],
        &["unlock", identity_file.to_str().unwrap()],
        &["lock"],
        &["analysis-catalog"],
        &["analysis-run", "deviations", "2026-09-01", "2026-09-14"],
        &[
            "analysis-panel",
            "2026-09-01",
            "2026-09-14",
            "--metric",
            "shell.commands",
        ],
        &["analysis-why", "shell.commands", "2026-09-14"],
        &["library-add", image.to_str().unwrap()],
        &["library-release-copy", &copy_id, &copies[0].content],
        &["library-item", &item],
        &[
            "library-curate",
            "--writes",
            "{\"act\":\"define_scale\",\"name\":\"stars\",\"question\":\"How much do you like it?\",\"range\":[0,5]}",
        ],
        &["library-collection"],
        &["library-rank", "stars", "--next-size", "3"],
        &["library-open", &item],
        &["library-viewed", &item, "--seconds", "12.5"],
        &["library-preview", &item],
        &["library-import", media.to_str().unwrap()],
    ];
    for description in sinex_commands::declarations().descriptions() {
        if let [word] = description.spec.command.as_slice() {
            assert!(
                examples.iter().any(|example| example[0] == word.as_str()),
                "missing example for {word}"
            );
        }
    }
    let mut failures = Vec::new();
    for example in examples {
        let words: Vec<_> = example.iter().map(|word| word.to_string()).collect();
        let mut request = match sinex_commands::declarations()
            .parse_cli(&words, sinex_model::OperationId::new().to_string())
        {
            Ok(parsed) => parsed.request,
            Err(error) => {
                failures.push(format!("{example:?}: {error}"));
                continue;
            }
        };
        assert_eq!(
            request.operation,
            example[0].replace('-', "_"),
            "{example:?}"
        );
        if request.operation == "unlock" {
            // The CLI reads the named identity file before sending the request.
            let file = request.arguments["identity"].as_str().unwrap();
            let key = std::fs::read_to_string(file).unwrap();
            request.arguments["identity"] = json!(key);
        }
        let (status, body) = declared(&world, Some(OPERATOR), request).await;
        match example[0] {
            "library-release-copy" => assert_eq!(body["value"]["bytes_removed"], true, "{body}"),
            "library-import" => {
                assert_eq!(body["outcome"], "ok", "{body}");
                assert_eq!(body["value"]["files_with_sidecars_matched"], 1, "{body}");
                // Two tags and the site from the gallery-dl sidecar.
                assert_eq!(body["value"]["values_imported"], 3, "{body}");
            }
            "library-preview" if status == StatusCode::INTERNAL_SERVER_ERROR => {
                // Only a missing decoder can explain a failed preview on this fixture.
                let error = std::process::Command::new("ffmpeg")
                    .arg("-version")
                    .output()
                    .expect_err("ffmpeg is installed but preview failed");
                assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
                assert_eq!(body["outcome"], "error", "{body}");
                assert_eq!(body["error"]["kind"], "internal", "{body}");
                assert_eq!(
                    body["error"]["message"],
                    format!("ffmpeg: {error}"),
                    "{body}"
                );
                continue;
            }
            "library-preview" => {
                assert_eq!(body["outcome"], "ok", "{body}");
                assert_eq!(body["value"]["item"], item, "{body}");
                assert!(body["value"]["rendition"].is_string(), "{body}");
            }
            _ => {}
        }
        // Some references are intentionally absent from the fixture.
        // Every command must still decode and reach its handler.
        if status == StatusCode::BAD_REQUEST || status.is_server_error() {
            failures.push(format!("{example:?}: {body}"));
        }
    }
    // The same commands for callers without the guarded grant, over inputs
    // that failed. A refused command is an answer too.
    disclosure::plant(&world, &root).await;
    for token in [READ, AGENT] {
        for example in examples.iter().filter(|example| example[0] != "unlock") {
            let words: Vec<_> = example.iter().map(|word| word.to_string()).collect();
            let request = sinex_commands::declarations()
                .parse_cli(&words, sinex_model::OperationId::new().to_string())
                .unwrap()
                .request;
            let (_, body) = declared(&world, Some(token), request).await;
            disclosure::assert_clean(token, example[0], &body);
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
