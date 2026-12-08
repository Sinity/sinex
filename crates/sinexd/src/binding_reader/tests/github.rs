//! The GitHub reader through the daemon's read rounds, against a scripted
//! provider: what a refusal, the hold after it and the next answer leave as
//! the binding's recorded outcome.
use super::*;
use sinex_sources::sources::github;
use std::io::{BufRead, BufReader, Read, Write};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// A local provider that refuses every request while `refusing` and
/// otherwise answers that nothing exists. Counts the requests it gets.
fn provider(refusing: Arc<AtomicBool>) -> (String, Arc<AtomicUsize>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let requests = Arc::new(AtomicUsize::new(0));
    let seen = requests.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut first = String::new();
            reader.read_line(&mut first).unwrap();
            let path = first.split_whitespace().nth(1).unwrap_or("").to_owned();
            let mut length = 0;
            loop {
                let mut header = String::new();
                reader.read_line(&mut header).unwrap();
                let header = header.trim_end();
                if header.is_empty() {
                    break;
                }
                if let Some((name, value)) = header.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            seen.fetch_add(1, Ordering::SeqCst);
            let (status, body) = if refusing.load(Ordering::SeqCst) {
                (503, json!({"message": "synthetic provider outage"}))
            } else if path == "/graphql" {
                (
                    200,
                    json!({"data": {"repository": {"pullRequests": {
                    "pageInfo": {"hasNextPage": false, "endCursor": null}, "nodes": []}}}}),
                )
            } else if path.starts_with("/repos/o/r/actions/runs") {
                (200, json!({"workflow_runs": []}))
            } else {
                (200, json!([]))
            };
            let body = body.to_string();
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 {status} Answer\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                )
                .unwrap();
        }
    });
    (url, requests)
}

/// The binding's live coverage reading: its state and reason.
async fn coverage(ctx: &mut ReaderContext, binding: &str) -> Vec<(String, Option<String>)> {
    sqlx::query_as(
        "SELECT e.payload->>'state', e.payload->>'reason' FROM core.events e
         WHERE e.event_type='source.coverage' AND e.payload->>'binding' = $1
           AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)",
    )
    .bind(binding)
    .fetch_all(&mut ctx.read_conn)
    .await
    .unwrap()
}

async fn round(ctx: &mut ReaderContext, readers: &mut [BindingReader], rounds: &mut Rounds) {
    let (_stop, stop) = watch::channel(false);
    read(
        &mut ctx.read_conn,
        &ctx.blobs,
        &ctx.writer,
        &Sink(ctx.blobs.clone()),
        readers,
        rounds,
        stop,
        Access::default(),
        crate::stage::ReadMode::normal(),
        &mut |_, _| {},
    )
    .await;
}

/// A refused request leaves the binding's outcome missing with the reason.
/// While the reader holds off it asks nothing, and the missing outcome
/// stays current. The next request the provider answers clears it.
#[devkit::test]
async fn a_refusal_stays_the_recorded_outcome_until_the_provider_answers(
    db: devkit::pg::TestDatabase,
) {
    let dir = tempfile::tempdir().unwrap();
    let token = dir.path().join("token");
    std::fs::write(&token, "synthetic-token\n").unwrap();
    let refusing = Arc::new(AtomicBool::new(true));
    let (url, requests) = provider(refusing.clone());
    let mut settings = Settings::new("synthetic");
    settings.options = json!({"token_file": token, "repository": "o/r", "api": url,
        "interval_seconds": 1});
    let binding = Binding::of(&github::SPEC, dir.path(), settings);
    let name = binding.name.clone();
    let mut readers = vec![BindingReader::new(&github::FORMAT, binding).unwrap()];
    let mut ctx = ReaderContext::open(
        &db.url(None),
        &dir.path().join("store"),
        sinex_model::time_settings::TimeSettings::new("UTC", 4, 0).unwrap(),
    )
    .await
    .unwrap();
    let mut rounds = Rounds::default();

    round(&mut ctx, &mut readers, &mut rounds).await;
    let asked = requests.load(Ordering::SeqCst);
    assert!(asked > 0);
    let refused = coverage(&mut ctx, &name).await;
    assert_eq!(refused.len(), 1, "{refused:?}");
    assert_eq!(refused[0].0, "missing");
    let reason = refused[0].1.clone().unwrap();
    assert!(reason.contains("503"), "{reason}");

    // Held: nothing is asked, and the refusal is still what is recorded.
    round(&mut ctx, &mut readers, &mut rounds).await;
    assert_eq!(requests.load(Ordering::SeqCst), asked);
    assert_eq!(coverage(&mut ctx, &name).await, refused);

    // The provider recovers. Rounds go on until the hold has passed and the
    // reader asks again; that answer replaces the missing outcome.
    refusing.store(false, Ordering::SeqCst);
    while requests.load(Ordering::SeqCst) == asked {
        round(&mut ctx, &mut readers, &mut rounds).await;
        tokio::task::yield_now().await;
    }
    let recovered = coverage(&mut ctx, &name).await;
    assert_eq!(recovered.len(), 1, "{recovered:?}");
    assert_ne!(recovered[0].0, "missing", "{recovered:?}");
}
