use super::*;
use sinex_model::lifecycle::{Act, Scope};
use sinex_model::{EventId, MaterialId};

#[devkit::test]
async fn crawl_never_records_history_urls_in_binding_settings(db: devkit::pg::TestDatabase) {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = crate::reader_context::ReaderContext::open(
        &db.url(None),
        dir.path(),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    )
    .await
    .unwrap();
    let run = uuid::Uuid::now_v7();
    sqlx::query("INSERT INTO core.runs(id,name,host) VALUES ($1,'test','synthetic')")
        .bind(run)
        .execute(&mut ctx.read_conn)
        .await
        .unwrap();
    let mut visits = Vec::new();
    for (sequence, name, domain) in [
        (1i64, "archived", "allowed.test"),
        (2, "tombstoned", "allowed.test"),
        (3, "blocked", "other.test"),
        (4, "shown", "allowed.test"),
    ] {
        let id = uuid::Uuid::now_v7();
        let material = MaterialId::new();
        let input = uuid::Uuid::now_v7();
        let url = format!("https://{domain}/{name}");
        let blob = ctx.blobs.put(url.as_bytes()).unwrap();
        sqlx::query("INSERT INTO core.blobs(hash,size,status) VALUES ($1,$2,'present')")
            .bind(&blob)
            .bind(url.len() as i64)
            .execute(&mut ctx.read_conn)
            .await
            .unwrap();
        sqlx::query("INSERT INTO raw.bindings(binding,source,input,settings) VALUES ('visits','synthetic.visits','synthetic','{}') ON CONFLICT DO NOTHING")
            .execute(&mut ctx.read_conn).await.unwrap();
        sqlx::query("INSERT INTO raw.inputs(id,binding,kind,locator,host) VALUES ($1,'visits','file',$2,'synthetic')")
            .bind(input).bind(name).execute(&mut ctx.read_conn).await.unwrap();
        sqlx::query("INSERT INTO raw.materials(id,input_id,blob,length,manifest,parser,parser_version) VALUES ($1,$2,$3,$4,'{}','synthetic',1)")
            .bind(material.0).bind(input).bind(blob).bind(url.len() as i64).execute(&mut ctx.read_conn).await.unwrap();
        sqlx::query("INSERT INTO core.events(id,event_type,source,run_id,material_id,record_offset,ts_quality,commit_seq,payload,equivalence_key,reading_order,record_hash,class) VALUES ($1,'browser.history_entry','synthetic.visits',$2,$3,0,'unknown',$4,$5,$6,0,decode(repeat('00',32),'hex'),'guarded')")
            .bind(id).bind(run).bind(material.0).bind(sequence).bind(serde_json::json!({"url":url})).bind(name)
            .execute(&mut ctx.read_conn).await.unwrap();
        sqlx::query("INSERT INTO core.live_equivalence(source,event_type,equivalence_key,event_id,reading_order,record_hash) VALUES ('synthetic.visits','browser.history_entry',core.encode_equivalence_key($1),$2,0,decode(repeat('00',32),'hex'))")
            .bind(name).bind(id).execute(&mut ctx.read_conn).await.unwrap();
        visits.push((EventId(id), material, url));
    }
    sqlx::query("UPDATE core.runs SET events=4 WHERE id=$1")
        .bind(run)
        .execute(&mut ctx.read_conn)
        .await
        .unwrap();
    sqlx::query("INSERT INTO core.source_counts(source,events,first_event,last_event,last_seen) SELECT source,count(*),min(ts_orig),max(ts_orig),max(ts_coided) FROM core.events GROUP BY source")
        .execute(&mut ctx.read_conn).await.unwrap();
    sqlx::query("UPDATE core.counters SET value=4 WHERE name='commit_seq'")
        .execute(&mut ctx.read_conn)
        .await
        .unwrap();
    let materials = Scope::Materials {
        materials: vec![visits[1].1],
    };
    for (act, scope) in [
        (
            Act::Archive,
            Scope::Events {
                events: vec![visits[0].0],
                query: None,
            },
        ),
        (Act::Archive, materials.clone()),
        (Act::Tombstone, materials),
    ] {
        let answer = crate::lifecycle::run(
            &mut ctx.read_conn,
            &ctx.writer,
            act,
            "operator",
            scope,
            false,
        )
        .await
        .unwrap();
        assert!(
            matches!(answer, crate::lifecycle::Answer::Done(_)),
            "{answer:?}"
        );
    }
    // The API runs a crawl on the operator's connection, which lifts `guarded`.
    sinex_store::query::set_grants(&mut ctx.read_conn, "guarded")
        .await
        .unwrap();
    let selected = history_urls(&mut ctx.read_conn).await.unwrap();
    assert_eq!(selected, [visits[2].2.clone(), visits[3].2.clone()]);
    // A zero limit exercises the public command path without making network requests.
    for _ in 0..2 {
        run_crawl(&mut ctx).await;
    }
    let rows: Vec<(String, serde_json::Value)> = sqlx::query_as(
        "SELECT binding,settings FROM raw.bindings WHERE source='browser.page-crawl'",
    )
    .fetch_all(&mut ctx.read_conn)
    .await
    .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "browser.page-crawl:page-crawl@synthetic");
    assert_eq!(
        rows[0].1,
        serde_json::json!({"host":"synthetic", "options":{"limit":0,"pause":0}})
    );
    let bindings: String = sqlx::query_scalar(
        "SELECT coalesce(string_agg(row_to_json(b)::text, ''), '') FROM raw.bindings b",
    )
    .fetch_one(&mut ctx.read_conn)
    .await
    .unwrap();
    for (_, _, url) in visits {
        assert!(!bindings.contains(&url), "{bindings}");
    }
    assert!(!bindings.contains("other.test"));
    ctx.close().await.unwrap();
}

async fn run_crawl(ctx: &mut crate::reader_context::ReaderContext) {
    run(
        &mut ctx.read_conn,
        &ctx.blobs,
        &ctx.writer,
        "synthetic",
        vec![],
        Some(0),
        Duration::ZERO,
    )
    .await
    .unwrap();
}

#[devkit::test]
fn crawl_selects_any_http_host_without_a_settled_fetch_before_applying_the_limit() {
    let urls = [
        "https://other.test/first",
        "https://allowed.test/fetched",
        "file:///local",
        "https://sub.allowed.test/second",
    ];
    let selected = select_urls(
        urls.into_iter().map(str::to_owned).collect(),
        &BTreeSet::from(["https://allowed.test/fetched".into()]),
        Some(2),
    );
    assert_eq!(
        selected,
        [
            "https://other.test/first",
            "https://sub.allowed.test/second"
        ]
    );
}

/// Serves `/robots.txt` with no rules and answers `/page` with each status
/// in turn, a complete body each time; counts page requests.
fn page_server(statuses: Vec<u16>) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let pages = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let served = pages.clone();
    std::thread::spawn(move || {
        let mut statuses = statuses.into_iter();
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut buffer = [0; 4096];
            let n = stream.read(&mut buffer).unwrap_or(0);
            let request = String::from_utf8_lossy(&buffer[..n]);
            let (status, body) = if request.starts_with("GET /robots.txt") {
                (404, String::new())
            } else {
                served.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                (
                    statuses.next().unwrap_or(200),
                    "<title>Synthetic</title>".to_owned(),
                )
            };
            if let Err(error) = write!(
                stream,
                "HTTP/1.1 {status} X\r\ncontent-type: text/html\r\nretry-after: 0\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            ) {
                eprintln!("crawl fixture could not send HTTP response: {error}");
            }
        }
    });
    (address, pages)
}

#[devkit::test]
async fn a_rate_limited_page_stays_eligible_across_crawls_until_complete(
    db: devkit::pg::TestDatabase,
) {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = crate::reader_context::ReaderContext::open(
        &db.url(None),
        dir.path(),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    )
    .await
    .unwrap();
    sinex_store::query::set_grants(&mut ctx.read_conn, "guarded")
        .await
        .unwrap();
    // Four 429s exhaust one crawl's retries; the next crawl completes it.
    let (address, pages) = page_server(vec![429, 429, 429, 429, 200]);
    let url = format!("http://{address}/page");
    for _ in 0..2 {
        run(
            &mut ctx.read_conn,
            &ctx.blobs,
            &ctx.writer,
            "synthetic",
            vec![url.clone()],
            None,
            Duration::ZERO,
        )
        .await
        .unwrap();
    }
    assert_eq!(pages.load(std::sync::atomic::Ordering::SeqCst), 5);
    let live = payloads::live_all(&mut ctx.read_conn, "page.fetched", RecordStates::Any)
        .await
        .unwrap();
    assert_eq!(live.len(), 1);
    assert_eq!(live[0]["outcome"], "complete");
    assert_eq!(live[0]["status"], 200);
    assert_eq!(live[0]["title"], "Synthetic");
    // Every attempt remains a stored, citable reading.
    let attempts: Vec<String> = sqlx::query_scalar(
        "SELECT payload->>'outcome' FROM core.events WHERE event_type='page.fetched' ORDER BY commit_seq",
    )
    .fetch_all(&mut ctx.read_conn)
    .await
    .unwrap();
    assert_eq!(attempts, ["retry", "retry", "retry", "retry", "complete"]);
    // A settled URL is not fetched again.
    run(
        &mut ctx.read_conn,
        &ctx.blobs,
        &ctx.writer,
        "synthetic",
        vec![url],
        None,
        Duration::ZERO,
    )
    .await
    .unwrap();
    assert_eq!(pages.load(std::sync::atomic::Ordering::SeqCst), 5);
    ctx.close().await.unwrap();
}

#[devkit::test]
async fn a_second_crawl_refuses_without_waiting(db: devkit::pg::TestDatabase) {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = crate::reader_context::ReaderContext::open(
        &db.url(None),
        dir.path(),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    )
    .await
    .unwrap();
    let active = CRAWL_LOCK.lock().await;
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        run(
            &mut ctx.read_conn,
            &ctx.blobs,
            &ctx.writer,
            "synthetic",
            vec![],
            Some(0),
            Duration::ZERO,
        ),
    )
    .await
    .expect("a second crawl must answer while the first still holds the binding");
    let failure = result.err().map(crate::Error::failure);
    assert!(
        failure
            .as_ref()
            .is_some_and(|failure| failure.message == "a crawl is running"
                && failure.kind == command_surface::FailureKind::Conflict),
        "{failure:?}"
    );
    drop(active);
    run_crawl(&mut ctx).await;
    ctx.close().await.unwrap();
}
