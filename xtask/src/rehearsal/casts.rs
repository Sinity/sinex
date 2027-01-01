//! Paired measurements inside a disposable Sinex lab. Only the candidate's
//! authorized material reader sees the snapshot. Both writers start empty.
use super::*;
use crate::bench::measurements::consumer_sources;

#[derive(clap::Args, Debug)]
pub(crate) struct Options {
    /// Prebuilt sinexd for comparison, with spans or individual frames.
    #[arg(long)]
    baseline: PathBuf,
    /// Prebuilt candidate sinexd, beside the matching sinexctl.
    #[arg(long)]
    candidate: PathBuf,
    /// Use text.cast and graphics.cast in a fresh private cluster, without a snapshot.
    #[arg(long, conflicts_with = "scan")]
    recordings: Option<PathBuf>,
    /// Maximum number of single-material recordings to inspect.
    #[arg(long, default_value_t = 128)]
    scan: u32,
}

pub(crate) fn execute(options: Options) -> Result {
    let report = if let Some(source) = &options.recordings {
        let scratch = tempfile::tempdir().map_err(io)?;
        let casts = recordings(scratch.path(), source)?;
        let server = devkit::pg::Server::open(
            &crate::database::cluster_options(),
            &scratch.path().join("postgresql"),
        )?;
        // Match the roles used in the lab. Only this empty, private cluster
        // is reachable on the newly allocated socket.
        server.ensure_roles(&["sinex", "postgres"])?;
        server.sql("postgres", "ALTER ROLE postgres SUPERUSER")?;
        server.sql("postgres", "CREATE DATABASE sinex OWNER sinex")?;
        measure_pair(server.socket(), &options, casts)?
    } else {
        with_snapshot(
            "sinex,text_baseline,text_candidate,graphics_baseline,graphics_candidate",
            |dir, store| compare(dir, store, &options),
        )?
    };
    println!("{report}");
    Ok(())
}

fn fingerprint(binary: &Path) -> Result<String> {
    if !binary.is_absolute() {
        return Err("supply absolute paths to prebuilt binaries".into());
    }
    let mut hash = blake3::Hasher::new();
    hash.update_reader(fs::File::open(binary).map_err(io)?)
        .map_err(io)?;
    Ok(hash.finalize().to_hex().to_string())
}

// Data errors can quote the rejected value. Retain the parser's category and
// position without passing private payloads through the error channel.
fn invalid_json(phase: &str) -> impl FnOnce(serde_json::Error) -> String + '_ {
    move |error| {
        format!(
            "{phase}: {:?} at line {}, column {}",
            error.classify(),
            error.line(),
            error.column()
        )
    }
}

fn io(err: std::io::Error) -> String {
    format!("cast rehearsal I/O: {}", err.kind())
}

fn url(dir: &Path, db: &str, user: &str) -> String {
    format!("postgresql:///{db}?host={}&user={user}", dir.display())
}

fn compare(dir: &Path, store: &Path, options: &Options) -> Result<Value> {
    let snapshot = url(dir, "sinex", "sinex");
    checked(
        Command::new(&options.candidate).args(["admin", "upgrade", "--database", &snapshot]),
        "snapshot upgrade",
    )?;
    let casts = with_daemon(
        &options.candidate,
        &snapshot,
        store,
        dir,
        |socket, token| select(dir, options, socket, token),
    )?;
    measure_pair(dir, options, casts)
}

fn measure_pair(dir: &Path, options: &Options, casts: [(&str, Cast); 2]) -> Result<Value> {
    let baseline = fingerprint(&options.baseline)?;
    let candidate = fingerprint(&options.candidate)?;
    if baseline == candidate {
        return Err("baseline and candidate are identical".into());
    }
    let mut report = json!({"baseline_blake3":baseline,"candidate_blake3":candidate,
        "cache":"warm input, fresh database and store per run; shared lab PostgreSQL",
        "graphics_rule":"at least 10% of output bytes in Kitty graphics or iTerm inline images",
        "order":["text_baseline","text_candidate","graphics_candidate","graphics_baseline"]});
    for (case, cast) in casts {
        let mut arms = [
            ("baseline", &options.baseline),
            ("candidate", &options.candidate),
        ];
        if case == "graphics" {
            arms.reverse();
        }
        report[case] = json!({"material":cast.material.id,"blob":cast.material.blob,
            "bytes":cast.material.length,"frames":cast.stats.frames,
            "output_bytes":cast.stats.output,"graphics_bytes":cast.stats.graphics});
        for (arm, binary) in arms {
            let db = format!("{case}_{arm}");
            report[case][arm] = measure_arm(dir, &db, binary, &cast, arm == "candidate")
                .map_err(|error| format!("{db}: {error}"))?;
        }
    }
    Ok(report)
}

fn with_daemon<T>(
    binary: &Path,
    database: &str,
    store: &Path,
    dir: &Path,
    run: impl FnOnce(&Path, &Path) -> Result<T>,
) -> Result<T> {
    let runtime = tempfile::tempdir_in(dir).map_err(io)?;
    let token = runtime.path().join("operator.token");
    fs::write(
        &token,
        fs::read("/proc/sys/kernel/random/uuid").map_err(io)?,
    )
    .map_err(io)?;
    let catalog = checked(Command::new(binary).args(["admin", "catalog"]), "catalog")?;
    let catalog: Value =
        serde_json::from_slice(&catalog).map_err(invalid_json("invalid catalog"))?;
    let config = runtime.path().join("sources.json");
    fs::write(
        &config,
        consumer_sources(&catalog, &Default::default())?.to_string(),
    )
    .map_err(io)?;
    run_daemon(
        binary,
        database,
        store,
        runtime.path(),
        Some(&config),
        |socket| run(socket, &token),
    )
}

#[derive(serde::Deserialize)]
struct Material {
    id: String,
    blob: String,
    length: u64,
}
struct Cast {
    material: Material,
    stats: Stats,
    path: PathBuf,
}

impl Cast {
    // Both arms stage the same bytes, even if a source changes during the run.
    fn freeze(
        dir: &Path,
        case: &str,
        material: Material,
        stats: Stats,
        bytes: &[u8],
    ) -> Result<Self> {
        let path = dir.join(case).join("session.cast");
        fs::create_dir(dir.join(case)).map_err(io)?;
        fs::write(&path, bytes).map_err(io)?;
        Ok(Self {
            material,
            stats,
            path,
        })
    }
}

fn recordings(dir: &Path, source: &Path) -> Result<[(&'static str, Cast); 2]> {
    use std::io::Read;
    let read = |case: &'static str| -> Result<_> {
        const MAX: u64 = 8 << 20;
        let mut bytes = Vec::new();
        fs::File::open(source.join(format!("{case}.cast")))
            .map_err(io)?
            .take(MAX + 1)
            .read_to_end(&mut bytes)
            .map_err(io)?;
        if bytes.len() as u64 > MAX {
            return Err(format!("{case} recording exceeds 8 MiB"));
        }
        let stats = inspect(&bytes)?.ok_or_else(|| format!("incomplete {case} recording"))?;
        if (case == "text" && stats.graphics != 0)
            || (case == "graphics" && stats.graphics * 10 < stats.output)
        {
            return Err(format!("wrong recording class for {case}"));
        }
        let material = Material {
            id: case.into(),
            blob: format!("blake3:{}", blake3::hash(&bytes).to_hex()),
            length: bytes.len() as u64,
        };
        Ok((case, Cast::freeze(dir, case, material, stats, &bytes)?))
    };
    Ok([read("text")?, read("graphics")?])
}

fn select(
    dir: &Path,
    options: &Options,
    socket: &Path,
    token: &Path,
) -> Result<[(&'static str, Cast); 2]> {
    let selection = format!("SELECT coalesce(json_agg(t ORDER BY id DESC),'[]') FROM (
        SELECT m.id,m.blob,m.length FROM raw.material_state m
        JOIN core.blobs b ON b.hash=m.blob AND b.status='present'
        WHERE m.parser='asciinema-cast' AND m.status='live'
        AND m.previous_part_id IS NULL AND m.part_index=0
        AND m.manifest->>'file_offset'='0' AND NOT (m.manifest ?| ARRAY['kept','records'])
        AND m.length BETWEEN 131072 AND 8388608
        AND NOT EXISTS (SELECT FROM raw.materials n WHERE n.input_id=m.input_id AND n.previous_part_id=m.id)
        AND EXISTS (SELECT FROM core.live_locations l WHERE l.material_id=m.id AND l.event_type='terminal.session')
        AND NOT EXISTS (SELECT FROM raw.failures f WHERE f.material_id=m.id)
        ORDER BY m.id DESC LIMIT {}) t", options.scan);
    let rows = sql(dir, &selection, "retained cast selection")?;
    let materials: Vec<Material> =
        serde_json::from_value(rows).map_err(invalid_json("invalid cast metadata"))?;
    let mut text = None;
    let mut graphics = None;
    let mut inspected = 0;
    let mut incomplete = 0;
    for material in materials {
        inspected += 1;
        let bytes = checked(
            Command::new(options.candidate.with_file_name("sinexctl"))
                .arg(format!("sinex:material/{}", material.id))
                .args([
                    "read",
                    "--view=raw",
                    "--deadline",
                    "60000",
                    "--endpoint",
                    &format!("unix:{}", socket.display()),
                    "--token-file",
                ])
                .arg(token),
            "authorized material read",
        )?;
        if bytes.len() as u64 != material.length
            || format!("blake3:{}", blake3::hash(&bytes).to_hex()) != material.blob
        {
            return Err("retained cast digest or length mismatch".into());
        }
        let Some(stats) = inspect(&bytes)? else {
            incomplete += 1;
            continue;
        };
        let (case, slot) = if stats.graphics == 0 && text.is_none() {
            ("text", &mut text)
        } else if stats.graphics * 10 >= stats.output && graphics.is_none() {
            ("graphics", &mut graphics)
        } else {
            continue;
        };
        *slot = Some((case, Cast::freeze(dir, case, material, stats, &bytes)?));
        if text.is_some() && graphics.is_some() {
            break;
        }
    }
    match (text, graphics) {
        (Some(t), Some(g)) => Ok([t, g]),
        (t, g) => Err(format!(
            "retained cast selection incomplete: inspected={inspected} incomplete={incomplete} text={} graphics={}",
            t.is_some(),
            g.is_some()
        )),
    }
}

#[derive(Debug)]
struct Stats {
    frames: u64,
    output: usize,
    graphics: usize,
}

// Require the exit record: a valid prefix of an open recording is not a
// complete workload. Graphics escape sequences can span output frames.
fn inspect(bytes: &[u8]) -> Result<Option<Stats>> {
    let mut lines = std::str::from_utf8(bytes)
        .map_err(|error| format!("invalid cast UTF-8: {error}"))?
        .lines();
    let header: Value = serde_json::from_str(lines.next().ok_or("empty cast")?)
        .map_err(invalid_json("invalid cast header"))?;
    if header["version"] != 3 {
        return Ok(None);
    }
    let mut frames = 0;
    let mut output = String::new();
    let mut ended = false;
    for line in lines
        .map(str::trim)
        .filter(|l| !l.starts_with('#') && !l.is_empty())
    {
        if ended {
            return Err("cast contains records after exit".into());
        }
        let (_, code, data): (serde_json::Number, String, Value) =
            serde_json::from_str(line).map_err(invalid_json("invalid cast frame"))?;
        frames += 1;
        if code == "o" {
            output.push_str(data.as_str().ok_or("non-text output frame")?)
        }
        ended = code == "x";
    }
    if !ended || output.is_empty() {
        return Ok(None);
    }
    let mut rest = output.as_str();
    let mut graphics = 0;
    while let Some(at) = rest.find('\x1b') {
        rest = &rest[at + 1..];
        let image = rest.starts_with("_G") || rest.starts_with("]1337;File=");
        // Sixel and other DCS controls cannot establish a text-only sample.
        if rest.starts_with('P') {
            return Ok(None);
        }
        if image {
            let Some(end) = rest.find(['\x1b', '\x07']) else {
                return Ok(None);
            };
            let terminator = if rest[end..].starts_with("\x1b\\") {
                2
            } else if rest[end..].starts_with('\x07') {
                1
            } else {
                return Ok(None);
            };
            graphics += 1 + end + terminator;
            rest = &rest[end + terminator..];
        }
    }
    Ok(Some(Stats {
        frames,
        output: output.len(),
        graphics,
    }))
}

// Every process we wait on, including psql and the local broker, contributes.
// The lab's PostgreSQL server is a separate process, outside this counter.
fn child_ticks() -> Result<u64> {
    let stat = fs::read_to_string("/proc/self/stat").map_err(io)?;
    let mut fields = stat
        .rsplit_once(") ")
        .ok_or("invalid process statistics")?
        .1
        .split_whitespace()
        .skip(13);
    let mut ticks = || {
        fields
            .next()
            .ok_or("missing child CPU ticks")?
            .parse::<u64>()
            .map_err(|error| format!("invalid child CPU ticks: {error}"))
    };
    Ok(ticks()? + ticks()?)
}

fn storage(dir: &Path, db: &str) -> Result<Value> {
    sql_in(
        dir,
        db,
        "SELECT json_build_object(
        'cluster_wal',pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0'),
        'database',pg_database_size(current_database()),
        'tables',sum(pg_table_size(c.oid)), 'indexes',sum(pg_indexes_size(c.oid)),
        'search_table',pg_table_size('core.search_text'),
        'search_indexes',pg_indexes_size('core.search_text'))
        FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE c.relkind='r' AND n.nspname NOT IN ('pg_catalog','information_schema','pg_toast')",
        "storage counters",
    )
}

fn counters(dir: &Path, db: &str) -> Result<Value> {
    let query = "SELECT json_build_object(
        'sessions',count(*) FILTER (WHERE event_type='terminal.session'),
        'output',count(*) FILTER (WHERE event_type='terminal.output'),
        'span_frames',sum((payload->>'events')::bigint) FILTER (WHERE event_type='terminal.output'),
        'screen',count(*) FILTER (WHERE event_type='terminal.screen'),
        'events',count(*),
        'failures',(SELECT count(*) FROM raw.failures),
        'cast_bytes',(SELECT sum(length) FROM raw.materials WHERE parser='asciinema-cast'),
        'search_modes',(SELECT json_object_agg(name,search) FROM registry.event_types
            WHERE name IN ('terminal.output','terminal.screen')),
        'search_indexes',(SELECT json_agg(indexdef ORDER BY indexname) FROM pg_indexes
            WHERE schemaname='core' AND tablename='search_text'),
        'search_rows',(SELECT count(*) FROM core.search_text s JOIN core.events e ON e.id=s.event_id
            WHERE e.event_type IN ('terminal.screen','terminal.output')),
        'search_text_multiset_sha256',(SELECT encode(sha256(string_agg(h, ''::bytea ORDER BY h)), 'hex')
            FROM (SELECT sha256(convert_to(s.text,'UTF8')) h FROM core.search_text s JOIN core.events e ON e.id=s.event_id
              WHERE e.event_type IN ('terminal.screen','terminal.output')) hits),
        'search_bytes',(SELECT coalesce(sum(octet_length(s.text)),0) FROM core.search_text s JOIN core.events e ON e.id=s.event_id
            WHERE e.event_type IN ('terminal.screen','terminal.output')))
        FROM core.events";
    sql_in(dir, db, query, "cast admission and search")
}

fn catch_up(dir: &Path, db: &str) -> Result {
    let started = Instant::now();
    loop {
        let query = "SELECT to_json(coalesce((SELECT commit_seq FROM core.consumer_positions WHERE consumer='read.search_text'),0)
            >= (SELECT value FROM core.counters WHERE name='commit_seq'))";
        let caught_up = sql_in(dir, db, query, "search progress")?;
        if caught_up == true {
            return Ok(());
        }
        if started.elapsed() > Duration::from_secs(300) {
            return Err("search catch-up timeout".into());
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn measure_arm(dir: &Path, db: &str, binary: &Path, cast: &Cast, candidate: bool) -> Result<Value> {
    checked(
        Command::new("psql").arg("-h").arg(dir).args([
            "-X",
            "-U",
            "postgres",
            "-d",
            "sinex",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            &format!("CREATE DATABASE {db} TEMPLATE template0 OWNER sinex"),
        ]),
        "create fresh database",
    )?;
    let database = url(dir, db, "sinex");
    checked(
        Command::new(binary).args([
            "admin",
            "prepare-database",
            "--owner",
            "sinex",
            "--database",
            &url(dir, db, "postgres"),
        ]),
        "prepare database",
    )?;
    checked(
        Command::new(binary).args(["admin", "schema", "--database", &database]),
        "create schema",
    )?;
    let store = dir.join(db);
    fs::create_dir(&store).map_err(io)?;
    let before = storage(dir, db)?;
    let cpu = child_ticks()?;
    let started = Instant::now();
    checked(
        Command::new(binary)
            .args(["admin", "stage", "--database", &database, "--store"])
            .arg(&store)
            .args(["--host", "bench", "--zone", "UTC", "--parser", "asciinema"])
            .arg(&cast.path),
        "cast admission",
    )?;
    let stage = started.elapsed();
    let derived = checked(
        Command::new(binary)
            .args(["derive", "--json", "--database", &database, "--store"])
            .arg(&store)
            .args(["--host", "bench", "--zone", "UTC"]),
        "derive",
    )?;
    let derive = started.elapsed() - stage;
    let result: Value =
        serde_json::from_slice(&derived).map_err(invalid_json("invalid derivation metrics"))?;
    if result["derivations"]
        .as_object()
        .ok_or("missing derivations")?
        .values()
        .any(|d| d["failed"] != 0)
    {
        return Err("derivation failed".into());
    }
    with_daemon(binary, &database, &store, dir, |_, _| catch_up(dir, db))?;
    let wall = started.elapsed().as_secs_f64();
    let ticks = child_ticks()? - cpu;
    let after = storage(dir, db)?;
    let counts = counters(dir, db)?;
    validate(&counts, cast, candidate)?;
    let mut bytes = json!({});
    let mut per_gb = json!({});
    for key in [
        "cluster_wal",
        "database",
        "tables",
        "indexes",
        "search_table",
        "search_indexes",
    ] {
        let diff = after[key].as_i64().ok_or("invalid storage counter")?
            - before[key]
                .as_i64()
                .ok_or("invalid initial storage counter")?;
        bytes[key] = json!(diff);
        per_gb[key] = json!(diff as f64 * 1e9 / cast.material.length as f64);
    }
    let events = counts["events"].as_u64().ok_or("missing event count")?;
    Ok(
        json!({"counts":counts,"byte_deltas":bytes,"bytes_per_input_gb":per_gb,
        "stage_s":stage.as_secs_f64(),"derive_s":derive.as_secs_f64(),
        "search_including_daemon_start_stop_s":wall-stage.as_secs_f64()-derive.as_secs_f64(),
        "wall_s":wall,"child_cpu_ticks_excluding_postgres":ticks,
        "events_per_s":events as f64/wall,"input_bytes_per_s":cast.material.length as f64/wall,
        "wal_bytes_per_event":bytes["cluster_wal"].as_f64().ok_or("invalid WAL counter")?/events as f64,
        "derive_peak_rss_mb":result["peak_rss_mb"].as_f64().ok_or("missing derive peak RSS")?,
        "screen_compute_s":result["derivations"]["terminal.screen"]["compute_s"].as_f64()}),
    )
}

fn validate(counts: &Value, cast: &Cast, candidate: bool) -> Result {
    if counts["failures"] != 0
        || counts["sessions"] != 1
        || counts["cast_bytes"] != cast.material.length
        || counts["output"].as_u64().is_none_or(|v| v == 0)
        || counts["search_indexes"]
            .as_array()
            .is_none_or(Vec::is_empty)
        || !counts["search_modes"]["terminal.output"].is_string()
    {
        return Err("incomplete cast admission or search index configuration".into());
    }
    if !counts["span_frames"].is_null() {
        if candidate || counts["span_frames"] != cast.stats.frames || counts["screen"] != 0 {
            return Err("unexpected or incomplete recording spans".into());
        }
    } else if counts["output"] != cast.stats.frames
        || counts["screen"].as_u64().is_none_or(|v| v == 0)
        || counts["search_bytes"].as_u64().is_none_or(|v| v == 0)
    {
        return Err("incomplete frame, screen or search results".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests;
