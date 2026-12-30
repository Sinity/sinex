use super::*;
use measurements::{ConsumerCounts, query, save};

pub(super) fn run(events: u64, parent: &Path) -> Result<(), String> {
    let out = measurements::run_directory(parent)?;
    if bench::storage_of(&out) != "disk" {
        return Err("case benchmarks require disk storage".into());
    }
    let (built, build) = sinexd_binary_measured(&out)?;
    let work = tempfile::tempdir_in(&out).map_err(|error| error.to_string())?;
    let binary = work.path().join("sinexd");
    let store_path = work.path().join("store");
    fs::copy(built, &binary).map_err(|e| e.to_string())?;
    let mut cluster = Cluster::start(&out.join("pg"), true, &[])?;
    apply_schema(&binary, &cluster.url())?;
    cluster
        .psql("CREATE EXTENSION pg_stat_statements")
        .ok_or("pg_stat_statements is not available")?;
    save(&out, "settings.json", &measurements::settings(&cluster)?)?;
    save(&out, "environment.json", &measurements::environment(&out))?;
    // A new confirmed stream starts at the current database head. Bind it
    // before staging, then restart the same broker store for every phase.
    // Otherwise an initial snapshot marker can never acknowledge this backlog.
    let baseline = out.join("baseline");
    fs::create_dir(&baseline).map_err(|e| e.to_string())?;
    let initial = measurements::with_consumers(
        &binary,
        &cluster,
        &baseline,
        work.path(),
        &[],
        ConsumerCounts::all_new(0),
        "6G",
    )?;
    save(&baseline, "result.json", &initial)?;
    let load = LoadMonitor::start()?;
    let started = Instant::now();
    let mut phases = Vec::new();
    let mut digest = blake3::Hasher::new();
    let generator = work.path().join("generate.py");
    fs::write(&generator, include_str!("catchup.py")).map_err(|e| e.to_string())?;
    for (name, changed) in [("new", false), ("repeat", false), ("replace", true)] {
        let phase = out.join(name);
        fs::create_dir(&phase).map_err(|e| e.to_string())?;
        let input = work.path().join(format!("{name}-takeout.zip"));
        let generated = Command::new("python3")
            .arg(&generator)
            .arg(&input)
            .arg(events.to_string())
            .arg(if changed { "changed" } else { "complete" })
            .status()
            .map_err(|e| e.to_string())?;
        if !generated.success() {
            return Err("generating case input failed".into());
        }
        measurements::hash_file(&mut digest, name, &input)?;
        if changed {
            let id = query(
                &cluster,
                "SELECT to_jsonb(e.id::text) FROM core.events e WHERE event_type='video.watched' AND NOT EXISTS(SELECT 1 FROM audit.archived a WHERE a.event_id=e.id) ORDER BY e.payload->>'url' LIMIT 1",
            )?;
            let output = Command::new(&binary)
                .args([
                    "admin",
                    "request",
                    "--request",
                    &json!({
                        "operation": "rows", "request_id": id, "deadline": null,
                        "arguments": {"selection":format!("sinex:ev/{}", id.as_str().ok_or("missing archive target")?),
                            "steps":[{"verb":"archive"}]}
                    }).to_string(),
                    "--database",
                    &cluster.url(),
                    "--store",
                ])
                .arg(&store_path)
                .output()
                .map_err(|e| e.to_string())?;
            fs::write(phase.join("archive.stdout"), output.stdout).map_err(|e| e.to_string())?;
            fs::write(phase.join("archive.stderr"), output.stderr).map_err(|e| e.to_string())?;
            if !output.status.success() {
                return Err("archiving a synthetic case event failed".into());
            }
        }
        cluster
            .psql("SELECT pg_stat_statements_reset()")
            .ok_or("resetting statistics failed")?;
        let before = measurements::snapshot(&cluster)?;
        let result = stage_generated(
            &binary,
            &cluster.url(),
            work.path(),
            &[measurements::SyntheticInput {
                format: "takeout",
                path: input,
            }],
            "6G",
            &phase,
        )?;
        let accounting = &result["sources"]["google.youtube-history"]["accounting"];
        // The archived reading's record has no live reading, so reading it
        // again admits it as new; every other changed record replaces.
        let count = |key: &str| accounting[key].as_u64().unwrap_or(0);
        let admitted = if name == "repeat" { 0 } else { events };
        let repeats = if name == "repeat" { events } else { 0 };
        if count("new") + count("revised") != admitted
            || count("same") != repeats
            || (changed && count("revised") != events.saturating_sub(1))
        {
            save(&phase, "result.json", &result)?;
            return Err(format!(
                "incorrect {name} outcomes; see {}",
                phase.display()
            ));
        }
        // Replay the first generation before adding duplicates. Separate
        // live and archived rows can have the same count and different
        // payloads, record boundaries or origins.
        let replay = if name == "new" {
            let dir = phase.join("replay");
            fs::create_dir(&dir).map_err(|e| e.to_string())?;
            let report = sinexd_recorded(
                &binary,
                "6G",
                &[
                    "admin".as_ref(),
                    "replay".as_ref(),
                    "--kind".as_ref(),
                    "video.watched".as_ref(),
                    "--database".as_ref(),
                    cluster.url().as_ref(),
                    "--store".as_ref(),
                    store_path.as_os_str(),
                    "--deadline".as_ref(),
                    "none".as_ref(),
                ],
                &dir,
            )?;
            if report["readings"] != events
                || report["failures"] != 0
                || report["partial"] != false
                || report["archived"] != events
                || report["admitted"] != events
                || !same_readings(&cluster)?
            {
                return Err(format!(
                    "replay changed the generated population; see {}",
                    dir.display()
                ));
            }
            Some(report)
        } else {
            None
        };
        let expected = counts(&cluster)?;
        let consumers = measurements::with_consumers(
            &binary,
            &cluster,
            &phase,
            work.path(),
            &[],
            expected,
            "6G",
        )?;
        let after = measurements::snapshot(&cluster)?;
        save(&phase, "before.json", &before)?;
        save(&phase, "after.json", &after)?;
        save(
            &phase,
            "statements.json",
            &measurements::statements(&cluster)?,
        )?;
        save(&phase, "result.json", &result)?;
        if changed {
            // The first generated watch was explicitly archived before
            // staging. It is new, so there is no live predecessor to inherit
            // from. Verify the identity and all three fields for every watch.
            let matching = query(
                &cluster,
                "WITH live AS (
                    SELECT payload, row_number() OVER (ORDER BY payload->>'url') - 1 AS i
                    FROM core.events e WHERE e.event_type='video.watched'
                    AND NOT EXISTS(SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)
                )
                SELECT count(*) FROM live
                WHERE payload->>'url' = 'https://www.youtube.com/watch?v=synthetic' || lpad(to_hex(i),16,'0')
                AND payload->>'title' IS NOT DISTINCT FROM CASE WHEN i > 0 THEN 'Synthetic video ' || i END
                AND payload->>'channel' IS NOT DISTINCT FROM CASE WHEN i > 0 THEN 'Synthetic channel' END
                AND payload->>'channel_url' IS NOT DISTINCT FROM CASE WHEN i > 0 THEN 'https://www.youtube.com/channel/synthetic' END",
            )?;
            if matching.as_u64() != Some(admitted) {
                return Err(format!(
                    "only {matching} of {admitted} watches have the expected identity and replacement fields"
                ));
            }
        }
        phases.push(json!({"name": name, "result": result, "replay": replay, "consumers": consumers, "stages": measurements::stage_summary(&phase)?}));
    }
    let phase = out.join("derived");
    fs::create_dir(&phase).map_err(|e| e.to_string())?;
    let inputs = Mix::from_weights(1, &[1, 0, 0, 0])?.generate(work.path())?;
    measurements::hash_input(&mut digest, &inputs[0])?;
    stage_generated(&binary, &cluster.url(), work.path(), &inputs, "6G", &phase)?;
    fs::rename(phase.join("stage.stdout"), phase.join("source.stdout"))
        .map_err(|e| e.to_string())?;
    fs::rename(phase.join("stage.stderr"), phase.join("source.stderr"))
        .map_err(|e| e.to_string())?;
    let result = sinexd_recorded(
        &binary,
        "6G",
        &[
            "derive".as_ref(),
            "--json".as_ref(),
            "--database".as_ref(),
            cluster.url().as_ref(),
            "--store".as_ref(),
            store_path.as_os_str(),
            "--host".as_ref(),
            "bench".as_ref(),
        ],
        &phase,
    )?;
    let derived = query(
        &cluster,
        "SELECT json_build_object('events',count(*),'missing_parents',count(*) FILTER(WHERE EXISTS(SELECT 1 FROM unnest(core.event_parent_ids(e.id)) p(id) WHERE NOT EXISTS(SELECT 1 FROM core.events parent WHERE parent.id=p.id)))) FROM core.events e WHERE e.material_id IS NULL",
    )?;
    if derived["events"].as_u64().unwrap_or(0) == 0
        || derived["missing_parents"].as_u64() != Some(0)
    {
        return Err("derivation case did not produce valid parent links".into());
    }
    let expected = counts(&cluster)?;
    let consumers =
        measurements::with_consumers(&binary, &cluster, &phase, work.path(), &[], expected, "6G")?;
    phases.push(json!({"name": "derived", "result": result, "parents": derived, "consumers": consumers, "stages": measurements::stage_summary(&phase)?}));
    let execution_s = started.elapsed().as_secs_f64();
    let load = load.finish()?;
    let teardown_s = cluster.stop()?;
    let input_digest = digest.finalize().to_hex().to_string();
    let metrics = json!({"input_digest": input_digest, "complete": true, "events": events, "build": build, "execution_s": execution_s,
        "teardown_s": teardown_s, "phases": phases, "artifacts": out,
        "scope": "Synthetic lifecycle cases with consumer catch-up after each source phase; separate from concurrent pipeline throughput."});
    record_run(&out, "catchup", &input_digest, metrics, load.to_json())
}

fn same_readings(cluster: &Cluster) -> Result<bool, String> {
    let equal = query(cluster,
        "WITH readings AS (
           SELECT material_id,record_offset,output_index,record_hash,ts_orig,equivalence_key,payload,
             EXISTS(SELECT 1 FROM audit.archived a WHERE a.event_id=e.id) AS archived
           FROM core.events e WHERE event_type='video.watched')
         SELECT to_jsonb(NOT EXISTS (
           SELECT 1 FROM readings
           GROUP BY material_id,record_offset,output_index,record_hash,ts_orig,equivalence_key,payload
           HAVING count(*) <> 2 OR count(*) FILTER (WHERE archived) <> 1))")?;
    Ok(equal == true)
}

fn counts(cluster: &Cluster) -> Result<ConsumerCounts, String> {
    let counts = query(
        cluster,
        "SELECT json_build_object('events',(SELECT count(*) FROM core.events WHERE event_type <> 'source.coverage'), 'live',(SELECT coalesce(sum(events),0) FROM core.source_counts WHERE source <> 'source.observation'), 'visible',(SELECT count(*) FROM core.events e WHERE e.event_type <> 'source.coverage' AND NOT EXISTS(SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)), 'changes',(SELECT count(*) FROM audit.archive_changes), 'failures',(SELECT count(*) FROM raw.failures))",
    )?;
    if counts["live"] != counts["visible"] || counts["failures"].as_u64() != Some(0) {
        return Err("case counts do not match stored rows".into());
    }
    let events = counts["events"].as_u64().ok_or("missing event count")?;
    Ok(ConsumerCounts {
        events,
        live: counts["live"].as_u64().ok_or("missing live count")?,
        messages: events + counts["changes"].as_u64().ok_or("missing change count")?,
    })
}
