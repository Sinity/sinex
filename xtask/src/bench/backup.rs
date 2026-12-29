//! Exercise the client and both dump archives on disposable services.
//! Only the manifest totals and timings survive the generated fixture.
use super::*;
use measurements::query;

fn checked(command: &mut Command) -> Result<Vec<u8>, String> {
    let output = command.output().map_err(|e| e.to_string())?;
    if !output.status.success() {
        return Err(format!(
            "backup benchmark: {}",
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    Ok(output.stdout)
}

// Stream in commit order. A count alone cannot detect an exchanged reading
// or a payload on the wrong occurrence.
fn population(cluster: &Cluster) -> Result<blake3::Hash, String> {
    use std::process::Stdio;
    let mut child = Command::new("psql").arg("-h").arg(cluster.socket.path())
        .args(["-X","-U","sinex","-v","ON_ERROR_STOP=1","-qAtc",
            "COPY (SELECT commit_seq,id,event_type,payload FROM core.events WHERE event_type <> 'source.coverage' ORDER BY commit_seq,id) TO STDOUT", "sinex"])
        .stdout(Stdio::piped()).spawn().map_err(|e| e.to_string())?;
    let mut hasher = blake3::Hasher::new();
    let copied = std::io::copy(&mut child.stdout.take().expect("piped output"), &mut hasher);
    let status = child.wait().map_err(|e| e.to_string())?;
    copied.map_err(|e| e.to_string())?;
    if !status.success() {
        return Err("could not read backup benchmark events".into());
    }
    Ok(hasher.finalize())
}

pub(super) fn round_trip(
    binary: &Path,
    runtime: &Path,
    work: &Path,
    source: &Cluster,
    events: u64,
) -> Result<Value, String> {
    let expected = population(source)?;
    let artifact = work.join("backup");
    let start = Instant::now();
    let bytes = checked(
        Command::new(binary.with_file_name("sinexctl"))
            .arg("--endpoint")
            .arg(format!("unix:{}", runtime.join("api.sock").display()))
            .arg("--token-file")
            .arg(runtime.join("operator.token"))
            .args(["backup", "prepare", "--to"])
            .arg(&artifact),
    )?;
    let prepare_s = start.elapsed().as_secs_f64();
    let reply: Value = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
    let files = reply["artifact"]["files"]
        .as_array()
        .ok_or("missing backup manifest")?;
    let bytes = files
        .iter()
        .try_fold(0_u64, |sum, file| sum.checked_add(file["bytes"].as_u64()?))
        .ok_or("invalid manifest lengths")?;
    let mut restored = Cluster::start(&work.join("restore"), true, &[])?;
    let url = restored.url();
    checked(Command::new(binary).args([
        "admin",
        "prepare-database",
        "--database",
        &url,
        "--owner",
        "sinex",
    ]))?;
    let start = Instant::now();
    checked(
        Command::new(binary)
            .args(["admin", "restore-database", "--database", &url, "--from"])
            .arg(&artifact),
    )?;
    let restore_s = start.elapsed().as_secs_f64();
    let count = query(
        &restored,
        "SELECT count(*) FROM core.events WHERE event_type <> 'source.coverage'",
    )?;
    if count.as_u64() != Some(events) || population(&restored)? != expected {
        return Err("restored event count, order or payload changed".into());
    }
    restored.stop()?;
    Ok(
        json!({"prepare_s":prepare_s, "restore_s":restore_s, "manifest_bytes":bytes, "files":files.len(), "restored_events":events, "population_blake3":expected.to_hex().to_string()}),
    )
}

#[cfg(test)]
mod tests;
