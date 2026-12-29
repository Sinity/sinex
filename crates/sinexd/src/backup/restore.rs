//! Restore the two database archives into a fresh, prepared database.
use super::{Error, Manifest, Result, pg_command, producers_complete};
use sinex_store::backup::{CaptureInventory, Restore};
use std::fs::File;
use std::io::{BufReader, Seek};
use std::path::Path;

const MAIN: &str = "main/sinex.dump";
const KEYS: &str = "keys/data-keys.dump";

/// The archive owner checks the entire pair. PostgreSQL needs read access
/// to the manifests, segment prefixes and both database archives.
pub(crate) async fn restore_database(
    database: &str,
    from: &Path,
    inventory: Option<CaptureInventory<'_>>,
) -> Result<()> {
    let segments_root = from.join("main");
    let from = from.to_owned();
    let (manifest, main, keys) = tokio::task::spawn_blocking(move || archives(&from)).await??;
    let mut restore = Restore::begin(database).await?;
    restore_archive(database, main, MAIN, false).await?;
    restore_archive(database, keys, KEYS, true).await?;
    restore.verify(&manifest, &segments_root, inventory).await?;
    restore.finish().await?;
    Ok(())
}

/// Verify the handles passed to pg_restore, without reopening a path
/// between verification and import.
fn checked_file(root: &Path, name: &str) -> Result<(File, u64, blake3::Hash)> {
    let path = root.join(name);
    let mut file = File::open(&path).map_err(|e| Error::file(&path, e))?;
    let mut hash = blake3::Hasher::new();
    let bytes = std::io::copy(&mut file, &mut hash)?;
    file.rewind()?;
    Ok((file, bytes, hash.finalize()))
}

fn archives(root: &Path) -> Result<(Manifest, File, File)> {
    let (main, _, identity) = checked_file(root, "main/manifest.json")?;
    if checked_file(root, "keys/manifest.json")?.2 != identity {
        return Err(Error::bad_request("the two backup manifests differ"));
    }
    let manifest: Manifest = serde_json::from_reader(BufReader::new(main))?;
    if manifest.format != 1 {
        return Err(Error::bad_request("unsupported backup manifest format"));
    }
    if !manifest.producers_complete
        || !producers_complete(&manifest.producer_snapshots, &manifest.required_producers)
    {
        return Err(Error::bad_request(
            "required producer snapshots are incomplete",
        ));
    }
    let dump = |name: &str| -> Result<File> {
        let mut records = manifest.files.iter().filter(|f| f.path == name);
        let Some(expected) = records.next() else {
            return Err(Error::bad_request(format!("backup manifest lacks {name}")));
        };
        if records.next().is_some() {
            return Err(Error::bad_request(format!(
                "backup manifest repeats {name}"
            )));
        }
        let (file, bytes, hash) = checked_file(root, name)?;
        if bytes != expected.bytes || hash.to_hex().as_str() != expected.blake3 {
            return Err(Error::bad_request(format!(
                "{name} differs from the backup manifest"
            )));
        }
        Ok(file)
    };
    let main = dump(MAIN)?;
    let keys = dump(KEYS)?;
    Ok((manifest, main, keys))
}

async fn restore_archive(database: &str, archive: File, name: &str, keys: bool) -> Result<()> {
    let mut command = pg_command("pg_restore", database)?;
    command
        .args(["--no-password", "--exit-on-error"])
        .stdin(archive)
        .kill_on_drop(true);
    if keys {
        command.arg("--data-only");
    }
    let status = command
        .status()
        .await
        .map_err(|error| Error::from(error).within("run pg_restore"))?;
    if !status.success() {
        return Err(Error::bad_request(format!(
            "pg_restore failed for {name} ({status}); restore again into a fresh database"
        )));
    }
    Ok(())
}
