//! Restore the two database archives into a fresh, prepared database.
use super::{Error, Result, pg_command};
use sinex_store::backup::Restore;
use std::fs::File;
use std::path::Path;

/// The operator verifies the archive pair and restores the other files separately.
/// Only the cursor signing key is local to the restored database's history.
pub(crate) async fn restore_database(database: &str, from: &Path) -> Result<()> {
    let main = File::open(from.join("main/sinex.dump"))?;
    let keys = File::open(from.join("keys/data-keys.dump"))?;
    let restore = Restore::begin(database).await?;
    restore_archive(database, main, "main/sinex.dump", false).await?;
    restore_archive(database, keys, "keys/data-keys.dump", true).await?;
    restore.finish().await?;
    Ok(())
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
