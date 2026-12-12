//! Restore the two database archives into a fresh, prepared database.
use super::{Error, Result, pg_command};
use sqlx::{Connection, PgConnection};
use std::fs::File;
use std::path::Path;

/// The operator verifies the archive pair and restores the other files separately.
/// Only the cursor signing key is local to the restored database's history.
pub(crate) async fn restore_database(database: &str, from: &Path) -> Result<()> {
    let main = File::open(from.join("main/sinex.dump"))?;
    let keys = File::open(from.join("keys/data-keys.dump"))?;
    let mut conn = PgConnection::connect(database).await?;
    if !sinex_store::writer_lock::try_claim(&mut conn).await? {
        return Err(Error::bad_request("stop the Sinex writer before restoring"));
    }
    let fresh: bool = sqlx::query_scalar("SELECT to_regnamespace('core') IS NULL")
        .fetch_one(&mut conn)
        .await?;
    if !fresh {
        return Err(Error::bad_request(
            "database restore requires a newly created database prepared with the Sinex extensions and roles",
        ));
    }

    sqlx::query("SELECT public.timescaledb_pre_restore()")
        .execute(&mut conn)
        .await?;
    restore_archive(database, main, "main/sinex.dump", false).await?;
    // Older archives contain a key. Replace it before proceeding to the keys
    // archive. New archives have the table definition and no key row.
    sqlx::query(
        "INSERT INTO core.query_cursor_key (id, secret)
         VALUES (true, decode(replace(gen_random_uuid()::text || gen_random_uuid()::text, '-', ''), 'hex'))
         ON CONFLICT (id) DO UPDATE SET secret = excluded.secret",
    )
    .execute(&mut conn)
    .await?;
    restore_archive(database, keys, "keys/data-keys.dump", true).await?;
    sqlx::query("SELECT public.timescaledb_post_restore()")
        .execute(&mut conn)
        .await?;
    conn.close().await?;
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
