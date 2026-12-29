//! One local immutable core artifact, prepared under a live exported SQL snapshot.
//!
//! The dump is a PostgreSQL custom archive with native zstd at level 3;
//! `pg_restore` decompresses it. A backup records the compression jobs it
//! disables in its operation, in the transaction that pauses them; completion
//! and startup recovery re-enable only those, after the copy's sessions have
//! left, and an unowned pause is never attributed to an interrupted copy. The
//! copy job's stream owns the pause of the core compression policy, not the
//! durable hold. A reader waits for running policies before producers pause
//! or a snapshot is exported. Timescale's scheduler cancels a launched worker
//! when it consumes the disabled-job update, and the public job view does not
//! show the moment before a worker registers its session. On daemon error,
//! connection loss or stop the client reaps its admin process group before
//! closing the stream; the daemon then closes the exporter, waits for the
//! job's tagged import and dump sessions to leave and reschedules
//! compression. Startup does the same cleanup after taking the writer claim.
//! Job connection names are fixed tags derived from the hold identity; closing
//! the exporter invalidates late imports, and `pg_dump` imports before taking
//! table locks. Admission continues under those locks because batch payloads
//! use the writer's temporary scratch table, which logical dumps omit.
//!
//! A source holds publication only from queueing a batch until its
//! acknowledgment is saved, and while loading its cursor and deleting passed
//! spool files; the writer never waits for this pause inside a job. Discovery
//! finishes before producers pause. A saved binding no longer configured is a
//! kept spool only under the daemon's spool root, selected by the parser of
//! its last committed material; configured inputs without material keep their
//! declared format when their position is absent, null or the typed empty
//! cursor. Failed producer capture records `producer-snapshots.json` beside
//! `boundary.json` and stops before the dumps. Producer transfer writes and
//! dump syncs run off the async workers. Segment copies skip holes where the
//! filesystem reports data and hole ranges and otherwise copy densely; a
//! clone is truncated to the held end before hashing, and an unsupported,
//! different or incompatible filesystem falls back to the sparse copy.
use crate::{Error, Result};
use sinex_model::OperationId;
use sinex_model::backup::{File as ManifestFile, Manifest};
use sinex_store::backup::{self, Snapshot};
use sinex_transport::sparse;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Component, Path};
use tokio::sync::watch;

pub(crate) use sinex_store::backup::policy;
mod restore;
mod segment_copy;
pub(crate) use restore::restore_database;

fn file(path: &Path) -> Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .map_err(Error::from)
}

fn stopped(stop: &watch::Receiver<bool>) -> Result<()> {
    if *stop.borrow() {
        Err(Error::bad_request(
            "backup preparation stopped; its hold remains open",
        ))
    } else {
        Ok(())
    }
}

/// Create the private artifact roots before any producer can populate them.
/// A partial attempt remains there, with its hold, and cannot be silently reused.
pub(crate) fn create(path: &Path) -> Result<()> {
    if !path.is_absolute() {
        return Err(Error::bad_request(
            "backup output must be an absolute new directory",
        ));
    }
    std::fs::DirBuilder::new().mode(0o700).create(path)?;
    for directory in ["main", "keys"] {
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(path.join(directory))?;
    }
    Ok(())
}

fn record<T: serde::Serialize>(path: &Path, value: &T) -> Result<()> {
    let mut out = file(path)?;
    serde_json::to_writer_pretty(&mut out, value)?;
    out.write_all(b"\n")?;
    out.sync_all().map_err(Error::from)
}

pub(crate) fn record_boundary(output: &Path, boundary: &sinex_model::backup::Hold) -> Result<()> {
    let path = output.join("boundary.json");
    if path.exists() {
        let found: sinex_model::backup::Hold = serde_json::from_reader(File::open(path)?)?;
        if &found != boundary {
            return Err(Error::bad_request(
                "output belongs to a different backup boundary",
            ));
        }
    } else {
        record(&path, boundary)?;
    }
    File::open(output)
        .and_then(|f| f.sync_all())
        .map_err(Error::from)
}

/// A database URL split into its public part and its password, the password
/// taken from either the user information or a `password` query pair (SQLx
/// gives the query pair precedence). A plain database name has no password.
pub(crate) struct Connection {
    /// The URL without any password, or the plain database name.
    pub(crate) public: String,
    pub(crate) uri: bool,
    pub(crate) password: Option<String>,
}

pub(crate) fn split_password(database: &str) -> Result<Connection> {
    let uri = database.split_once("://").is_some_and(|(scheme, _)| {
        scheme.eq_ignore_ascii_case("postgres") || scheme.eq_ignore_ascii_case("postgresql")
    });
    if !uri {
        return Ok(Connection {
            public: database.to_owned(),
            uri: false,
            password: None,
        });
    }
    let mut url = url::Url::parse(database)
        .map_err(|error| Error::bad_value(format!("invalid PostgreSQL connection URI: {error}")))?;
    let mut password = url
        .password()
        .map(|encoded| {
            percent_encoding::percent_decode_str(encoded)
                .decode_utf8()
                .map(|password| password.into_owned())
                .map_err(|error| {
                    Error::bad_value(format!("PostgreSQL password is not UTF-8: {error}"))
                })
        })
        .transpose()?;
    if url.password().is_some() {
        url.set_password(None)
            .map_err(|()| Error::bad_value("cannot remove PostgreSQL URI password"))?;
    }
    let mut public = Vec::new();
    for (key, value) in url.query_pairs() {
        if key == "password" {
            password = Some(value.into_owned());
        } else {
            public.push((key.into_owned(), value.into_owned()));
        }
    }
    // SQLx reads form-encoded pairs; libpq only percent-decodes them. Emit
    // spaces as %20 and literal plus signs as %2B for the same effective values.
    let query = public
        .iter()
        .map(|(key, value)| {
            format!(
                "{}={}",
                percent_encoding::utf8_percent_encode(key, percent_encoding::NON_ALPHANUMERIC),
                percent_encoding::utf8_percent_encode(value, percent_encoding::NON_ALPHANUMERIC)
            )
        })
        .collect::<Vec<_>>()
        .join("&");
    url.set_query((!query.is_empty()).then_some(query.as_str()));
    Ok(Connection {
        public: url.as_str().to_owned(),
        uri: true,
        password,
    })
}

/// libpq expands a URI passed as dbname, but treats PGDATABASE as a plain name.
/// Passwords remain exclusively in the child's environment.
fn pg_command(program: &str, database: &str) -> Result<tokio::process::Command> {
    let mut command = tokio::process::Command::new(program);
    let connection = split_password(database)?;
    if !connection.uri {
        command.env("PGDATABASE", connection.public);
        return Ok(command);
    }
    command
        .env_remove("PGDATABASE")
        .arg("--dbname")
        .arg(connection.public);
    if let Some(password) = connection.password {
        command.env("PGPASSWORD", password);
    }
    Ok(command)
}

/// The search index: its rows are left out of the main dump's data and
/// rebuilt from the events after a restore.
const SEARCH_INDEX: &str = "core.search_text";
const QUERY_CURSOR_KEY: &str = "core.query_cursor_key";

async fn dump(
    snapshot: &Snapshot,
    output: &Path,
    keys: bool,
    mut stop: watch::Receiver<bool>,
) -> Result<()> {
    stopped(&stop)?;
    let name = if keys {
        "keys/data-keys.dump"
    } else {
        "main/sinex.dump"
    };
    let stderr_path = output.join(if keys {
        "keys/pg_dump.log"
    } else {
        "main/pg_dump.log"
    });
    let stderr = file(&stderr_path)?;
    let mut command = pg_command("pg_dump", snapshot.database_url())?;
    // Compress table data inside the native custom archive rather than stage
    // an uncompressed SQL copy. pg_restore owns its normal decompression.
    command
        .arg("--no-password")
        .arg("--format=custom")
        .arg("--compress=zstd:level=3")
        .arg(format!("--snapshot={}", snapshot.exported))
        .stderr(stderr)
        .stdout(file(&output.join(name))?)
        .kill_on_drop(true);
    if keys {
        command.arg("--data-only").arg("--table=privacy.data_keys");
    } else {
        command
            .arg("--exclude-table-data=privacy.data_keys")
            .arg(format!("--exclude-table-data={QUERY_CURSOR_KEY}"));
        // The search index is rebuilt from the events: a restored copy has
        // none of its rows, and the restore rewinds its position.
        command.arg(format!("--exclude-table-data={SEARCH_INDEX}"));
    }
    let mut child = command
        .spawn()
        .map_err(|e| Error::from(e).within("start pg_dump"))?;
    let status = tokio::select! {
        result = child.wait() => result?,
        _ = stop.changed() => {
            child.kill().await?;
            child.wait().await?;
            return Err(Error::bad_request("backup dump stopped; its hold remains open"));
        }
    };
    if !status.success() {
        let diagnostic = std::fs::read_to_string(&stderr_path)
            .unwrap_or_else(|error| format!("cannot read private dump diagnostic: {error}"));
        return Err(Error::bad_request(format!(
            "pg_dump failed ({status}): {}; private log {}",
            diagnostic.trim(),
            stderr_path.display(),
        )));
    }
    sync_file(&output.join(name)).await
}

async fn sync_file(path: &Path) -> Result<()> {
    tokio::fs::File::open(path)
        .await?
        .sync_all()
        .await
        .map_err(Error::from)
}

fn digest(root: &Path, relative: &str, stop: &watch::Receiver<bool>) -> Result<ManifestFile> {
    let mut input = File::open(root.join(relative))?;
    let bytes = input.metadata()?.len();
    let digest = sparse::copy(
        &mut input,
        None,
        bytes,
        || stopped(stop),
        sparse::data_range,
    )?;
    if input.metadata()?.len() != bytes {
        return Err(Error::bad_request("backup file changed while hashing"));
    }
    Ok(ManifestFile {
        path: relative.into(),
        bytes,
        blake3: digest.to_hex().to_string(),
    })
}

fn segment_path(name: &str) -> Result<&Path> {
    let path = Path::new(name);
    if name.is_empty() || !path.components().all(|c| matches!(c, Component::Normal(_))) {
        return Err(Error::bad_request(
            "backup catalog contains a non-relative segment path",
        ));
    }
    Ok(path)
}

pub(crate) async fn local_sources(
    bindings: Result<Vec<sinex_source_core::Binding>>,
    output: &Path,
) -> sinex_model::backup::ProducerSnapshot {
    let result = async {
        let bindings = bindings?;
        let cancelled = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        struct Cancel(std::sync::Arc<std::sync::atomic::AtomicBool>);
        impl Drop for Cancel {
            fn drop(&mut self) {
                self.0.store(true, std::sync::atomic::Ordering::Release);
            }
        }
        let _cancel: Cancel = Cancel(cancelled.clone());
        let destination = output.join("main/local-sources");
        let mut files = tokio::task::spawn_blocking(move || {
            let captured = sinex_sources::live::capture_backup(&bindings, &cancelled)
                .map_err(Error::internal)?;
            sinex_transport::backup::capture_tree(
                captured.directory.path(),
                &destination,
                &cancelled,
            )
            .map_err(Error::internal)
        })
        .await??;
        for file in &mut files {
            file.path = format!("main/local-sources/{}", file.path);
        }
        Ok::<_, Error>(files)
    }
    .await;
    match result {
        Ok(files) => sinex_model::backup::ProducerSnapshot {
            producer: "@daemon".into(),
            run_id: None,
            files,
            unavailable: None,
        },
        Err(reason) => sinex_model::backup::ProducerSnapshot {
            producer: "@daemon".into(),
            run_id: None,
            files: Vec::new(),
            unavailable: Some(reason.to_string()),
        },
    }
}

/// Every required producer answered exactly once.
pub(crate) fn producers_complete(
    snapshots: &[sinex_model::backup::ProducerSnapshot],
    required: &Option<Vec<String>>,
) -> bool {
    let Some(required) = required else {
        return false;
    };
    let mut missing: std::collections::BTreeSet<_> = required.iter().collect();
    missing.len() == required.len()
        && snapshots.iter().all(|s| {
            let identity = if s.producer == "@daemon" {
                s.run_id.is_none()
            } else {
                sinex_protocol::nats::valid_producer(&s.producer)
                    && s.run_id.as_deref().is_some_and(|id| {
                        uuid::Uuid::parse_str(id).is_ok_and(|u| u.get_version_num() == 7)
                    })
            };
            identity && s.unavailable.is_none() && missing.remove(&s.producer)
        })
        && missing.is_empty()
}

/// Record the boundary in `output`, and refuse a backup whose producer set
/// is incomplete before either dump or any segment copying, keeping the
/// refusal and the fixed position in `producer-snapshots.json` rather than presenting an
/// incomplete copy as a manifest.
pub(crate) fn refuse_incomplete(output: &Path, manifest: &Manifest) -> Result<()> {
    // This record survives failures and identifies the hold without claiming a complete artifact.
    record_boundary(output, &manifest.boundary)?;
    File::open(output).and_then(|f| f.sync_all())?;
    if manifest.producers_complete {
        return Ok(());
    }
    record(&output.join("producer-snapshots.json"), manifest)?;
    File::open(output).and_then(|f| f.sync_all())?;
    let unavailable = manifest
        .producer_snapshots
        .iter()
        .filter_map(|producer| {
            producer
                .unavailable
                .as_ref()
                .map(|reason| format!("{}: {reason}", producer.producer))
        })
        .collect::<Vec<_>>()
        .join("; ");
    Err(Error::bad_request(format!(
        "required producer snapshots are incomplete: {unavailable}"
    )))
}

/// Copy the backup `job` describes in this process, reading under the
/// snapshot the daemon exported for it. This runs in the client's process,
/// not the daemon's: the dumps' and the segment copy's reads are charged to
/// the client's unit and its priority, and they end when the client ends.
pub(crate) async fn copy(job: sinex_model::backup::CopyJob) -> Result<Manifest> {
    use sqlx::Connection;
    let database_url = copy_url(&job.database_url, job.boundary.id)?;
    let connection = sqlx::PgConnection::connect(&database_url)
        .await
        .map_err(|e| Error::from(e).within("backup database"))?;
    let snapshot = Snapshot::import(connection, job.snapshot, job.boundary, database_url).await?;
    if snapshot.database != job.database {
        return Err(Error::bad_request(
            "the backup snapshot belongs to a different database",
        ));
    }
    // The copy ends with this process; nothing else stops it.
    let (_stop, stop) = watch::channel(false);
    prepare(
        snapshot,
        Path::new(&job.store),
        Path::new(&job.output),
        stop,
        job.source_revision,
        job.producer_snapshots,
        job.required_producers,
    )
    .await
}

/// Populate the private artifact roots established by `create`.
pub(crate) async fn prepare(
    mut snapshot: Snapshot,
    store: &Path,
    output: &Path,
    stop: watch::Receiver<bool>,
    source_revision: String,
    producer_snapshots: Vec<sinex_model::backup::ProducerSnapshot>,
    required_producers: Option<Vec<String>>,
) -> Result<Manifest> {
    let mut manifest = Manifest {
        format: 1,
        boundary: snapshot.hold.clone(),
        database: snapshot.database.clone(),
        source_revision,
        producers_complete: producers_complete(&producer_snapshots, &required_producers),
        producer_snapshots,
        required_producers,
        files: Vec::new(),
    };
    refuse_incomplete(output, &manifest)?;
    dump(&snapshot, output, false, stop.clone()).await?;
    dump(&snapshot, output, true, stop.clone()).await?;
    let hold_id = snapshot.hold.id;
    let segments = backup::segments(snapshot.connection(), hold_id).await?;
    for segment in segments {
        stopped(&stop)?;
        let relative = segment_path(&segment.name)?.to_owned();
        let input = store.join(&relative);
        let target = output.join("main").join(&relative);
        let check = stop.clone();
        let manifest_path = format!("main/{}", relative.display());
        let copied = tokio::task::spawn_blocking(move || -> Result<ManifestFile> {
            if let Some(parent) = target.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let mut input = File::open(input)?;
            let mut out = file(&target)?;
            let digest = segment_copy::copy(&mut input, &mut out, segment.committed_end, &check)?;
            out.sync_all()?;
            if let Some(parent) = target.parent() {
                File::open(parent).and_then(|f| f.sync_all())?;
            }
            Ok(ManifestFile {
                path: manifest_path,
                bytes: segment.committed_end,
                blake3: digest.to_hex().to_string(),
            })
        })
        .await??;
        manifest.files.push(copied);
    }
    snapshot.validate_copy(&output.join("main")).await?;
    stopped(&stop)?;
    let digest_root = output.to_owned();
    let digest_stop = stop.clone();
    let dumps = tokio::task::spawn_blocking(move || -> Result<_> {
        Ok([
            digest(&digest_root, "main/sinex.dump", &digest_stop)?,
            digest(&digest_root, "keys/data-keys.dump", &digest_stop)?,
        ])
    })
    .await??;
    manifest.files.extend(dumps);
    for producer in &manifest.producer_snapshots {
        manifest.files.extend(producer.files.iter().cloned());
    }
    stopped(&stop)?;
    // Both pg_dump calls imported the same still-live snapshot of this database.
    snapshot.close().await?;
    let publish_output = output.to_owned();
    let manifest = tokio::task::spawn_blocking(move || -> Result<Manifest> {
        for directory in ["main", "keys"] {
            File::open(publish_output.join(directory)).and_then(|f| f.sync_all())?;
        }
        // Each backup part carries the same file identities and digests.
        record(&publish_output.join("main/manifest.json"), &manifest)?;
        record(&publish_output.join("keys/manifest.json"), &manifest)?;
        for directory in [publish_output.join("main"), publish_output.join("keys")] {
            File::open(directory).and_then(|f| f.sync_all())?;
        }
        record(&publish_output.join("manifest.json"), &manifest)?;
        File::open(publish_output).and_then(|f| f.sync_all())?;
        Ok(manifest)
    })
    .await??;
    Ok(manifest)
}

#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) use tests::{live_batch, recreate_restore_target};

pub(super) fn copy_url(database: &str, hold: OperationId) -> crate::Result<String> {
    let mut url = url::Url::parse(database).map_err(|e| crate::Error::bad_value(e.to_string()))?;
    let pairs: Vec<_> = url
        .query_pairs()
        .filter(|(key, _)| key != "application_name")
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect();
    url.set_query(None);
    url.query_pairs_mut()
        .extend_pairs(pairs)
        .append_pair("application_name", &policy::application(hold));
    Ok(url.to_string())
}
