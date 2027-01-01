//! `sinexd admin`: administration that needs the database but not the running
//! daemon, and declared operations run locally.
use crate::{Error, Result};
use crate::{api, catalog, derivation_runner::Catalog, reader_context};
use clap::Subcommand;
use sinex_protocol::domain::{DomainRequest, Replay, Stage, Unlock};
use std::path::PathBuf;

mod drain;

pub(crate) fn emit(text: &str) {
    sinex_commands::emit("sinexd", text);
}

#[derive(Subcommand)]
pub(crate) enum Admin {
    /// Read-only checks that work without a running daemon.
    Diagnostics {
        #[command(subcommand)]
        command: crate::diagnostics::Command,
    },
    /// Check the installed schema, or create it in an empty database.
    /// An older schema requires `sinexd admin upgrade`.
    Schema {
        #[arg(long)]
        database: String,
        #[arg(long = "kind-prefix")]
        kind_prefixes: Vec<String>,
    },
    /// With the daemon stopped, copy a sealed segment's surviving
    /// extents into the active file. Open backups keep the old file.
    CompactSegment {
        #[arg(long)]
        database: String,
        #[arg(long)]
        root: PathBuf,
        #[arg(long)]
        segment: String,
    },
    /// Upgrade an older schema to this build's version in one transaction,
    /// with sinexd stopped; refuses while a writer holds the database.
    Upgrade {
        #[arg(long)]
        database: String,
        #[arg(long = "kind-prefix")]
        kind_prefixes: Vec<String>,
    },
    /// As the database superuser: create the extensions and roles the schema
    /// needs, and give `owner` the roles. The owner then applies the schema.
    PrepareDatabase {
        #[arg(long)]
        database: String,
        #[arg(long)]
        owner: String,
    },
    /// Print every source and derivation as JSON, for the NixOS module's
    /// generated options (`nix/catalog.json`).
    Catalog {
        /// Check the declarations with the daemon's source profiles.
        #[arg(long)]
        sources: Option<PathBuf>,
    },
    /// Copy a backup under the copy job the daemon started, read as JSON from
    /// standard input; print the manifest. `sinexctl backup prepare` runs it
    /// while it holds the daemon's snapshot open.
    BackupCopy,
    /// Restore a verified backup pair's database archives into a fresh,
    /// prepared database as the PostgreSQL superuser, with sinexd stopped.
    RestoreDatabase {
        #[arg(long)]
        database: String,
        #[arg(long)]
        from: PathBuf,
        /// Write closed capture digests to a new private JSONL file.
        #[arg(long, requires_all = ["realm_root", "capture_host"])]
        capture_inventory: Option<PathBuf>,
        #[arg(long, requires = "capture_inventory")]
        realm_root: Option<PathBuf>,
        #[arg(long, requires = "capture_inventory")]
        capture_host: Option<String>,
    },
    /// With sinexd and the producer stopped, drain one local line spool
    /// and verify it is ready for rollback to the previous capture format.
    DrainSpool(drain::Args),
    /// With sinexd stopped, accept all existing records and future activity
    /// for one exact binding listed as following=false by status.
    AcceptWholeHistory {
        /// Preview the scope and any visible Chromium visit overlap without accepting.
        #[arg(long)]
        dry_run: bool,
        #[arg(long)]
        database: String,
        binding: String,
    },
    /// With sinexd stopped, close the unfinished version switch of
    /// `derivation` as stopped early, releasing the hold on its keys. For a
    /// switch that cannot finish archiving its previous outputs: those not
    /// yet archived stay live until their keys are recomputed.
    AbandonSwitch {
        #[arg(long)]
        database: String,
        derivation: String,
    },
    /// Print the NATS server `authorization` block: the daemon user with full
    /// access and one user per producer limited to its own subjects. Passwords
    /// are read from files, so they never pass through the Nix store, and the
    /// block holds only their bcrypt hashes.
    NatsAuthorization {
        #[arg(long)]
        producer_grants: Option<PathBuf>,
        #[arg(long, default_value = "sinex")]
        subject_root: String,
        #[arg(long, default_value = "sinexd")]
        daemon_user: String,
        #[arg(long)]
        daemon_password_file: PathBuf,
        /// `name=password-file`; repeatable.
        #[arg(long = "producer")]
        producers: Vec<String>,
    },
    /// A complete typed request (`request --request JSON`) or a declared
    /// command (`replay`, `tombstone`, `stage`, …), run locally against the
    /// database and content store without the daemon, with the operator's
    /// access: `sinexd admin <command> [arguments] --database URL --store DIR`.
    /// It is the same code the daemon's API runs.
    #[command(external_subcommand)]
    Table(Vec<String>),
}

async fn schema(database: &str, mappings: Vec<String>, upgrade: bool) -> Result<()> {
    use sqlx::Connection;
    let mut kind_prefixes = sinex_schema::kinds::KindPrefixes::default();
    for mapping in mappings {
        let (prefix, producer) = mapping
            .split_once('=')
            .ok_or_else(|| Error::bad_request("--kind-prefix needs polylogue=PRODUCER"))?;
        if prefix != "polylogue" || !sinex_protocol::nats::valid_producer(producer) {
            return Err(Error::bad_request("invalid kind prefix"));
        }
        kind_prefixes
            .prefixes
            .insert(prefix.into(), producer.into());
    }
    let mut connection = sqlx::PgConnection::connect(database).await?;
    let applied = if upgrade {
        sinex_schema::apply_with_kind_prefixes(&mut connection, &kind_prefixes).await
    } else {
        sinex_schema::initialize(&mut connection, &kind_prefixes).await
    };
    applied
        .map(|applied| emit(&format!("{applied}\n")))
        .map_err(Error::from)
}

pub(crate) async fn run(
    command: Admin,
    class_recipient: Option<std::sync::Arc<sinex_sealing::Recipient>>,
    library_cache: std::path::PathBuf,
    report_timings: bool,
) -> Result<()> {
    match command {
        // `sinexctl` reads the report, or the failure, from standard output.
        Admin::Diagnostics { command } => match crate::diagnostics::run(command).await {
            Ok(()) => Ok(()),
            Err(error) => {
                let failure = error.failure();
                emit(&format!("{}\n", serde_json::json!({ "error": failure })));
                Err(failure.into())
            }
        },
        Admin::Table(args) => {
            admin_table(args, class_recipient, library_cache, report_timings).await
        }
        Admin::Schema {
            database,
            kind_prefixes,
        } => schema(&database, kind_prefixes, false).await,
        Admin::Upgrade {
            database,
            kind_prefixes,
        } => schema(&database, kind_prefixes, true).await,
        Admin::DrainSpool(args) => args.run(class_recipient, report_timings).await,
        Admin::CompactSegment {
            database,
            root,
            segment,
        } => {
            use sqlx::Connection;
            let mut writer =
                crate::writer::claim(sqlx::PgConnection::connect(&database).await?).await?;
            let copied = sinex_store::blobs::compact_segment(&mut writer, &root, &segment).await?;
            emit(&format!(
                "{}\n",
                serde_json::json!({"copied_bytes": copied})
            ));
            Ok(())
        }
        Admin::AcceptWholeHistory {
            database,
            binding,
            dry_run,
        } => {
            if dry_run {
                let plan = history_plan(&database, &binding).await?;
                emit(&format!("{plan}\n"));
                return Ok(());
            }
            use sqlx::Connection;
            let mut writer =
                crate::writer::claim(sqlx::PgConnection::connect(&database).await?).await?;
            let mut tx = writer.begin().await?;
            sinex_store::waiting_histories::accept_whole(tx.connection(), &binding).await?;
            tx.commit().await?;
            emit(&format!("{}\n", serde_json::json!({"accepted": binding})));
            Ok(())
        }
        Admin::AbandonSwitch {
            database,
            derivation,
        } => {
            use sqlx::Connection;
            // The writer claim refuses while the daemon runs, so no runner
            // archives for the switch or keeps its positions held meanwhile.
            let mut writer =
                crate::writer::claim(sqlx::PgConnection::connect(&database).await?).await?;
            let mut tx = writer.begin().await?;
            let closed =
                sinex_store::derivations::selection::abandon_switches(tx.connection(), &derivation)
                    .await?;
            tx.commit().await?;
            emit(&format!(
                "{}\n",
                serde_json::json!({"derivation": derivation, "closed": closed})
            ));
            Ok(())
        }
        Admin::PrepareDatabase { database, owner } => {
            use sqlx::Connection;
            let mut connection = sqlx::PgConnection::connect(&database).await?;
            sinex_schema::prepare(&mut connection, &owner)
                .await
                .map_err(Error::from)
        }
        Admin::Catalog { sources } => {
            let (_, declarations) = Catalog::load(sources.as_deref(), Catalog::declared)?;
            emit(&catalog::render(&declarations));
            Ok(())
        }
        // `sinexctl` reads the manifest, or the failure, from standard output.
        Admin::BackupCopy => {
            let copied = async {
                let job: sinex_model::backup::CopyJob = serde_json::from_reader(std::io::stdin())?;
                crate::backup::copy(job).await
            }
            .await;
            match copied {
                Ok(manifest) => {
                    emit(&format!(
                        "{}\n",
                        serde_json::json!({ "manifest": manifest })
                    ));
                    Ok(())
                }
                Err(error) => {
                    let failure = error.failure();
                    emit(&format!("{}\n", serde_json::json!({ "error": failure })));
                    Err(failure.into())
                }
            }
        }
        Admin::RestoreDatabase {
            database,
            from,
            capture_inventory,
            realm_root,
            capture_host,
        } => {
            let Some(path) = capture_inventory else {
                return crate::backup::restore_database(&database, &from, None).await;
            };
            let mut output = tempfile::NamedTempFile::new_in(
                path.parent().unwrap_or(std::path::Path::new(".")),
            )?;
            let inventory = sinex_store::backup::CaptureInventory {
                realm: realm_root
                    .as_deref()
                    .expect("required with capture inventory"),
                host: capture_host
                    .as_deref()
                    .expect("required with capture inventory"),
                output: output.as_file_mut(),
            };
            crate::backup::restore_database(&database, &from, Some(inventory)).await?;
            output.as_file().sync_all()?;
            output
                .persist_noclobber(path)
                .map_err(|error| error.error)?;
            Ok(())
        }
        Admin::NatsAuthorization {
            producer_grants,
            subject_root,
            daemon_user,
            daemon_password_file,
            producers,
        } => {
            let hash_of = |path: &std::path::Path| {
                let password = std::fs::read_to_string(path).map_err(|e| Error::file(path, e))?;
                password_hash(password.trim_end_matches('\n'))
            };
            let daemon_hash = hash_of(&daemon_password_file)?;
            let mut users = Vec::new();
            for producer in producers {
                let (name, file) = producer.split_once('=').ok_or_else(|| {
                    Error::bad_request(format!(
                        "--producer {producer}: expected name=password-file"
                    ))
                })?;
                if !sinex_protocol::nats::valid_producer(name) {
                    return Err(Error::bad_request(format!(
                        "--producer {name}: not a valid producer name"
                    )));
                }
                users.push((name.to_owned(), hash_of(std::path::Path::new(file))?));
            }
            let users: Vec<(&str, &str)> = users
                .iter()
                .map(|(name, hash)| (name.as_str(), hash.as_str()))
                .collect();
            let grants = crate::ingress::fetch::load(producer_grants.as_deref())?;
            let subjects = sinex_protocol::Subjects::new(subject_root);
            let consumers = grants
                .iter()
                .filter(|(_, grant)| !grant.kind_prefixes.is_empty() && !grant.classes.is_empty())
                .map(|(producer, grant)| {
                    (
                        producer.as_str(),
                        grant.consumer_scope(producer, &subjects).1,
                    )
                })
                .collect::<Vec<_>>();
            let writers = grants
                .iter()
                .filter(|(_, grant)| grant.write.is_some())
                .map(|(producer, _)| producer.as_str())
                .collect::<Vec<_>>();
            emit(&format!(
                "{}\n",
                subjects.authorization((&daemon_user, &daemon_hash), &users, &consumers, &writers)
            ));
            Ok(())
        }
    }
}

/// The bcrypt hash of a NATS password, in the `$2a$` form the server reads.
pub(crate) fn password_hash(password: &str) -> Result<String> {
    bcrypt::hash_with_result(password, bcrypt::DEFAULT_COST)
        .map(|hash| hash.format_for_version(bcrypt::Version::TwoA))
        .map_err(|e| Error::internal(format!("hashing a NATS password: {e}")))
}

/// The caller's grants may change after an unlock in this process.
pub(crate) async fn local_call(
    api: &api::Api,
    table: &command_surface::OperationTable,
    request: command_surface::RunnableRequest,
) -> command_surface::Answer<serde_json::Value> {
    let identity = api.caller(sinex_protocol::Access::Operator).await;
    let caller = command_surface::Caller::authenticated("operator", identity)
        .with_access(command_surface::Access::Permanent)
        .with_authorship(command_surface::Authorship {
            author: command_surface::Author::Operator,
            via: command_surface::Via::Cli,
        });
    crate::request_deadline::with_cleanup(table.call_as(
        request,
        command_surface::Via::Cli,
        caller,
        command_surface::CancellationToken::new(),
    ))
    .await
}

/// The process ends with the command, so even a stage supplied as a complete
/// envelope must finish here and record absolute paths.
fn local_request(
    mut request: command_surface::RunnableRequest,
    id: &str,
) -> Result<command_surface::RunnableRequest> {
    if request.operation == "request" {
        let envelope = std::mem::take(&mut request.arguments);
        if request != command_surface::RunnableRequest::new("request", serde_json::Value::Null, id)
        {
            return Err(Error::bad_request(
                "put request options inside the complete typed request",
            ));
        }
        request = serde_json::from_value(envelope).map_err(Error::bad_request)?;
    }
    if request.operation == Stage::OPERATION {
        let mut stage: Stage =
            serde_json::from_value(request.arguments).map_err(Error::bad_request)?;
        stage.follow = Some(true);
        for given in &mut stage.path {
            *given = std::path::absolute(&*given)
                .map_err(|e| Error::bad_request(format!("{given}: {e}")))?
                .display()
                .to_string();
        }
        request.arguments = serde_json::to_value(stage)?;
    }
    Ok(request)
}

/// Run the daemon's API over a local writer, with the operator's access.
async fn admin_table(
    args: Vec<String>,
    class_recipient: Option<std::sync::Arc<sinex_sealing::Recipient>>,
    library_cache: std::path::PathBuf,
    report_timings: bool,
) -> Result<()> {
    let declarations = sinex_commands::admin_declarations();
    if let Some((flag, words)) = args.split_last()
        && matches!(flag.as_str(), "-h" | "--help")
        && let Some(description) = declarations
            .descriptions()
            .iter()
            .find(|description| !words.is_empty() && description.spec.command == words)
        && let Some(help) = declarations.help_for(&description.spec.name)
    {
        emit(&help.replacen("sinex ", "sinexd admin ", 1));
        return Ok(());
    }
    let id = sinex_model::OperationId::new().to_string();
    let parsed = declarations.parse_cli(&args, &id)?;
    let envelope = parsed.request.operation == "request";
    let request = local_request(parsed.request, &id)?;
    let option = |name: &str| {
        parsed
            .calling_process
            .get(name)
            .and_then(serde_json::Value::as_str)
    };
    let database =
        option("database").ok_or_else(|| Error::bad_request("admin needs --database"))?;
    let store = std::path::Path::new(
        option("store").ok_or_else(|| Error::bad_request("admin needs --store"))?,
    );
    let host = option("host").unwrap_or("localhost");
    let zone = match option("zone") {
        Some(name) => jiff::tz::TimeZone::get(name)
            .map_err(|e| Error::bad_request(format!("zone {name}: {e}")))?,
        None => jiff::tz::TimeZone::system(),
    };
    let day_start = option("day_start").unwrap_or("04:00");
    let day_start = sinex_query::time::clock(day_start).ok_or_else(|| {
        Error::bad_request(format!(
            "day start `{day_start}` is not a clock time like 04:00"
        ))
    })?;
    let identity = if let Some(path) = option("identity_file") {
        if !(envelope
            || request.operation == Stage::OPERATION
            || (request.operation == Replay::OPERATION && request.arguments["sealed"] == true))
        {
            return Err(Error::bad_request(
                "--identity-file requires a typed request, replay --sealed or stage",
            ));
        }
        Some(std::fs::read_to_string(path).map_err(|e| Error::file(path, e))?)
    } else {
        None
    };
    let (sources, derivations) =
        Catalog::load(option("sources").map(std::path::Path::new), Catalog::new)?;
    let keys = crate::dirty_keys::Registered::new(
        &derivations.keyed,
        sinex_model::time_settings::TimeSettings::from_parts(zone.clone(), day_start)?,
    );
    let mut ctx =
        reader_context::ReaderContext::open_with_keys(database, store, keys, report_timings)
            .await?;
    ctx.writer.class_recipient = class_recipient;
    // A local command stops only when it ends.
    let (_running, stop) = tokio::sync::watch::channel(false);
    let reads = sinex_store::query::read_pool()
        .max_connections(4)
        .connect_with(
            database
                .parse::<sqlx::postgres::PgConnectOptions>()?
                .application_name("sinex.admin.api"),
        )
        .await?;
    let local = api::Api {
        changes: None,
        backup_copy: Default::default(),
        backup_producers: None,
        source_config: std::sync::Arc::new(sources),
        source_status: Default::default(),
        sampler: Default::default(),
        running_stages: Default::default(),
        sql_cursors: Default::default(),
        stop,
        reads,
        writer: Some(ctx.writer.clone()),
        blobs: ctx.blobs.clone(),
        zone,
        day_start,
        derivations,
        agent_grants: Vec::new(),
        unlock: Default::default(),
        host: host.to_owned(),
        library_roots: Vec::new(),
        library_cache,
    };
    let table = api::operation_table_with(local.clone(), declarations);
    if let Some(identity) = identity {
        let unlock = command_surface::RunnableRequest::new(
            Unlock::OPERATION,
            serde_json::json!({"identity": identity.trim()}),
            sinex_model::OperationId::new().to_string(),
        );
        if let Some(failure) = local_call(&local, &table, unlock).await.failure() {
            drop(table);
            drop(local);
            ctx.close().await?;
            return Err(failure.clone().into());
        }
    }
    let rows = request.operation == "rows";
    let answer = local_call(&local, &table, request).await;
    drop(table);
    drop(local);
    ctx.close().await?;
    if envelope {
        emit(&format!("{}\n", serde_json::to_string_pretty(&answer)?));
    } else if let Some(value) = answer.value() {
        emit(&format!("{}\n", serde_json::to_string_pretty(value)?));
    }
    if rows && let Some(value) = answer.value() {
        let rows: sinex_protocol::rows::RowsReply = serde_json::from_value(value.clone())?;
        if let Some(failure) = rows.failure() {
            return Err(failure.clone().into());
        }
    }
    answer
        .failure()
        .cloned()
        .map_or(Ok(()), |failure| Err(failure.into()))
}

/// Local operator scope, without a sealing key. No writer claim, acceptance
/// or saved reader position is needed to preview the named input.
pub(crate) async fn history_plan(database: &str, binding: &str) -> Result<serde_json::Value> {
    use serde_json::json;
    use sinex_sources::sources::chromium;
    use sqlx::Connection;
    let mut conn = sqlx::PgConnection::connect(database).await?;
    let mut tx = conn.begin().await?;
    sinex_store::query::read_one_snapshot(&mut tx).await?;
    let waiting = sinex_store::waiting_histories::all(&mut tx)
        .await?
        .into_iter()
        .find(|w| w.binding == binding && w.follow_from.is_none())
        .ok_or_else(|| Error::bad_request("no whole history waiting for this exact binding"))?;
    let mut plan = json!({"binding": binding, "source": waiting.source, "existing_bytes": waiting.existing_bytes});
    if waiting.source == chromium::VISITS.name {
        let stored = sinex_store::bindings::load(&mut tx, binding)
            .await?
            .ok_or_else(|| Error::internal("waiting binding disappeared"))?;
        let settings: sinex_source_core::binding::Settings =
            serde_json::from_value(stored.settings)?;
        if settings.class == Some(sinex_model::Class::Sealed) {
            return Err(Error::bad_request("cannot compare a sealed history"));
        }
        let visits = tokio::task::spawn_blocking(move || {
            chromium::waiting_visits(waiting.input.into(), settings)
        })
        .await??;
        sinex_store::query::set_grants(&mut tx, "guarded").await?;
        let counts = sinex_store::waiting_histories::overlap(
            &mut tx,
            chromium::VISITS.name,
            "browser.visit",
            |at, payload| visits.matches(at, payload),
        )
        .await?;
        plan["visits"] = json!(visits.count());
        plan["visible_matches_by_binding"] = json!(counts);
        plan["effect"] = json!(
            "Accepting keeps both readings of matching visits. Sealed readings are excluded from this comparison."
        );
    }
    tx.commit().await?;
    Ok(plan)
}

#[cfg(test)]
mod tests;
