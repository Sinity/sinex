//! `sinexd admin`: administration that needs the database but not the running
//! daemon, and any command of the command table run locally.
use crate::{Error, Result};
use crate::{api, catalog, reader_context};
use clap::Subcommand;
use std::path::PathBuf;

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
    Catalog,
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
    },
    /// With sinexd stopped, accept all existing records and future activity
    /// for one exact binding listed as following=false by status.
    AcceptWholeHistory {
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
    /// A complete typed request (`request --request JSON`) or a remaining
    /// command of the command table (`replay`, `tombstone`,
    /// `recompute`, `library-add`, `crawl`, …), run locally against the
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
        Admin::AcceptWholeHistory { database, binding } => {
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
        Admin::Catalog => {
            emit(&catalog::render().to_string());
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
        Admin::RestoreDatabase { database, from } => {
            crate::backup::restore_database(&database, &from).await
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

/// Run one command-table command locally: the daemon's API, built over a
/// local writer, called with the operator's access.
async fn admin_table(
    args: Vec<String>,
    class_recipient: Option<std::sync::Arc<sinex_sealing::Recipient>>,
    library_cache: std::path::PathBuf,
    report_timings: bool,
) -> Result<()> {
    use clap::{Arg, value_parser};
    enum LocalRequest {
        Command(sinex_protocol::Request),
        Typed(command_surface::RunnableRequest),
    }
    let name = args
        .first()
        .ok_or_else(|| Error::bad_request("admin needs a command"))?;
    let spec = if name == "request" {
        None
    } else {
        Some(sinex_protocol::command(name).ok_or_else(|| {
            let names: Vec<String> = sinex_protocol::COMMANDS
                .iter()
                .map(|c| c.name.to_owned())
                .collect();
            command_surface::Failure::new(
                command_surface::FailureKind::BadRequest,
                format!("no command `{name}`"),
            )
            .with_candidates(names)
        })?)
    };
    let command = if let Some(spec) = spec {
        sinex_protocol::cli::subcommand(spec)
    } else {
        clap::Command::new("request")
            .about("Run one complete typed request locally without a daemon")
            .arg(Arg::new("request").long("request").required(true))
    };
    let matches = command
        .arg(Arg::new("database").long("database").required(true))
        .arg(
            Arg::new("store")
                .long("store")
                .required(true)
                .value_parser(value_parser!(PathBuf)),
        )
        .arg(
            Arg::new("identity-file")
                .long("identity-file")
                .value_parser(value_parser!(PathBuf)),
        )
        .arg(
            Arg::new("deadline")
                .long("deadline")
                .value_name("MS|none")
                .value_parser(str::parse::<command_surface::Deadline>),
        )
        .arg(Arg::new("host").long("host").default_value("localhost"))
        .arg(Arg::new("zone").long("zone"))
        .arg(
            Arg::new("day-start")
                .long("day-start")
                .default_value("04:00"),
        )
        .try_get_matches_from(&args)
        .map_err(Error::bad_request)?;
    let mut request = if let Some(spec) = spec {
        LocalRequest::Command(sinex_protocol::Request::from_args(
            name,
            sinex_protocol::cli::arguments(spec, &matches),
        )?)
    } else {
        if matches.contains_id("deadline") {
            return Err(Error::bad_request(
                "put the deadline inside the complete typed request",
            ));
        }
        LocalRequest::Typed(serde_json::from_str(
            matches.get_one::<String>("request").expect("required"),
        )?)
    };
    // The process ends with the command, so a local stage runs to its end;
    // its paths are recorded as absolute paths.
    if let LocalRequest::Command(sinex_protocol::Request::Stage { path, follow, .. }) = &mut request
    {
        *follow = Some(true);
        for given in path.iter_mut() {
            *given = std::path::absolute(&*given)
                .map_err(|e| Error::bad_request(format!("{given}: {e}")))?
                .display()
                .to_string();
        }
    }
    let database: &String = matches.get_one("database").expect("required");
    let store: &PathBuf = matches.get_one("store").expect("required");
    let host: &String = matches.get_one("host").expect("defaulted");
    let zone = match matches.get_one::<String>("zone") {
        Some(name) => jiff::tz::TimeZone::get(name)
            .map_err(|e| Error::bad_request(format!("zone {name}: {e}")))?,
        None => jiff::tz::TimeZone::system(),
    };
    let day_start: &String = matches.get_one("day-start").expect("defaulted");
    let day_start = sinex_query::time::clock(day_start).ok_or_else(|| {
        Error::bad_request(format!(
            "day start `{day_start}` is not a clock time like 04:00"
        ))
    })?;
    let identity = if let Some(path) = matches.get_one::<PathBuf>("identity-file") {
        if !matches!(
            &request,
            LocalRequest::Typed(_)
                | LocalRequest::Command(
                    sinex_protocol::Request::Replay {
                        sealed: Some(true),
                        ..
                    } | sinex_protocol::Request::Stage { .. }
                )
        ) {
            return Err(Error::bad_request(
                "--identity-file requires a typed request, replay --sealed or stage",
            ));
        }
        let identity = std::fs::read_to_string(path).map_err(|e| Error::file(path, e))?;
        Some(identity)
    } else {
        None
    };
    let derivations = crate::derivation_runner::Catalog::new(&Default::default())?;
    let keys = crate::dirty_keys::Registered::new(
        &derivations.keyed,
        sinex_model::time_settings::TimeSettings::from_parts(zone.clone(), day_start),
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
        source_config: Default::default(),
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
        host: host.clone(),
        library_roots: Vec::new(),
        library_cache,
    };
    if let Some(identity) = identity
        && let sinex_protocol::Reply::Failed { failure } = local
            .call(
                sinex_protocol::Request::Unlock {
                    identity: identity.trim().to_owned(),
                    minutes: None,
                },
                sinex_protocol::Access::Operator,
            )
            .await
    {
        drop(local);
        ctx.close().await?;
        return Err(failure.into());
    }
    let deadline = matches
        .get_one::<command_surface::Deadline>("deadline")
        .copied()
        .unwrap_or_default();
    let request = match request {
        LocalRequest::Typed(request) => {
            let rows = request.operation == "rows";
            let caller = local.caller(sinex_protocol::Access::Operator).await;
            let caller = command_surface::Caller::authenticated("operator", caller)
                .with_access(command_surface::Access::Permanent);
            let table = api::operation_table(local.clone());
            let answer = crate::request_deadline::with_cleanup(table.call_as(
                request,
                command_surface::Via::Cli,
                caller,
                command_surface::CancellationToken::new(),
            ))
            .await;
            let failure = if rows {
                answer
                    .value()
                    .map(|value| {
                        serde_json::from_value::<sinex_protocol::rows::RowsReply>(value.clone())
                    })
                    .transpose()?
                    .and_then(|rows| rows.failure().cloned())
                    .or_else(|| answer.failure().cloned())
            } else {
                answer.failure().cloned()
            };
            emit(&format!("{}\n", serde_json::to_string_pretty(&answer)?));
            drop(table);
            drop(local);
            ctx.close().await?;
            return failure.map_or(Ok(()), |failure| Err(failure.into()));
        }
        LocalRequest::Command(request) => request,
    };
    let reply = local
        .call(
            sinex_protocol::Call { request, deadline },
            sinex_protocol::Access::Operator,
        )
        .await;
    drop(local);
    ctx.close().await?;
    match reply {
        sinex_protocol::Reply::Ok { result } => {
            emit(&format!(
                "{}\n",
                serde_json::to_string_pretty(&result).expect("JSON values print")
            ));
            Ok(())
        }
        sinex_protocol::Reply::Failed { failure } => Err(failure.into()),
        sinex_protocol::Reply::StoppedEarly { failure, result } => {
            emit(&format!(
                "{}\n",
                serde_json::to_string_pretty(&result).expect("JSON values print")
            ));
            Err(failure.into())
        }
    }
}
