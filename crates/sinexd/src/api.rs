//! The HTTP API: JSON over a Unix socket and, when configured, localhost. One
//! endpoint takes every request of the command table and each declared
//! operation has its own route; `/v1/follow` (`read --follow`) streams new
//! matching events as server-sent events. Three fixed tokens grant read, agent
//! and operator access.
use crate::{Error, Result};
mod methods;

#[cfg(test)]
pub(crate) use methods::Problem;
pub(crate) use methods::surface::table as operation_table;
pub(crate) use methods::{Api, HISTORY_WINDOW, status_fields, waiting_histories};

use axum::extract::{Query as UrlQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Value, json};
use sinex_protocol::{Access, COMMANDS, DATA_NOTICE, Reply};
use sinex_query::{self as query};
use sinex_store::query::Page;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::{mpsc, watch};
use tokio_stream::wrappers::ReceiverStream;

/// The three tokens, read from `read.token`, `agent.token` and
/// `operator.token` in a directory. A missing file disables that level.
#[derive(Clone, Default)]
pub(crate) struct Tokens {
    read: Option<String>,
    agent: Option<String>,
    operator: Option<String>,
}

impl Tokens {
    pub(crate) fn load(dir: &Path) -> std::io::Result<Self> {
        let read = |name: &str| -> std::io::Result<Option<String>> {
            match std::fs::read_to_string(dir.join(name)) {
                Ok(s) if !s.trim().is_empty() => Ok(Some(s.trim().to_string())),
                Ok(_) => Ok(None),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(e) => Err(e),
            }
        };
        Ok(Self {
            read: read("read.token")?,
            agent: read("agent.token")?,
            operator: read("operator.token")?,
        })
    }

    #[cfg(test)]
    pub(crate) fn new(
        read: Option<String>,
        agent: Option<String>,
        operator: Option<String>,
    ) -> Self {
        Self {
            read,
            agent,
            operator,
        }
    }

    /// The access a presented token grants, the highest first.
    fn grant(&self, presented: &str) -> Option<Access> {
        let matches = |t: &Option<String>| {
            t.as_deref()
                .is_some_and(|t| same(t.as_bytes(), presented.as_bytes()))
        };
        if matches(&self.operator) {
            Some(Access::Operator)
        } else if matches(&self.agent) {
            Some(Access::Agent)
        } else if matches(&self.read) {
            Some(Access::Read)
        } else {
            None
        }
    }
}

/// The classes the operator granted the agent token, from `agent.grants` in the
/// tokens directory (one class per line or comma-separated). Only `guarded` can
/// be granted: the agent token never reads sealed data, so a `sealed` line is
/// refused rather than ignored.
pub(crate) fn agent_grants(dir: &Path) -> std::io::Result<Vec<sinex_model::Class>> {
    let text = match std::fs::read_to_string(dir.join("agent.grants")) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let mut out = Vec::new();
    for word in text
        .split([',', '\n'])
        .map(str::trim)
        .filter(|w| !w.is_empty())
    {
        match word {
            "guarded" => out.push(sinex_model::Class::Guarded),
            "open" => {}
            other => {
                return Err(std::io::Error::other(format!(
                    "agent.grants: `{other}` cannot be granted to the agent token (only `guarded`)"
                )));
            }
        }
    }
    Ok(out)
}

/// Compare without stopping at the first difference.
fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

pub(crate) struct Config {
    pub socket: PathBuf,
    pub listen: Option<SocketAddr>,
    pub tokens: Tokens,
    /// Told the daemon is ready once every listener is bound.
    pub notify: Option<crate::notify::Notify>,
}

#[derive(Clone)]
struct AppState {
    api: Api,
    operations: Arc<command_surface::OperationTable>,
    tokens: Arc<Tokens>,
    commits: watch::Receiver<u64>,
    read_models: watch::Receiver<()>,
}

fn actor(access: Access) -> &'static str {
    match access {
        Access::Read => "reader",
        Access::Agent => "agent",
        Access::Operator => "operator",
    }
}

/// A reply as an HTTP response: a failure's status comes from the shared
/// table, so `/v1` answers a missing event 404 and a bad query 400.
fn respond(reply: Reply) -> Response {
    let status = reply
        .failure()
        .and_then(|failure| failure.kind.http_status())
        .and_then(|code| StatusCode::from_u16(code).ok());
    let status = match (&reply, status) {
        (Reply::Ok { .. }, _) => StatusCode::OK,
        (_, Some(status)) => status,
        // A kind with no HTTP status (the daemon reporting a part of itself
        // not running) is still not a success.
        (_, None) => StatusCode::SERVICE_UNAVAILABLE,
    };
    (status, Json(reply)).into_response()
}

#[expect(
    clippy::result_large_err,
    reason = "return the HTTP response directly to the handler"
)]
fn authorize(state: &AppState, headers: &HeaderMap, needs: Access) -> Result<Access, Response> {
    credential(state, headers, needs)
        .map_err(|(status, failure)| (status, Json(Reply::failed(failure))).into_response())
}

fn credential(
    state: &AppState,
    headers: &HeaderMap,
    needs: Access,
) -> Result<Access, (StatusCode, command_surface::Failure)> {
    let presented = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(str::trim)
        .ok_or_else(|| {
            (
                StatusCode::UNAUTHORIZED,
                Error::refused("no token: send `Authorization: Bearer <token>`").failure(),
            )
        })?;
    let granted = state.tokens.grant(presented).ok_or_else(|| {
        (
            StatusCode::UNAUTHORIZED,
            Error::refused("unknown token").failure(),
        )
    })?;
    if granted < needs {
        return Err((
            StatusCode::FORBIDDEN,
            Error::refused(format!(
                "this token grants {} access; the request needs {}",
                actor(granted),
                actor(needs),
            ))
            .failure(),
        ));
    }
    Ok(granted)
}

pub(crate) fn router(
    api: Api,
    tokens: Tokens,
    commits: watch::Receiver<u64>,
    read_models: watch::Receiver<()>,
) -> Router {
    let operations = Arc::new(methods::surface::table(api.clone()));
    let mut router = Router::new().route("/v1", post(call));
    for route in declared_routes() {
        router = router.route(route, post(surface_call));
    }
    router
        .route("/v1/commands", get(commands))
        .route("/v1/follow", get(follow))
        .route("/v1/backup/prepare", get(backup_prepare))
        .layer(axum::middleware::from_fn(same_protocol))
        .with_state(AppState {
            api,
            operations,
            tokens: Arc::new(tokens),
            commits,
            read_models,
        })
}

/// The HTTP routes of the declared operations, each served by the shared
/// operation table.
fn declared_routes() -> impl Iterator<Item = &'static str> {
    sinex_commands::declarations()
        .descriptions()
        .iter()
        .filter_map(|description| description.spec.http_route.as_deref())
}

/// Refuses a request from a client that names another protocol than this
/// daemon's, before its body is decoded: the request of another build may
/// not decode, or decode to something else. The refusal names both builds;
/// an MCP server older than the daemon relaunches as the installed program
/// on it. A request that names no protocol is served.
async fn same_protocol(request: axum::extract::Request, next: axum::middleware::Next) -> Response {
    let Some(refusal) = other_protocol(&request) else {
        return next.run(request).await;
    };
    let status = refusal
        .kind
        .http_status()
        .and_then(|code| StatusCode::from_u16(code).ok())
        .unwrap_or(StatusCode::SERVICE_UNAVAILABLE);
    // Each route refuses in the shape its client reads.
    if declared_routes().any(|route| route == request.uri().path()) {
        (
            status,
            Json(command_surface::Answer::<Value>::error(refusal)),
        )
            .into_response()
    } else {
        (status, Json(Reply::failed(refusal))).into_response()
    }
}

/// The refusal of `request` when it names another protocol than this
/// daemon's.
fn other_protocol(request: &axum::extract::Request) -> Option<command_surface::Failure> {
    let named = |header: &str| {
        request
            .headers()
            .get(header)
            .and_then(|value| value.to_str().ok())
    };
    let protocol = named(sinex_commands::PROTOCOL_HEADER)?;
    (protocol != sinex_commands::protocol_identity())
        .then(|| protocol_mismatch(named(sinex_commands::BUILD_HEADER), sinex_commands::build()))
}

/// The refusal of a client that speaks another protocol.
pub(crate) fn protocol_mismatch(
    client: Option<&str>,
    daemon: Option<&str>,
) -> command_surface::Failure {
    let named = |build: Option<&str>| build.unwrap_or("not recorded").to_owned();
    command_surface::Failure::new(
        command_surface::FailureKind::NotRunning,
        format!(
            "this client (build {}) speaks another protocol than the daemon (build {}); \
             start the client again from the installed build: reconnect the MCP server \
             (in Claude Code, /mcp), or run the command again",
            named(client),
            named(daemon),
        ),
    )
    .with_code("daemon_protocol_mismatch")
}

async fn call(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<sinex_protocol::Call>,
) -> Response {
    match authorize(&state, &headers, request.request.access()) {
        Ok(granted) => respond(state.api.call(request, granted).await),
        Err(r) => r,
    }
}

/// Who writes through a bearer token: the operator's token writes as the
/// operator, an agent token as an agent the token does not name, and a read
/// token, which cannot write, is unattributed.
fn http_authorship(access: Access) -> command_surface::Authorship {
    let author = match access {
        Access::Operator => command_surface::Author::Operator,
        Access::Agent => command_surface::Author::UnidentifiedAgent,
        Access::Read => command_surface::Author::Unattributed,
    };
    command_surface::Authorship {
        author,
        via: command_surface::Via::Web,
    }
}

fn surface_access(access: Access) -> command_surface::Access {
    match access {
        Access::Read => command_surface::Access::Read,
        Access::Agent => command_surface::Access::Write,
        Access::Operator => command_surface::Access::Permanent,
    }
}

async fn surface_call(
    State(state): State<AppState>,
    headers: HeaderMap,
    uri: axum::http::Uri,
    body: axum::body::Bytes,
) -> Response {
    let granted = match credential(&state, &headers, Access::Read) {
        Ok(granted) => granted,
        Err((status, failure)) => {
            return (
                status,
                Json(command_surface::Answer::<Value>::error(failure)),
            )
                .into_response();
        }
    };
    let caller = state.api.caller(granted).await;
    let access = surface_access(granted);
    let caller = command_surface::Caller::authenticated(actor(granted), caller)
        .with_access(access)
        .with_authorship(http_authorship(granted));
    let mut request = axum::http::Request::post(uri)
        .body(body.to_vec())
        .expect("accepted URI");
    *request.headers_mut() = headers;
    let response = crate::request_deadline::with_cleanup(state.operations.http_as(
        request,
        caller,
        command_surface::CancellationToken::new(),
    ))
    .await;
    let (parts, body) = response.into_parts();
    Response::from_parts(parts, axum::body::Body::from(body))
}

async fn commands() -> Json<Value> {
    Json(Value::Array(
        COMMANDS
            .iter()
            .map(|c| {
                json!({
                    "name": c.name,
                    "summary": c.summary,
                    "examples": c.examples,
                    "access": c.access,
                    "mcp": c.mcp,
                    "latency": c.latency(),
                    "default_deadline_ms": c.default_deadline().as_millis(),
                    "args": c.args.iter().map(|a| json!({
                        "name": a.name,
                        "kind": format!("{:?}", a.kind).to_lowercase(),
                        "required": a.required,
                        "positional": a.positional,
                        "help": a.help,
                    })).collect::<Vec<_>>(),
                })
            })
            .collect(),
    ))
}

#[derive(Deserialize)]
struct FollowParams {
    query: String,
    deadline: Option<String>,
}

async fn terminal_error(
    tx: &mpsc::Sender<Result<Event, std::convert::Infallible>>,
    message: String,
) {
    // A disconnected SSE client has no other destination for the last event.
    tx.send(Ok(Event::default().event("error").data(message)))
        .await
        .ok();
}

/// New events matching a query, as they are committed: each row once, in
/// commit order, as `data:` lines.
async fn follow(
    State(state): State<AppState>,
    headers: HeaderMap,
    UrlQuery(params): UrlQuery<FollowParams>,
) -> Response {
    let granted = match authorize(&state, &headers, Access::Read) {
        Ok(g) => g,
        Err(r) => return r,
    };
    let deadline = match params
        .deadline
        .as_deref()
        .map(str::parse::<command_surface::Deadline>)
        .transpose()
    {
        Ok(deadline) => deadline.unwrap_or_default(),
        Err(failure) => return respond(Reply::failed(failure)),
    };
    let duration = deadline.duration(Some(sinex_protocol::default_deadline(
        command_surface::LatencyClass::Read,
    )));
    let caller = state.api.caller(granted).await;
    let ctx = state.api.context();
    let bound = match query::bind(&params.query, &ctx) {
        Ok(q) => q,
        Err(e) => return respond(Reply::failed(e.failure(&params.query))),
    };
    if let Err(refused) = sinex_store::query::followable(&bound) {
        return respond(Reply::failed(Error::from(refused)));
    }
    let reads_needed = bound.read_dependencies(true);
    let (tx, rx) = mpsc::channel::<Result<Event, std::convert::Infallible>>(64);
    let mut commits = state.commits.clone();
    let mut read_models = state.read_models.clone();
    let api = state.api.clone();
    let text = params.query.clone();
    tokio::spawn(async move {
        // `commits` counts committed batches; the commit position is read here.
        let position = |api: Api| async move {
            crate::request_deadline::run(duration, async move {
                let mut conn = crate::request_deadline::acquire(&api.reads).await?;
                Ok(sinex_store::query::current_seq(&mut conn).await?)
            })
            .await
        };
        commits.borrow_and_update();
        read_models.borrow_and_update();
        let mut last = match position(api.clone()).await {
            Ok(last) => last,
            Err(failure) => {
                terminal_error(&tx, failure.to_string()).await;
                return;
            }
        };
        // A commit after the notice must stay beyond the initial cursor position.
        if tx
            .send(Ok(Event::default().event("notice").data(DATA_NOTICE)))
            .await
            .is_err()
        {
            return;
        }
        loop {
            tokio::select! {
                changed = commits.changed() => if changed.is_err() { return; },
                changed = read_models.changed() => if changed.is_err() { return; },
                _ = tx.closed() => return,
            }
            commits.borrow_and_update();
            read_models.borrow_and_update();
            let (reads, needed) = (api.reads.clone(), reads_needed.clone());
            let now = match crate::request_deadline::run(duration, async move {
                let mut conn = crate::request_deadline::acquire(&reads).await?;
                Ok(sinex_store::query::follow_position(&mut conn, &needed).await?)
            })
            .await
            {
                Ok(now) => now,
                Err(failure) => {
                    terminal_error(&tx, failure.to_string()).await;
                    return;
                }
            };
            if now <= last {
                continue;
            }
            let mut page = Page {
                total: false,
                size: Some(1000),
                cursor: None,
            };
            loop {
                let (reader, caller, text, ctx, selected) = (
                    api.clone(),
                    caller.clone(),
                    text.clone(),
                    ctx.clone(),
                    page.clone(),
                );
                let answer = match crate::request_deadline::run(duration, async move {
                    let mut conn = reader.acquire(&caller).await?;
                    Ok(sinex_store::query::read_follow(
                        &mut conn, &text, &ctx, &selected, last, now,
                    )
                    .await?)
                })
                .await
                {
                    Ok(answer) => answer,
                    Err(failure) => {
                        terminal_error(&tx, failure.to_string()).await;
                        return;
                    }
                };
                let rows = answer.rows;
                for row in rows {
                    if tx
                        .send(Ok(Event::default().data(row.to_string())))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
                match answer.page.cursor {
                    Some(c) => page.cursor = Some(c),
                    None => break,
                }
            }
            last = now;
        }
    });
    Sse::new(ReceiverStream::new(rx))
        .keep_alive(KeepAlive::default())
        .into_response()
}

#[derive(Deserialize)]
struct BackupPrepareParams {
    to: String,
}

/// A backup's copy job, for the client that copies the backup: one `snapshot`
/// event describing it (or one `error` event). The exported snapshot stays
/// open while this stream stays open and closes when the client goes away or
/// the daemon stops, so the bulk copy runs in the client's process and lives
/// exactly as long as the client.
async fn backup_prepare(
    State(state): State<AppState>,
    headers: HeaderMap,
    UrlQuery(params): UrlQuery<BackupPrepareParams>,
) -> Response {
    let granted = match authorize(&state, &headers, Access::Operator) {
        Ok(g) => g,
        Err(r) => return r,
    };
    let (tx, rx) = mpsc::channel::<Result<Event, std::convert::Infallible>>(1);
    let api = state.api.clone();
    tokio::spawn(async move {
        let caller = api.caller(granted).await;
        let stop = api.stop.clone();
        let stopped = |mut stop: watch::Receiver<bool>| async move {
            crate::daemon::wait_for_stop(&mut stop).await;
        };
        // The guard is the active-copy owner and a shutdown completion barrier.
        let _copy = tokio::select! {
            biased;
            _ = stopped(stop.clone()) => return,
            () = tx.closed() => return,
            copy = api.backup_copy.clone().lock_owned() => copy,
        };
        let writer = match api.writer() {
            Ok(writer) => writer.clone(),
            Err(error) => {
                let failure = serde_json::to_string(&error.failure()).expect("failure serializes");
                terminal_error(&tx, failure).await;
                return;
            }
        };
        let operation = sinex_model::OperationId::new();
        let result: Result<()> = async {
            writer.backup_pause(operation, caller.actor).await?;
            let (cancel, cancelled) = watch::channel(false);
            let preparing = api.backup_start(&caller, params.to, operation, cancelled);
            tokio::pin!(preparing);
            let started = tokio::select! {
                biased;
                _ = stopped(stop.clone()) => {
                    cancel.send_replace(true);
                    preparing.await
                }
                () = tx.closed() => {
                    cancel.send_replace(true);
                    preparing.await
                }
                started = &mut preparing => started,
            }?;
            let methods::StartedBackup { snapshot, job } = started;
            let description = serde_json::to_string(&job).expect("a backup copy job serializes");
            if tx.send(Ok(Event::default().event("snapshot").data(description))).await.is_ok() {
                tokio::select! {
                    () = tx.closed() => {}
                    _ = stopped(stop.clone()) => {
                        // The ordinary client stops and reaps its copy before
                        // closing this stream. This is the existing error event.
                        let failure = command_surface::Failure::new(command_surface::FailureKind::Cancelled,
                            "the daemon is stopping the backup copy");
                        let failure = serde_json::to_string(&failure).expect("failure serializes");
                        if tx.send(Ok(Event::default().event("error").data(failure))).await.is_ok() {
                            tx.closed().await;
                        }
                    }
                }
            }
            snapshot.close().await?;
            Ok(())
        }.await;
        // Closing the exporter precedes cancellation of any surviving imports.
        // Only after their actual departure can compression run again.
        let cleaned = writer.backup_finish(operation).await.map_err(Error::from);
        let result = match (result, cleaned) {
            (Err(error), Err(cleanup)) => {
                Err(error.with_note(format!("backup cleanup failed: {cleanup}")))
            }
            (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
            (Ok(()), Ok(())) => Ok(()),
        };
        if let Err(error) = result {
            eprintln!("sinexd backup {operation}: {error}");
            let failure = serde_json::to_string(&error.failure()).expect("failure serializes");
            terminal_error(&tx, failure).await;
        }
    });
    Sse::new(ReceiverStream::new(rx))
        .keep_alive(KeepAlive::default())
        .into_response()
}

/// Bind the API socket at `socket`, reachable only by the daemon's user.
/// Tokens still decide what a call may do. The socket is bound inside a fresh
/// 0700 directory, restricted, and only then renamed into place, so no one
/// else can reach it under any name while its mode is still the umask's. A
/// socket path is limited to `SUN_LEN`; when the private directory's path
/// would pass it although `socket` itself fits, the socket is bound through
/// the directory's open descriptor.
fn bind_private(socket: &Path) -> Result<tokio::net::UnixListener> {
    let parent = socket
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let prefix = format!(
        ".{}.bind-",
        socket
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default()
    );
    // A daemon stopped between binding and renaming leaves its directory.
    if let Ok(entries) = std::fs::read_dir(parent) {
        for entry in entries.flatten() {
            if entry.file_name().to_string_lossy().starts_with(&prefix)
                && entry.file_type().is_ok_and(|kind| kind.is_dir())
                && let Err(error) = std::fs::remove_dir_all(entry.path())
            {
                eprintln!("sinexd: could not remove a stale socket directory: {error}");
            }
        }
    }
    let private = tempfile::Builder::new()
        .prefix(&prefix)
        .tempdir_in(parent)
        .map_err(|e| Error::file(parent, e))?;
    let bound = private.path().join("s");
    // sun_path holds 108 bytes, one of them the terminating NUL.
    const SUN_PATH: usize = 107;
    let directory = std::fs::File::open(private.path()).map_err(|e| Error::file(&bound, e))?;
    let address = if bound.as_os_str().len() <= SUN_PATH {
        bound.clone()
    } else {
        use std::os::fd::AsRawFd;
        PathBuf::from(format!("/proc/self/fd/{}/s", directory.as_raw_fd()))
    };
    let listener =
        std::os::unix::net::UnixListener::bind(&address).map_err(|e| Error::file(&bound, e))?;
    drop(directory);
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&bound, std::fs::Permissions::from_mode(0o600))
        .and_then(|()| std::fs::rename(&bound, socket))
        .and_then(|()| listener.set_nonblocking(true))
        .map_err(|e| Error::file(socket, e))?;
    drop(private);
    tokio::net::UnixListener::from_std(listener).map_err(|e| Error::file(socket, e))
}

/// Serve the API until `shutdown` resolves.
pub(crate) async fn serve(
    config: Config,
    api: Api,
    commits: watch::Receiver<u64>,
    read_models: watch::Receiver<()>,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> Result<()> {
    let backup_copy = api.backup_copy.clone();
    let (stop, stopped) = watch::channel(false);
    let api = Api {
        stop: stopped.clone(),
        ..api
    };
    let app = router(api, config.tokens, commits, read_models);
    if let Some(parent) = config.socket.parent() {
        std::fs::create_dir_all(parent).map_err(|e| Error::file(parent, e))?;
    }
    // A socket file left by a stopped daemon is replaced; a live one is not.
    if config.socket.exists() {
        if std::os::unix::net::UnixStream::connect(&config.socket).is_ok() {
            return Err(Error::conflict(format!(
                "{} is in use by a running daemon",
                config.socket.display()
            )));
        }
        std::fs::remove_file(&config.socket).map_err(|e| Error::file(&config.socket, e))?;
    }
    let unix = bind_private(&config.socket)?;
    let mut unix_stop = stopped.clone();
    let unix_task = tokio::spawn(
        axum::serve(unix, app.clone())
            .with_graceful_shutdown(async move {
                crate::daemon::wait_for_stop(&mut unix_stop).await;
            })
            .into_future(),
    );
    let tcp_task = match config.listen {
        Some(addr) => {
            if !addr.ip().is_loopback() {
                return Err(Error::bad_request(format!(
                    "{addr} is not a loopback address; the API listens on localhost only"
                )));
            }
            let tcp = tokio::net::TcpListener::bind(addr)
                .await
                .map_err(|e| Error::bad_request(format!("{addr}: {e}")))?;
            let mut tcp_stop = stopped.clone();
            Some(tokio::spawn(
                axum::serve(tcp, app)
                    .with_graceful_shutdown(async move {
                        crate::daemon::wait_for_stop(&mut tcp_stop).await;
                    })
                    .into_future(),
            ))
        }
        None => None,
    };
    crate::notify::ready(config.notify.as_ref());
    shutdown.await;
    stop.send_replace(true);
    // No detached copy can keep policy or snapshot ownership past API shutdown.
    drop(backup_copy.lock().await);
    unix_task.await??;
    if let Some(t) = tcp_task {
        t.await??;
    }
    if let Err(error) = std::fs::remove_file(&config.socket)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        return Err(Error::file(&config.socket, error));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
