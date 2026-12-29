//! A metadata-only confirmed read for the shell's dedicated consumer.
//! The caller owns the applied checkpoint. Broker acks never advance it.
use async_nats::jetstream;
use clap::{Arg, ArgMatches, Command};
use command_surface::{Failure, FailureKind};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sinex_protocol::{
    Confirmed, ConfirmedConsumer, ConfirmedConsumerReply, DeliveredCompletion, SnapshotComplete,
    SnapshotCursor, SnapshotNext, SnapshotQuery, SnapshotReading, SnapshotReply, SnapshotStart,
    Subjects,
};
use std::path::PathBuf;
use std::time::Duration;

const IDENTITY: &str = "sinnix-shell";
const TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
enum Cursor {
    Snapshot {
        cursor: Option<SnapshotCursor>,
    },
    Seeded {
        snapshot: SnapshotComplete,
    },
    Applied {
        position: i64,
        scope: String,
        completion: DeliveredCompletion,
    },
}

pub(crate) fn command() -> Command {
    nats_arguments(
        Command::new("execution-feed")
            .about("Read one resumable page of the shell's confirmed execution feed as JSON")
            .arg(
                Arg::new("cursor")
                    .long("cursor")
                    .value_parser(clap::value_parser!(PathBuf))
                    .help("the caller's snapshot continuation or last fully applied cursor"),
            ),
        true,
    )
}

pub(crate) fn nats_arguments(command: Command, required: bool) -> Command {
    command
        .arg(
            Arg::new("nats")
                .long("nats")
                .required(required)
                .requires_all(["subject-root", "password-file"])
                .help("NATS server address without a username or password"),
        )
        .arg(
            Arg::new("subject-root")
                .long("subject-root")
                .requires("nats"),
        )
        .arg(
            Arg::new("password-file")
                .long("password-file")
                .requires("nats")
                .value_parser(clap::value_parser!(PathBuf)),
        )
}

fn failure(kind: FailureKind, message: impl std::fmt::Display) -> Failure {
    Failure::new(kind, message.to_string())
}

async fn connect(args: &ArgMatches) -> Result<(async_nats::Client, Subjects), Failure> {
    let address = args.get_one::<String>("nats").expect("required");
    if address.contains('@') {
        return Err(failure(
            FailureKind::BadRequest,
            "use the dedicated shell password file",
        ));
    }
    let root = args.get_one::<String>("subject-root").expect("required");
    let password =
        std::fs::read_to_string(args.get_one::<PathBuf>("password-file").expect("required"))
            .map_err(|error| failure(FailureKind::Io, error))?;
    let subjects = Subjects::new(root);
    let client = async_nats::ConnectOptions::with_user_and_password(
        IDENTITY.into(),
        password.trim_end_matches('\n').into(),
    )
    .custom_inbox_prefix(subjects.inbox_prefix(IDENTITY))
    .connection_timeout(TIMEOUT)
    .connect(address.as_str())
    .await
    .map_err(|error| failure(FailureKind::NotRunning, error))?;
    Ok((client, subjects))
}

pub(crate) async fn lookup(
    args: &ArgMatches,
    request: sinex_protocol::nats::ExecutionLookup,
) -> Result<Value, Failure> {
    let (client, subjects) = connect(args).await?;
    let reply = sinex_transport::replies::request_json(
        &client,
        subjects.request(IDENTITY),
        IDENTITY,
        &crate::execution::operation(request),
        TIMEOUT,
    )
    .await
    .map_err(|error| failure(FailureKind::NotRunning, error))?;
    crate::execution::result(reply)
}

pub(crate) async fn run(args: &ArgMatches) -> Result<Value, Failure> {
    let cursor = match args.get_one::<PathBuf>("cursor") {
        Some(path) => serde_json::from_reader(
            std::fs::File::open(path).map_err(|error| failure(FailureKind::Io, error))?,
        )
        .map_err(|error| failure(FailureKind::BadRequest, error))?,
        None => Cursor::Snapshot { cursor: None },
    };
    let (client, subjects) = connect(args).await?;
    match cursor {
        Cursor::Snapshot { cursor } => snapshot(&client, &subjects, cursor).await,
        other => next(&client, &subjects, other).await,
    }
}

async fn snapshot(
    client: &async_nats::Client,
    subjects: &Subjects,
    cursor: Option<SnapshotCursor>,
) -> Result<Value, Failure> {
    let request = command_surface::RunnableRequest::new(
        "snapshot",
        serde_json::to_value(SnapshotQuery { cursor }).expect("snapshot query serializes"),
        sinex_model::OperationId::new().to_string(),
    );
    let answer: command_surface::Answer<SnapshotReply> = sinex_transport::replies::request_json(
        client,
        subjects.request(IDENTITY),
        IDENTITY,
        &request,
        TIMEOUT,
    )
    .await
    .map_err(|error| failure(FailureKind::NotRunning, error))?;
    let reply = match answer.outcome {
        command_surface::Outcome::Ok(value)
        | command_surface::Outcome::Empty(value)
        | command_surface::Outcome::Degraded { value, .. } => value,
        command_surface::Outcome::Error(error)
        | command_surface::Outcome::ErrorAfter { error, .. } => return Err(error),
    };
    match reply {
        SnapshotReply::Page { events, next } => {
            // Snapshot bodies can be guarded. The feed exports the same
            // references as the stream, plus the accepted lifecycle state.
            let mut visible = Vec::with_capacity(events.len());
            for row in events {
                let reference = match row.event {
                    SnapshotReading::Inline(event) => sinex_protocol::EventReference {
                        event: event.id,
                        commit_seq: event.commit_seq,
                        event_type: event.event_type,
                        class: event.class,
                    },
                    SnapshotReading::Reference(reference) => reference,
                };
                if reference.class != sinex_model::Class::Guarded
                    || !matches!(
                        reference.event_type.as_str(),
                        "command.reported" | "terminal.reported"
                    )
                {
                    return Err(failure(
                        FailureKind::Refused,
                        "snapshot is outside the exact execution feed scope",
                    ));
                }
                visible.push(json!({"reference": reference, "archived":row.archived, "lifecycle_position":row.lifecycle_position}));
            }
            let cursor = match next {
                SnapshotNext::More { cursor } => Cursor::Snapshot {
                    cursor: Some(cursor),
                },
                SnapshotNext::Complete { complete } => Cursor::Seeded { snapshot: complete },
            };
            Ok(json!({"state":"snapshot_page","events":visible,"next":cursor}))
        }
        SnapshotReply::Restart { reason } => {
            Ok(json!({"state":"snapshot_required","reason":reason}))
        }
        SnapshotReply::Unavailable { reason } => Err(failure(FailureKind::NotRunning, reason)),
    }
}

async fn next(
    client: &async_nats::Client,
    subjects: &Subjects,
    cursor: Cursor,
) -> Result<Value, Failure> {
    let (after, expected_scope, completion, start) = match cursor {
        Cursor::Seeded { snapshot } => (
            snapshot.position,
            snapshot.scope,
            None,
            Some(SnapshotStart {
                stream_instance: snapshot.stream_instance,
                last: snapshot.last,
            }),
        ),
        Cursor::Applied {
            position,
            scope,
            completion,
        } => (position, scope, Some(completion), None),
        Cursor::Snapshot { .. } => unreachable!("snapshot pages use their own command path"),
    };
    let covered = completion
        .as_ref()
        .map(|marker| marker.stream_sequence)
        .or_else(|| start.as_ref()?.last.as_ref().map(|last| last.sequence));
    let request = ConfirmedConsumer {
        after,
        completion,
        start,
        cache: IDENTITY.into(),
        status_only: false,
    };
    // Check the current scope before asking the daemon to reset a durable.
    let status = ConfirmedConsumer {
        status_only: true,
        ..request.clone()
    };
    let current = provision(client, subjects, &status).await?;
    if !matches!(&current, ConfirmedConsumerReply::Provisioned { scope, .. } if scope == &expected_scope)
    {
        return match current {
            ConfirmedConsumerReply::Refused(reason) => {
                Err(failure(FailureKind::Refused, reason.reason))
            }
            _ => Ok(json!({"state":"snapshot_required","reason":"consumer scope changed"})),
        };
    }
    let reply = provision(client, subjects, &request).await?;
    match reply {
        ConfirmedConsumerReply::Provisioned {
            stream,
            consumer,
            stream_instance: Some(instance),
            scope,
            ..
        } if scope == expected_scope
            && stream == subjects.confirmed_stream()
            && consumer == subjects.consumer_name(&scope) =>
        {
            let js = jetstream::new(client.clone());
            let mut stream = js
                .get_stream(stream)
                .await
                .map_err(|e| failure(FailureKind::NotRunning, e))?;
            let consumer = stream
                .get_consumer(&consumer)
                .await
                .map_err(|e| failure(FailureKind::NotRunning, e))?;
            let answer = tokio::time::timeout(
                TIMEOUT,
                read_position(consumer, subjects, after, scope, instance),
            )
            .await
            .unwrap_or_else(|_| Ok(json!({"state":"idle"})))?;
            let held = stream
                .info()
                .await
                .map_err(|e| failure(FailureKind::NotRunning, e))?
                .state
                .first_sequence;
            if lost_delivery(covered, held) {
                return Ok(json!({
                    "state":"snapshot_required",
                    "reason":"deliveries after the applied position have left the stream",
                }));
            }
            Ok(answer)
        }
        ConfirmedConsumerReply::SnapshotRequired { .. } => Ok(json!({"state":"snapshot_required"})),
        ConfirmedConsumerReply::Gap { reason, .. } => Ok(json!({"state":"gap","reason":reason})),
        ConfirmedConsumerReply::Refused(reason) => {
            Err(failure(FailureKind::Refused, reason.reason))
        }
        _ => Err(failure(
            FailureKind::Refused,
            "confirmed consumer response disagrees with the execution scope",
        )),
    }
}

// Provisioning already verified the marker or snapshot boundary. It can
// leave during the read, but the next sequence must still be in the window.
// An empty snapshot covers no messages, so sequence one is needed.
fn lost_delivery(covered: Option<u64>, first: u64) -> bool {
    first > covered.unwrap_or(0).saturating_add(1)
}

#[cfg(test)]
mod tests;

async fn provision(
    client: &async_nats::Client,
    subjects: &Subjects,
    request: &ConfirmedConsumer,
) -> Result<ConfirmedConsumerReply, Failure> {
    sinex_transport::replies::request_json(
        client,
        subjects.confirmed_consumer(IDENTITY),
        IDENTITY,
        request,
        TIMEOUT,
    )
    .await
    .map_err(|e| failure(FailureKind::NotRunning, e))
}

async fn read_position(
    consumer: jetstream::consumer::PullConsumer,
    subjects: &Subjects,
    after: i64,
    scope: String,
    instance: String,
) -> Result<Value, Failure> {
    let control = subjects.confirmed_control();
    let visible: Vec<_> = ["command.reported", "terminal.reported"]
        .iter()
        .flat_map(|kind| {
            [
                subjects.confirmed_event("guarded", kind),
                subjects.confirmed_lifecycle("guarded", kind),
            ]
        })
        .collect();
    let mut changes = Vec::new();
    let mut messages = consumer
        .messages()
        .await
        .map_err(|e| failure(FailureKind::NotRunning, e))?;
    while let Some(message) = messages.next().await {
        let message = message.map_err(|e| failure(FailureKind::NotRunning, e))?;
        if message.subject.as_str() != control
            && !visible
                .iter()
                .any(|subject| message.subject.as_str() == subject)
        {
            return Err(failure(
                FailureKind::Refused,
                "message is outside the exact execution feed scope",
            ));
        }
        let confirmed: Confirmed = serde_json::from_slice(&message.payload)
            .map_err(|e| failure(FailureKind::Refused, e))?;
        let position = match &confirmed {
            Confirmed::PositionComplete { commit_seq } => {
                if *commit_seq > after {
                    let info = message
                        .info()
                        .map_err(|e| failure(FailureKind::Refused, e))?;
                    let completion = DeliveredCompletion {
                        stream_instance: instance,
                        stream_sequence: info.stream_sequence,
                        fingerprint: DeliveredCompletion::fingerprint(
                            info.stream_sequence,
                            info.published.unix_timestamp_nanos(),
                            message.subject.as_str(),
                            &message.payload,
                        ),
                    };
                    message
                        .double_ack()
                        .await
                        .map_err(|e| failure(FailureKind::NotRunning, e))?;
                    return Ok(json!({
                        "state":"complete","changes":changes,
                        "next":Cursor::Applied { position:*commit_seq, scope, completion }
                    }));
                }
                None
            }
            Confirmed::Event(reference) => Some(reference.commit_seq),
            Confirmed::Archived(change) => Some(change.archived_seq),
            Confirmed::Restored(change) => Some(change.restored_seq),
            Confirmed::Tombstoned {
                commit_seq: Some(position),
                ..
            } => Some(*position),
            Confirmed::Tombstoned {
                commit_seq: None, ..
            } => {
                return Ok(json!({"state":"gap","reason":"tombstone position is unknown"}));
            }
            Confirmed::Gap { reason } => return Ok(json!({"state":"gap","reason":reason})),
        };
        if position.is_some_and(|position| position > after) {
            changes.push(confirmed);
        }
        message
            .double_ack()
            .await
            .map_err(|e| failure(FailureKind::NotRunning, e))?;
    }
    Err(failure(
        FailureKind::NotRunning,
        "confirmed consumer stopped before completion",
    ))
}
