//! Confirmed-stream messages a consumer names: the last message before a
//! snapshot's database read, and the completion marker it applied last. Sinex
//! reads each back from the broker; nothing the consumer sends is trusted
//! beyond that lookup.
use crate::{Error, Result};
use async_nats::jetstream::{
    message::StreamMessage,
    stream::{RawMessageErrorKind, Stream},
};
use sinex_protocol::{Confirmed, DeliveredCompletion, LastStreamMessage};

/// Why a named message cannot start delivery.
pub(super) enum Refusal {
    /// The message is gone or different: the consumer needs a new snapshot.
    Changed,
    /// The broker could not answer; ask again.
    Unavailable(Error),
}
impl From<Error> for Refusal {
    fn from(error: Error) -> Self {
        Self::Unavailable(error)
    }
}

fn fingerprint(message: &StreamMessage) -> String {
    DeliveredCompletion::fingerprint(
        message.sequence,
        message.time.unix_timestamp_nanos(),
        message.subject.as_str(),
        &message.payload,
    )
}

/// Call before opening the snapshot's database read. Publication follows
/// commit, so the later read covers every event through this message.
pub(super) async fn last(
    stream: &Stream,
    subjects: &sinex_protocol::Subjects,
) -> Result<Option<LastStreamMessage>> {
    let state = &stream.cached_info().state;
    if state.messages == 0 {
        return Ok(None);
    }
    // A subject purge can leave the highest assigned sequence empty.
    let message = stream
        .get_last_raw_message_by_subject(&subjects.confirmed_all())
        .await
        .map_err(Error::nats)?;
    Ok(Some(LastStreamMessage {
        sequence: message.sequence,
        fingerprint: fingerprint(&message),
    }))
}

async fn read(
    stream: &Stream,
    sequence: u64,
    expected: &str,
) -> std::result::Result<StreamMessage, Refusal> {
    let message = stream.get_raw_message(sequence).await.map_err(|error| {
        if error.kind() == RawMessageErrorKind::NoMessageFound {
            Refusal::Changed
        } else {
            Refusal::Unavailable(Error::nats(error))
        }
    })?;
    if fingerprint(&message) != expected {
        return Err(Refusal::Changed);
    }
    Ok(message)
}

/// Delivery from the first message, while the stream still holds it.
pub(super) fn from_first(stream: &Stream) -> std::result::Result<u64, Refusal> {
    if stream.cached_info().state.first_sequence > 1 {
        return Err(Refusal::Changed);
    }
    Ok(1)
}

/// The first sequence to deliver after an applied snapshot.
pub(super) async fn after_snapshot(
    stream: &Stream,
    last: &Option<LastStreamMessage>,
) -> std::result::Result<u64, Refusal> {
    match last {
        // The snapshot found an empty stream; messages that came after it and
        // have already left cannot be told from none.
        None => from_first(stream),
        Some(last) => {
            read(stream, last.sequence, &last.fingerprint).await?;
            last.sequence.checked_add(1).ok_or(Refusal::Changed)
        }
    }
}

/// Check that `marker` is this stream instance's completion marker for
/// `position`; delivery resumes at the marker itself.
pub(super) async fn completion(
    stream: &Stream,
    marker: &DeliveredCompletion,
    position: i64,
    control_subject: &str,
) -> std::result::Result<u64, Refusal> {
    if marker.stream_instance != crate::publisher::stream_instance(stream)
        || marker.stream_sequence == 0
    {
        return Err(Refusal::Changed);
    }
    let message = read(stream, marker.stream_sequence, &marker.fingerprint).await?;
    if message.subject.as_str() != control_subject
        || !matches!(serde_json::from_slice::<Confirmed>(&message.payload), Ok(Confirmed::PositionComplete { commit_seq }) if commit_seq == position)
    {
        return Err(Refusal::Changed);
    }
    Ok(marker.stream_sequence)
}
