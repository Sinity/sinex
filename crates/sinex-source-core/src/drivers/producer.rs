//! Producing to `sinexd` over the NATS ingress, for processes that run sources
//! outside the daemon: `sinex-session` and capture nodes.
//!
//! A poll goes through the same driver and drain `sinexd` uses. Then:
//!
//! 1. the material's encoded bytes are staged under the producer's local
//!    frame directory (`sinex_transport::frame_bytes`) and transferred to
//!    Sinex; the producer waits for Sinex's verified acknowledgment of the
//!    material before sending anything that cites it;
//! 2. the events go in frames that each fit one NATS message;
//! 3. only when every frame of a batch is acknowledged does the binding's
//!    cursor (and parser carry) advance, in a state file next to the spool.
//!
//! Before a batch's first frame is sent, the frames and the position after them
//! are written to an unacknowledged-frames file. A producer that stops anywhere before the
//! position is saved sends those same frames again on its next start
//! ([`Producer::position`]), and Sinex answers frames it already recorded from
//! the record, so nothing is read into a second material or admitted twice.
//!
//! Encoded frame bytes travels in [`Ingress::Chunk`] frames on every host. A
//! frame too large for one message is encoded in the same local frame bytes
//! format, and an [`Ingress::LargeFrame`] names the identity of its decoded JSON.
use sinex_transport::frame_bytes;

/// The original publication names both the binding and the immutable material.
pub fn material_frame(binding: &str, material: sinex_model::MaterialId) -> String {
    format!("{binding}/material/{material}")
}

mod staging;
use staging::Snapshots;

use crate::drivers::{self, Acquired, DriverError, MaterialSink};
use crate::{Limits, Source};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sinex_model::{BatchKind, FrameRefusal, Origin, RecordOutcome, RunId};
use sinex_protocol::{
    Acknowledgment, Ingress, MaterialFrame, ProducerEvent, ProducerFailure, ProducerHello,
    ProducerWelcome, Subjects,
};
use sinex_transport::producer::Submission;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Event frames stay well under NATS's default 1 MiB message limit.
const FRAME_BYTES: usize = 512 * 1024;
/// How long to wait for an acknowledgment before asking what Sinex has.
/// How long a producer waits for Sinex to answer a frame before it treats
/// the frame as unacknowledged and keeps capturing.
pub const ACK_WAIT: Duration = Duration::from_secs(30);

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("driver: {0}")]
    Driver(#[from] DriverError),
    #[error("NATS: {0}")]
    Nats(String),
    #[error("state file {0}: {1}")]
    State(PathBuf, String),
    #[error("Sinex refused frame {frame}: {reason}")]
    Refused {
        frame: String,
        reason: String,
        recorded: bool,
        kind: FrameRefusal,
    },
    #[error("producer configuration: {0}")]
    Configuration(String),
    #[error("local storage: {0}")]
    Local(String),
    #[error("no acknowledgment for frame {0}")]
    NoAck(String),
}

fn nats(e: impl std::fmt::Display) -> Error {
    Error::Nats(e.to_string())
}

fn submit_error(error: sinex_transport::producer::SubmitError) -> Error {
    match error {
        sinex_transport::producer::SubmitError::NoAck(frame) => Error::NoAck(frame),
        sinex_transport::producer::SubmitError::AckConflict{frame,..}=>Error::Refused {
            frame,reason:"the recorded acknowledgment belongs to different offered bytes; the stored frame needs the operator to intervene".into(),kind:FrameRefusal::Conflict,recorded:true,
        },
        sinex_transport::producer::SubmitError::Refused {
            frame,
            reason,
            kind,
        } => Error::Refused {
            frame,
            reason,
            kind,
            recorded: true,
        },
        other => nats(other),
    }
}

/// The producer's local frame-bytes root. Its frame directories keep
/// bytes until an authenticated acknowledgment from Sinex confirms the frame.
#[derive(Clone)]
pub struct Store(PathBuf);
impl Store {
    pub fn open(root: &Path) -> std::io::Result<Self> {
        std::fs::create_dir_all(root)?;
        Ok(Self(root.to_owned()))
    }
}

/// A binding's committed position, kept by the producer.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Position {
    pub cursor: Value,
    pub carry: Value,
    #[serde(default)]
    pub capture_failures: Vec<CaptureFailure>,
}

impl Position {
    /// Restart and live publication report the same durable failures.
    pub fn report_failures(&self, health: &mut super::spool_health::Backlog) {
        health.capture_failures = self.capture_failures.len();
        health.last_capture_failure = self
            .capture_failures
            .last()
            .map(|failure| failure.reason.clone());
    }

    /// Cleanup uses the same durable failures on a fresh acknowledgment and
    /// after restart. Path equality here is byte-for-byte, including separators.
    pub fn release_spool(&self, reader: &mut dyn crate::Reader) -> Result<usize, DriverError> {
        let held = self
            .capture_failures
            .iter()
            .flat_map(|failure| &failure.ranges)
            .map(|range| range.path.as_os_str())
            .collect();
        reader.release_spool(&self.cursor, &held)
    }

    fn path(dir: &Path, binding: &str) -> PathBuf {
        let safe: String = binding
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        dir.join(format!("{safe}.json"))
    }

    pub fn load(dir: &Path, binding: &str) -> Result<Self, Error> {
        let path = Self::path(dir, binding);
        match std::fs::File::open(&path) {
            Ok(file) => read_state(file, &path),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(error) => Err(Error::State(path, error.to_string())),
        }
    }

    /// Write a temporary file, sync it to disk, then rename it over the old one.
    pub fn save(&self, dir: &Path, binding: &str) -> Result<(), Error> {
        store_state(&Self::path(dir, binding), self)
    }
}

/// Encode the material's bytes again from its range in the spool. False when
/// the range is shorter than when it was captured or holds other bytes.
fn encode_spooled(
    source: &CapturedRange,
    length: u64,
    snapshots: &Snapshots,
) -> Result<bool, String> {
    let mut file = std::fs::File::open(&source.path).map_err(|error| error.to_string())?;
    std::io::Seek::seek(&mut file, std::io::SeekFrom::Start(source.offset))
        .map_err(|error| error.to_string())?;
    let mut bytes = file.take(source.length);
    let blob = if source.length == length {
        snapshots.put_reader(bytes)?
    } else {
        let decoded =
            drivers::live_stream::material_bytes(&mut bytes).map_err(|error| error.to_string())?;
        // A short range of bare payload has the right hash without being
        // the captured frames.
        if bytes.limit() != 0 {
            return Ok(false);
        }
        snapshots.put_reader(decoded.as_slice())?
    };
    Ok(blob == source.blob)
}

/// A batch being sent: its frames and the position after them. Written
/// and synced to disk before the first frame goes out and removed once the position is
/// saved.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct UnacknowledgedFrames {
    frames: Vec<Ingress>,
    position: Position,
    sources: Vec<CapturedRange>,
    mismatch: Option<ByteMismatch>,
    skip_position: Option<Position>,
    // Keep pending batches readable by the previous producer during a rollback.
    records: u64,
    #[serde(default)]
    refusal: Option<FrameRefusal>,
    #[serde(default)]
    reporting_failure: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CapturedRange {
    #[serde(with = "path_bytes")]
    pub path: PathBuf,
    pub offset: u64,
    pub length: u64,
    pub blob: String,
}

impl CapturedRange {
    fn for_material(spool: &Path, material: &MaterialFrame) -> Self {
        let manifest = &material.manifest;
        let mut length = material.length;
        let path = if let Some(segment) = manifest.detail("spool_segment").as_u64() {
            if let Some(times) = manifest.detail("received_ns").as_array() {
                // A failed tail is stored verbatim. Only intact records had
                // their headers removed when constructing the material.
                let frames = times.iter().filter(|time| !time.is_null()).count();
                length += (drivers::live_stream::HEADER_LEN * frames) as u64;
                spool.join(format!("{segment:012}.stream"))
            } else {
                spool.join(format!("{segment:012}.ndjson"))
            }
        } else if let Some(file) = manifest.detail("file").as_str() {
            spool.join(file)
        } else {
            manifest
                .path
                .as_ref()
                .map(PathBuf::from)
                .unwrap_or_else(|| spool.to_owned())
        };
        Self {
            path,
            offset: manifest.file_offset.unwrap_or(0),
            length,
            blob: material.blob.clone(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CaptureFailure {
    pub ranges: Vec<CapturedRange>,
    pub reason: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ByteMismatch {
    fingerprint: String,
    reason: String,
    attempts: u8,
}

impl UnacknowledgedFrames {
    fn path(dir: &Path, binding: &str) -> PathBuf {
        Position::path(dir, binding).with_extension("unacknowledged.json")
    }

    fn load(dir: &Path, binding: &str) -> Result<Option<Self>, Error> {
        let path = Self::path(dir, binding);
        match std::fs::File::open(&path) {
            Ok(file) => {
                let value: Value = read_state(file, &path)?;
                if value.get("sources").is_none() || value.get("records").is_none() {
                    return Err(Error::State(path,"unsupported unacknowledged-frame format; drain the old producer first, then upgrade".into()));
                }
                serde_json::from_value(value)
                    .map(Some)
                    .map_err(|error| Error::State(path, error.to_string()))
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(Error::State(path, error.to_string())),
        }
    }

    fn save(&self, dir: &Path, binding: &str) -> Result<(), Error> {
        let path = Self::path(dir, binding);
        store_state(&path, self)
    }

    fn clear(dir: &Path, binding: &str) -> Result<(), Error> {
        let path = Self::path(dir, binding);
        match std::fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(Error::State(path, e.to_string())),
        }
    }
}

fn read_state<T: serde::de::DeserializeOwned>(
    file: std::fs::File,
    path: &Path,
) -> Result<T, Error> {
    let prepared=hashed_blobs::Prepared::inspect(file,None,hashed_blobs::ReadLimits::default()).map_err(|error|Error::State(path.to_owned(),format!("invalid encoded producer state: {error}; drain the old producer first, then upgrade")))?;
    let reader = prepared
        .reader(None, hashed_blobs::ReadLimits::default())
        .map_err(|error| Error::State(path.to_owned(), error.to_string()))?;
    serde_json::from_reader(std::io::BufReader::new(reader))
        .map_err(|error| Error::State(path.to_owned(), error.to_string()))
}
fn store_state(path: &Path, value: &impl Serialize) -> Result<(), Error> {
    let directory = path
        .parent()
        .ok_or_else(|| Error::State(path.to_owned(), "state path has no parent".into()))?;
    std::fs::create_dir_all(directory)
        .map_err(|error| Error::State(path.to_owned(), error.to_string()))?;
    sinex_transport::durable::write_replacing(path, 0o600, |file| {
        let preparation =
            hashed_blobs::Preparation::new(directory).map_err(std::io::Error::other)?;
        let mut writer = preparation
            .plain_writer(file.try_clone()?, 3)
            .map_err(std::io::Error::other)?;
        serde_json::to_writer(&mut writer, value)?;
        drop(writer.finish().map_err(std::io::Error::other)?);
        Ok(())
    })
    .map_err(|(_, error)| Error::State(path.to_owned(), error.to_string()))
}

pub struct Producer {
    health: std::collections::HashMap<String, super::spool_health::Counter>,
    resumed: std::collections::HashSet<String>,
    name: String,
    subjects: Subjects,
    client: async_nats::Client,
    acks: async_nats::Subscriber,
    /// The local content store, when `sinexd` does not share it: material
    /// bytes and oversized frames are then sent in chunks.
    upload: Option<Store>,
    ack_wait: Duration,
    /// The largest message the server accepts.
    max_message: usize,
    publication: sinex_transport::backup::Publication,
}

impl Producer {
    /// Hold this lock across the whole position, poll, produce and spool-removal
    /// operation. Acquisition runs independently of this lock.
    pub fn publication(&self) -> sinex_transport::backup::Publication {
        self.publication.clone()
    }

    /// Health is an ephemeral snapshot, never an admission or an acknowledgment.
    pub async fn report_capture(
        &self,
        status: &sinex_protocol::nats::CaptureStatus,
    ) -> Result<(), String> {
        let bytes = serde_json::to_vec(status).map_err(|error| error.to_string())?;
        self.client
            .publish(self.subjects.connect(&self.name), bytes.into())
            .await
            .map_err(|error| error.to_string())
    }

    pub async fn backup_responder(
        &self,
        capture: std::sync::Arc<
            dyn Fn(
                    std::sync::Arc<std::sync::atomic::AtomicBool>,
                ) -> Result<sinex_transport::backup::Captured, String>
                + Send
                + Sync,
        >,
    ) -> Result<sinex_transport::backup::BackupResponder, String> {
        sinex_transport::backup::BackupResponder::start(
            self.client.clone(),
            self.subjects.clone(),
            self.name.clone(),
            self.publication.clone(),
            capture,
        )
        .await
    }

    pub fn monitor(&mut self, binding: &str, counter: super::spool_health::Counter) {
        self.health.insert(binding.to_owned(), counter);
    }

    pub fn unacknowledged_position(binding: &str, state: &Path) -> Result<Option<Position>, Error> {
        Ok(UnacknowledgedFrames::load(state, binding)?.map(|batch| batch.position))
    }

    fn frames_changed(&self, binding: &str, frames: usize) {
        if let Some(counter) = self.health.get(binding) {
            counter.lock().unwrap().frames = frames;
        }
    }

    /// Number of prepared transport frames still awaiting acknowledgment.
    /// Reading it needs no connection, so health can report during an outage.
    pub fn unacknowledged_frames(binding: &str, state: &Path) -> Result<usize, Error> {
        Ok(UnacknowledgedFrames::load(state, binding)?.map_or(0, |batch| batch.frames.len()))
    }

    /// Connect as `name` (a valid producer name: lowercase, digits, `-`, `_`),
    /// with the password in `password_file` when the URL names a user.
    pub async fn connect(
        url: &str,
        password_file: Option<&std::path::Path>,
        subjects: Subjects,
        name: &str,
        hello: &ProducerHello,
    ) -> Result<Self, Error> {
        if !sinex_protocol::nats::valid_producer(name) {
            return Err(Error::Nats(format!("invalid producer name {name:?}")));
        }
        let client = crate::nats::connect(url, password_file)
            .await
            .map_err(Error::Nats)?;
        let acks = client.subscribe(subjects.ack(name)).await.map_err(nats)?;
        let welcome: ProducerWelcome = sinex_transport::replies::request_json(
            &client,
            subjects.connect(name),
            name,
            hello,
            ACK_WAIT,
        )
        .await
        .map_err(nats)?;
        if let ProducerWelcome::Refused { reason } = welcome {
            return Err(Error::Configuration(reason));
        }
        let max_message = client.server_info().max_payload;
        Ok(Self {
            health: Default::default(),
            resumed: Default::default(),
            name: name.to_owned(),
            subjects,
            client,
            acks,
            upload: None,
            ack_wait: ACK_WAIT,
            max_message,
            publication: Default::default(),
        })
    }

    /// Send material bytes from `store` in chunks, for a producer whose host
    /// does not share `sinexd`'s content store (a capture node).
    pub fn with_ack_wait(mut self, wait: Duration) -> Self {
        self.ack_wait = wait;
        self
    }

    pub fn upload_bytes(mut self, store: Store) -> Self {
        self.upload = Some(store);
        self
    }

    /// The binding's committed position. A batch a stop left unacknowledged
    /// before its position was saved is sent again first (Sinex answers its
    /// recorded frames from the record), and its position is saved.
    /// A recovered batch consumes this turn, before polling the next input.
    pub async fn position(
        &mut self,
        binding: &str,
        state: &Path,
        store: &Store,
    ) -> Result<(Position, bool), Error> {
        if let Some(mut batch) = UnacknowledgedFrames::load(state, binding)? {
            if let Some(kind @ FrameRefusal::Conflict) = batch.refusal {
                return Err(Error::Refused {
                    frame: batch
                        .frames
                        .first()
                        .map_or(binding, Ingress::frame)
                        .to_owned(),
                    reason: "saved terminal frame refusal needs the operator to intervene".into(),
                    recorded: true,
                    kind,
                });
            }
            let restarting = !self.resumed.contains(binding);
            if restarting || matches!(batch.frames.first(), Some(Ingress::Material { .. })) {
                if let Some(frame) = batch.frames.first_mut() {
                    let (prepared, _) =
                        Submission::sized(frame, self.max_message).map_err(submit_error)?;
                    let names = prepared.recorded_names();
                    let recorded = self
                        .recorded(&names)
                        .await?
                        .into_iter()
                        .map(|ack| prepared.check_ack(ack).map_err(submit_error))
                        .collect::<Result<Vec<_>, _>>()?;
                    if let Some((kind, reason)) = recorded
                        .iter()
                        .filter_map(Acknowledgment::refusal)
                        .find(|(kind, _)| *kind == FrameRefusal::Conflict)
                    {
                        return Err(Error::Refused {
                            frame: prepared.name().to_owned(),
                            reason: reason.to_owned(),
                            recorded: true,
                            kind,
                        });
                    }
                    let retryable = |kind| {
                        matches!(
                            kind,
                            Some(FrameRefusal::Malformed | FrameRefusal::Configuration)
                        ) || (kind == Some(FrameRefusal::Content)
                            && matches!(frame, Ingress::Material { .. }))
                    };
                    if let Ingress::Material { material, .. } = &*frame
                        && recorded.iter().any(|ack| {
                            matches!(
                                &ack.result,
                                sinex_protocol::FrameResult::Admitted { material: Some(id), .. }
                                    if *id == material.id
                            )
                        })
                    {
                        // The authenticated receipt above matched the exact frame
                        // body. Its spool tail can have vanished in the crash.
                        self.clear_frame(prepared.name(), store)?;
                        batch.frames.remove(0);
                        batch.mismatch = None;
                        batch.refusal = None;
                        self.frames_changed(binding, batch.frames.len());
                    } else if restarting
                        && (retryable(batch.refusal)
                            || recorded
                                .iter()
                                .filter_map(Acknowledgment::refusal)
                                .any(|(kind, _)| retryable(Some(kind))))
                    {
                        retry(frame);
                        batch.refusal = None;
                        batch.mismatch = None;
                        batch.save(state, binding)?;
                    }
                }
                self.resumed.insert(binding.to_owned());
            }
            self.deliver_batch(&mut batch, state, binding, store, None)
                .await?;
            self.commit_batch(&batch.position, state, binding)?;
            return Ok((batch.position, true));
        }
        self.resumed.insert(binding.to_owned());
        Ok((Position::load(state, binding)?, false))
    }

    fn acknowledged(&self, binding: &str, position: &Position) {
        if let Some(counter) = self.health.get(binding) {
            let mut health = counter.lock().unwrap();
            health.acknowledged(&position.cursor);
            position.report_failures(&mut health);
        }
    }

    fn commit_batch(&self, position: &Position, state: &Path, binding: &str) -> Result<(), Error> {
        position.save(state, binding)?;
        UnacknowledgedFrames::clear(state, binding)?;
        self.acknowledged(binding, position);
        Ok(())
    }

    /// Content failures are already stored on the material. Byte failures
    /// rebuild from the spool; malformed frames stop this binding with an error.
    /// Returns whether a recorded failure covered the whole material.
    async fn deliver_batch(
        &mut self,
        batch: &mut UnacknowledgedFrames,
        state: &Path,
        binding: &str,
        store: &Store,
        mut captured: Option<&Snapshots>,
    ) -> Result<bool, Error> {
        while let Some(frame) = batch.frames.first() {
            let prepared = match captured.take() {
                Some(captured) => self.prepare(frame, captured, store),
                None => self.rebuild(frame, &batch.sources, store),
            };
            // The journal owns the pending frame through delivery. A large
            // message uses the same frame name for its staged bytes.
            let (result, staged) = match prepared {
                Ok(prepared) => {
                    let staged = matches!(
                        prepared.as_ref(),
                        Ingress::Material { .. } | Ingress::LargeFrame { .. }
                    );
                    (self.deliver(prepared, store).await, staged)
                }
                Err(error) => (Err(error), false),
            };
            match result {
                Ok(_) => {}
                Err(Error::Refused {
                    reason,
                    recorded: true,
                    kind: FrameRefusal::Content,
                    ..
                }) if matches!(frame, Ingress::Events { .. }) => {
                    eprintln!("{binding}: {reason}; material failure recorded");
                }
                Err(Error::Refused {
                    reason,
                    kind: FrameRefusal::Bytes,
                    ..
                }) => {
                    let fingerprint = fingerprint(&batch.sources)?;
                    let attempts = batch
                        .mismatch
                        .as_ref()
                        .filter(|m| m.fingerprint == fingerprint && m.reason == reason)
                        .map_or(1, |m| m.attempts.saturating_add(1));
                    batch.mismatch = Some(ByteMismatch {
                        fingerprint,
                        reason: reason.clone(),
                        attempts,
                    });
                    if staged {
                        self.clear_frame(frame.frame(), store)?;
                    }
                    if attempts < 3 {
                        retry(&mut batch.frames[0]);
                        batch.save(state, binding)?;
                        continue;
                    }
                    if batch.reporting_failure {
                        let refused = frame.frame().to_owned();
                        retry(&mut batch.frames[0]);
                        batch.save(state, binding)?;
                        return Err(Error::Refused {
                            frame: refused,
                            reason,
                            recorded: true,
                            kind: FrameRefusal::Bytes,
                        });
                    }
                    let failure_reason = format!("three identical byte refusals: {reason}");
                    let skipped_material = batch
                        .frames
                        .iter()
                        .any(|frame| matches!(frame, Ingress::Material { .. }));
                    let failed_events = if skipped_material {
                        None
                    } else {
                        match failed_events(&batch.frames, &failure_reason) {
                            Ok(frame) => Some(frame),
                            Err(error) => {
                                batch.refusal = Some(FrameRefusal::Malformed);
                                batch.save(state, binding)?;
                                return Err(error);
                            }
                        }
                    };
                    batch.position.capture_failures.push(CaptureFailure {
                        ranges: batch.sources.clone(),
                        reason: failure_reason,
                    });
                    if skipped_material {
                        if let Some(mut position) = batch.skip_position.take() {
                            position.capture_failures =
                                std::mem::take(&mut batch.position.capture_failures);
                            batch.position = position;
                        }
                        skip_material(
                            &mut batch.position.cursor,
                            &Position::load(state, binding)?.cursor,
                        );
                    }
                    // This position records the failure and keeps the original spool ranges.
                    // Dependent events are not sent for an unregistered material.
                    batch.reporting_failure = failed_events.is_some();
                    batch.frames = failed_events.into_iter().collect();
                    batch.mismatch = None;
                    batch.save(state, binding)?;
                    self.frames_changed(binding, batch.frames.len());
                    if !batch.frames.is_empty() {
                        continue;
                    }
                    return Ok(skipped_material);
                }
                Err(error) => {
                    if let Error::Refused {
                        recorded: true,
                        kind,
                        ..
                    } = &error
                    {
                        batch.refusal = Some(*kind);
                        batch.save(state, binding)?;
                        if matches!(kind, FrameRefusal::Content | FrameRefusal::Configuration)
                            && staged
                        {
                            self.clear_frame(frame.frame(), store)?;
                        }
                    }
                    return Err(error);
                }
            }
            let frame = batch.frames.remove(0);
            batch.refusal = None;
            batch.mismatch = None;
            // Keep the original batch until its position is durable. A retry
            // reuses the same identities and receipts for its accepted prefix.
            self.frames_changed(binding, batch.frames.len());
            if staged {
                self.clear_frame(frame.frame(), store)?;
            }
        }
        Ok(false)
    }

    fn rebuild<'a>(
        &self,
        frame: &'a Ingress,
        sources: &[CapturedRange],
        store: &Store,
    ) -> Result<Submission<'a>, Error> {
        let snapshots = Snapshots::default();
        let Ingress::Material { material, .. } = frame else {
            return self.prepare(frame, &snapshots, store);
        };
        for source in sources.iter().filter(|source| source.blob == material.blob) {
            let from_spool = encode_spooled(source, material.length, &snapshots);
            if matches!(from_spool, Ok(true)) {
                continue;
            }
            // A power loss can take the end of the spool, which is synced
            // later than the copy in the frame directory.
            let copy = frame_bytes::reader(
                self.frame_root(store),
                &self.name,
                frame.frame(),
                &source.blob,
                material.length,
            );
            let held = match copy {
                Ok(bytes) => snapshots.put_reader(bytes).map_err(Error::Local)? == source.blob,
                Err(frame_bytes::Error::Mismatch(_) | frame_bytes::Error::Invalid(_)) => false,
                Err(frame_bytes::Error::Storage(error))
                    if error.kind() == std::io::ErrorKind::NotFound =>
                {
                    false
                }
                // The copy may still be good. Its frame keeps the name it is
                // stored under, and a later try reads it again.
                Err(error) => return Err(Error::Local(error.to_string())),
            };
            if !held {
                from_spool.map_err(Error::Local)?;
                return Err(Error::Refused {
                    frame: frame.frame().into(),
                    reason: "spool bytes differ from the captured range".into(),
                    recorded: false,
                    kind: FrameRefusal::Bytes,
                });
            }
        }
        self.prepare(frame, &snapshots, store)
    }

    /// The root whose frame directories hold this producer's bytes.
    fn frame_root<'a>(&'a self, shared: &'a Store) -> &'a Path {
        &self.upload.as_ref().unwrap_or(shared).0
    }

    fn clear_frame(&self, frame: &str, shared: &Store) -> Result<(), Error> {
        frame_bytes::discard(self.frame_root(shared), &self.name, frame)
            .map_err(|e| Error::Local(e.to_string()))
    }

    /// Write the bytes `frame` needs to its frame directory: a material's
    /// bytes, and the frame itself when it is too large for one message, in
    /// which case a `LargeFrame` naming those bytes takes its place.
    fn prepare<'a>(
        &self,
        frame: &'a Ingress,
        snapshots: &Snapshots,
        shared: &Store,
    ) -> Result<Submission<'a>, Error> {
        let root = self.frame_root(shared);
        let (submission, body) =
            Submission::sized(frame, self.max_message).map_err(submit_error)?;
        if let Ingress::Material { material, .. } = frame {
            snapshots.place_in_frame(root, &self.name, frame.frame(), &material.blob)?;
        }
        if let (Some(body), Ingress::LargeFrame { blob, length, .. }) = (body, submission.as_ref())
        {
            frame_bytes::write(
                root,
                &self.name,
                submission.name(),
                blob,
                *length,
                body.as_slice(),
            )
            .map_err(|e| Error::Local(e.to_string()))?;
        }
        Ok(submission)
    }

    /// Transfer the encoded frame bytes, then submit the frame message.
    async fn deliver(
        &mut self,
        frame: Submission<'_>,
        shared: &Store,
    ) -> Result<Acknowledgment, Error> {
        if self.upload.is_some() {
            let root = self.frame_root(shared).to_owned();
            sinex_transport::producer::transfer_frame(
                &self.client,
                &self.subjects,
                &self.name,
                &mut self.acks,
                &root,
                frame.as_ref(),
                self.ack_wait,
            )
            .await
            .map_err(submit_error)?;
        }
        self.send(frame).await
    }

    /// Send one frame and wait for its acknowledgment.
    async fn send(&mut self, frame: Submission<'_>) -> Result<Acknowledgment, Error> {
        let name = frame.name();
        let ack = sinex_transport::producer::submit(
            &self.client,
            &self.subjects,
            &self.name,
            &mut self.acks,
            frame,
            self.ack_wait,
        )
        .await
        .map_err(submit_error)?;
        if let Some((kind, reason)) = ack.refusal() {
            return Err(Error::Refused {
                frame: name.to_owned(),
                reason: reason.to_owned(),
                recorded: true,
                kind,
            });
        }
        Ok(ack)
    }

    /// Which of these frames Sinex has recorded.
    pub async fn recorded(&self, frames: &[String]) -> Result<Vec<Acknowledgment>, Error> {
        sinex_transport::producer::recorded(
            &self.client,
            &self.subjects,
            &self.name,
            frames,
            &[],
            self.ack_wait,
        )
        .await
        .map_err(nats)
    }

    fn cursor_only(
        &self,
        state: &Path,
        binding: &str,
        position: &Position,
        changed: bool,
    ) -> Result<(), Error> {
        if changed {
            position.save(state, binding)?;
        }
        self.acknowledged(binding, position);
        Ok(())
    }

    /// Send what one poll acquired, then advance the binding's position. The
    /// poll must start at [`Producer::position`].
    pub async fn produce(
        &mut self,
        source: &dyn Source,
        input: &crate::binding::Binding,
        mut saved: Position,
        acquired: Acquired,
        sink: &Store,
        state: &Path,
    ) -> Result<Position, Error> {
        let binding = input.name.as_str();
        if source.spec().class == sinex_model::Class::Sealed {
            return Err(Error::Configuration(
                "sealed producer storage is unsupported".into(),
            ));
        }
        // A poll without material can only advance the cursor. There is
        // nothing to stage or parse and no original archive to reset carry.
        if acquired.material.is_none() {
            let changed = saved.cursor != acquired.cursor_without_material;
            saved.cursor = acquired.cursor_without_material;
            self.cursor_only(state, binding, &saved, changed)?;
            return Ok(saved);
        }
        let snapshots = Snapshots::default();
        let batches = drivers::batches(
            source,
            binding,
            RunId::new(),
            acquired,
            saved.carry.clone(),
            &snapshots,
            Limits::default(),
        )?;
        let class = batches
            .iter()
            .flat_map(|batch| batch.events())
            .fold(source.spec().class, |class, event| class.max(event.class));
        if class == sinex_model::Class::Sealed {
            return Err(Error::Configuration(
                "sealed producer storage is unsupported".into(),
            ));
        }
        let records: u64 = batches.iter().map(|batch| batch.records.len() as u64).sum();
        let mut skip_position = batches.last().and_then(|batch| match &batch.kind {
            BatchKind::Source(progress) => Some(Position {
                cursor: progress.cursor.clone(),
                carry: progress.carry.clone(),
                capture_failures: Vec::new(),
            }),
            _ => None,
        });
        let mut sources = Vec::new();
        let mut material = String::new();
        for (index, batch) in batches.into_iter().enumerate() {
            let mut frames = Vec::new();
            let BatchKind::Source(progress) = batch.kind else {
                unreachable!("drivers build source batches")
            };
            if let Some(m) = progress.material {
                material = m.id.to_string();
                let frame = Box::new(MaterialFrame {
                    source: sinex_model::SourceRef {
                        name: source.spec().name.to_owned(),
                        version: source.spec().parser_version,
                    },
                    id: m.id,
                    input: progress.input,
                    blob: m.blob,
                    length: m.length,
                    chunks: Vec::new(),
                    parser: m.parser,
                    parser_version: m.parser_version,
                    part_index: m.part_index,
                    previous_part: m.previous_part,
                    manifest: m.manifest,
                });
                sources.push(CapturedRange::for_material(&input.input, &frame));
                frames.push(Ingress::Material {
                    frame: material_frame(binding, m.id),
                    material: frame,
                });
            }
            let mut events = Vec::new();
            let mut failures = Vec::new();
            for outcome in batch.records {
                match outcome {
                    RecordOutcome::Events { events: built, .. } => {
                        for e in built {
                            let (location, output_index) = match &e.origin {
                                Origin::Record {
                                    location,
                                    output_index,
                                } => (Some(*location), *output_index),
                                Origin::Derived { .. } => (None, 0),
                            };
                            // A producer offers a reading. Ingress computes its
                            // revision from the offer, even for a bundled parser.
                            events.push(ProducerEvent {
                                kind: e.kind_ref(),
                                payload: e.payload,
                                location,
                                output_index,
                                parents: vec![],
                                reading_order: Some(e.reading_order.0),
                                class: e.class,
                            });
                        }
                    }
                    RecordOutcome::Failure { location, reason } => {
                        failures.push(ProducerFailure { location, reason })
                    }
                }
            }
            let mut chunks = split(events);
            if chunks.is_empty() && !failures.is_empty() {
                chunks.push(Vec::new());
            }
            for (chunk, frame_events) in chunks.into_iter().enumerate() {
                frames.push(Ingress::Events {
                    source: Some(sinex_model::SourceRef {
                        name: source.spec().name.to_owned(),
                        version: source.spec().parser_version,
                    }),
                    frame: format!("{binding}/events/{material}/{index}/{chunk}"),
                    events: frame_events,
                    failures: if chunk == 0 {
                        std::mem::take(&mut failures)
                    } else {
                        Vec::new()
                    },
                });
            }
            let after = Position {
                cursor: progress.cursor,
                carry: progress.carry,
                capture_failures: std::mem::take(&mut saved.capture_failures),
            };
            if frames.is_empty() {
                self.cursor_only(
                    state,
                    binding,
                    &after,
                    after.cursor != saved.cursor || after.carry != saved.carry,
                )?;
                saved = after;
                continue;
            }
            let mut pending = UnacknowledgedFrames {
                frames,
                position: after,
                sources,
                mismatch: None,
                skip_position,
                records,
                refusal: None,
                reporting_failure: false,
            };
            pending.save(state, binding)?;
            self.frames_changed(binding, pending.frames.len());
            let skipped_material = self
                .deliver_batch(&mut pending, state, binding, sink, Some(&snapshots))
                .await?;
            self.commit_batch(&pending.position, state, binding)?;
            saved = pending.position;
            if skipped_material {
                break;
            }
            sources = pending.sources;
            skip_position = pending.skip_position;
        }
        Ok(saved)
    }
}

fn retry(frame: &mut Ingress) {
    let current = frame.frame();
    let original = current
        .rsplit_once("/retry/")
        .filter(|(_, attempt)| uuid::Uuid::parse_str(attempt).is_ok())
        .map_or(current, |(original, _)| original);
    let name = format!(
        "{}/retry/{}",
        original.replace('\0', "\\0"),
        uuid::Uuid::now_v7()
    );
    match frame {
        Ingress::RegisterKinds { frame, .. }
        | Ingress::ReplaySequence { frame, .. }
        | Ingress::Material { frame, .. }
        | Ingress::Events { frame, .. }
        | Ingress::Write { frame, .. }
        | Ingress::Signals { frame, .. }
        | Ingress::LargeFrame { frame, .. }
        | Ingress::Chunk { frame, .. } => *frame = name,
    }
}

fn failed_events(frames: &[Ingress], reason: &str) -> Result<Ingress, Error> {
    let mut source = None;
    for frame in frames {
        let declared = match frame {
            Ingress::Material { material, .. } => Some(&material.source),
            Ingress::Events { source, .. } => source.as_ref(),
            _ => None,
        };
        if let Some(declared) = declared {
            if source.as_ref().is_some_and(|previous| previous != declared) {
                return Err(Error::Configuration(
                    "one failed batch contains several sources".into(),
                ));
            }
            source = Some(declared.clone());
        }
    }
    let mut locations = Vec::new();
    for frame in frames {
        if let Ingress::Events {
            events, failures, ..
        } = frame
        {
            locations.extend(events.iter().filter_map(|event| event.location));
            locations.extend(failures.iter().map(|failure| failure.location));
        }
    }
    if locations.is_empty() {
        return Err(Error::Refused {
            frame: frames[0].frame().into(),
            reason: format!("cannot report the byte failure on a material: {reason}"),
            recorded: false,
            kind: FrameRefusal::Malformed,
        });
    }
    locations.sort_by_key(|location| (location.material.0, location.record_offset));
    locations.dedup();
    Ok(Ingress::Events {
        source,
        frame: format!("{}/failures/{}", frames[0].frame(), uuid::Uuid::now_v7()),
        events: vec![],
        failures: locations
            .into_iter()
            .map(|location| ProducerFailure {
                location,
                reason: reason.into(),
            })
            .collect(),
    })
}

/// Group events into frames that fit one message.
fn split(events: Vec<ProducerEvent>) -> Vec<Vec<ProducerEvent>> {
    let mut frames = Vec::new();
    let mut current = Vec::new();
    let mut bytes = 0;
    for event in events {
        let size = serde_json::to_vec(&event).map_or(0, |v| v.len());
        if !current.is_empty() && bytes + size > FRAME_BYTES {
            frames.push(std::mem::take(&mut current));
            bytes = 0;
        }
        bytes += size;
        current.push(event);
    }
    if !current.is_empty() {
        frames.push(current);
    }
    frames
}

#[cfg(test)]
mod tests;

fn fingerprint(sources: &[CapturedRange]) -> Result<String, Error> {
    let mut hash = blake3::Hasher::new();
    for source in sources {
        let mut file =
            std::fs::File::open(&source.path).map_err(|e| Error::Local(e.to_string()))?;
        std::io::Seek::seek(&mut file, std::io::SeekFrom::Start(source.offset))
            .map_err(|e| Error::Local(e.to_string()))?;
        std::io::copy(&mut file.take(source.length), &mut hash)
            .map_err(|e| Error::Local(e.to_string()))?;
    }
    Ok(hash.finalize().to_hex().to_string())
}

fn skip_material(cursor: &mut Value, previous: &Value) {
    if cursor.get("inner").is_some() {
        let same_segment = cursor.get("segment") == previous.get("segment");
        for key in ["material", "part_index", "through"] {
            cursor["inner"][key] = if same_segment {
                previous["inner"][key].clone()
            } else {
                Value::Null
            };
        }
        // Null fields in the append cursor have concrete zero defaults.
        for key in ["part_index", "through"] {
            if cursor["inner"][key].is_null() {
                cursor["inner"][key] = Value::from(0);
            }
        }
        cursor["last_material"] = previous["last_material"].clone();
    } else if cursor.get("last").is_some() {
        cursor["material"] = previous["material"].clone();
        cursor["part_index"] = previous
            .get("part_index")
            .cloned()
            .unwrap_or(Value::from(0));
    }
}

mod path_bytes {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::os::unix::ffi::{OsStrExt, OsStringExt};
    use std::path::{Path, PathBuf};

    pub(super) fn serialize<S: Serializer>(path: &Path, serializer: S) -> Result<S::Ok, S::Error> {
        path.as_os_str().as_bytes().serialize(serializer)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<PathBuf, D::Error> {
        Ok(std::ffi::OsString::from_vec(Vec::<u8>::deserialize(deserializer)?).into())
    }
}
