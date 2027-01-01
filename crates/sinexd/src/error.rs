//! The daemon's error. Each layer's typed error converts into it with `?`,
//! keeping its type until the method boundary, where it becomes the one shared
//! failure every surface reports ([`Failure`]).
use command_surface::{Failure, FailureKind};
use sinex_store::failure::io_kind;
use std::path::{Path, PathBuf};

#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error(transparent)]
    Build(#[from] sinex_model::BuildError),
    /// A failure classified where it arose: a request to fix, a missing
    /// record, a refusal.
    #[error(transparent)]
    Failure(#[from] Failure),
    /// A refusal of query text; [`Error::in_query`] places it in the text.
    #[error(transparent)]
    Query(#[from] sinex_query::QueryError),
    #[error(transparent)]
    Store(#[from] sinex_store::Error),
    #[error(transparent)]
    Database(#[from] sqlx::Error),
    #[error(transparent)]
    Schema(#[from] sinex_schema::Error),
    #[error(transparent)]
    Write(#[from] crate::writer::WriteError),
    #[error(transparent)]
    Blob(#[from] hashed_blobs::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// A file that could not be read or written, with its path.
    #[error("{}: {source}", path.display())]
    File {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Source(#[from] sinex_source_core::DriverError),
    #[error(transparent)]
    Sealing(#[from] sinex_sealing::Error),
    #[error(transparent)]
    Telemetry(#[from] crate::telemetry::Error),
    /// A task of the daemon's own that panicked or was cancelled.
    #[error(transparent)]
    Task(#[from] tokio::task::JoinError),
    /// The NATS server or a stream on it.
    #[error("NATS: {0}")]
    Nats(String),
}

/// sysexits `EX_CONFIG`; no shared failure kind uses it. The NixOS module
/// lists it in `RestartPreventExitStatus`.
pub(crate) const SCHEMA_UPGRADE_NEEDED_EXIT: u8 = 78;
/// sysexits `EX_DATAERR`: the blob segment holds bytes this database cannot
/// claim. Restarting cannot help until the operator restores or decides, so
/// the module also lists it in `RestartPreventExitStatus`.
pub(crate) const SEGMENT_AHEAD_EXIT: u8 = 65;

pub(crate) type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    pub(crate) fn new(kind: FailureKind, message: impl std::fmt::Display) -> Self {
        Self::Failure(Failure::new(kind, message.to_string()))
    }
    /// A request the caller must change: a missing or contradictory argument.
    pub(crate) fn bad_request(message: impl std::fmt::Display) -> Self {
        Self::new(FailureKind::BadRequest, message)
    }
    /// An argument whose value cannot be used.
    pub(crate) fn bad_value(message: impl std::fmt::Display) -> Self {
        Self::new(FailureKind::BadValue, message)
    }
    pub(crate) fn not_found(message: impl std::fmt::Display) -> Self {
        Self::new(FailureKind::NotFound, message)
    }
    pub(crate) fn conflict(message: impl std::fmt::Display) -> Self {
        Self::new(FailureKind::Conflict, message)
    }
    /// A request this caller or this state does not allow, with the reason.
    pub(crate) fn refused(message: impl std::fmt::Display) -> Self {
        Self::new(FailureKind::Refused, message)
    }
    pub(crate) fn not_built(message: impl std::fmt::Display) -> Self {
        Self::new(FailureKind::NotBuilt, message)
    }
    pub(crate) fn not_configured(message: impl std::fmt::Display) -> Self {
        Self::new(FailureKind::NotConfigured, message)
    }
    pub(crate) fn no_writer() -> Self {
        Self::Failure(
            Failure::new(
                FailureKind::NotConfigured,
                "this daemon has no writer; start it with `sinexd run`",
            )
            .with_code("no_writer"),
        )
    }
    /// A failure inside the daemon that the caller cannot fix by changing the
    /// request: stored data it cannot read, a broken invariant.
    pub(crate) fn internal(message: impl std::fmt::Display) -> Self {
        Self::new(FailureKind::Internal, message)
    }
    pub(crate) fn file(path: impl AsRef<Path>, source: std::io::Error) -> Self {
        Self::File {
            path: path.as_ref().to_owned(),
            source,
        }
    }
    pub(crate) fn nats(error: impl std::fmt::Display) -> Self {
        Self::Nats(error.to_string())
    }

    /// This error as a refusal of `text`: a query error is placed in the
    /// text with its span and caret; any other error is unchanged.
    pub(crate) fn in_query(self, text: &str) -> Self {
        match self {
            Self::Query(error) | Self::Store(sinex_store::Error::Query(error)) => {
                Self::Failure(error.failure(text))
            }
            other => other,
        }
    }

    /// This error with `note` appended to its message, keeping its kind: what
    /// the failure left behind, or where it happened.
    pub(crate) fn with_note(self, note: impl std::fmt::Display) -> Self {
        let mut failure = self.failure();
        failure.message = format!("{}; {note}", failure.message);
        Self::Failure(failure)
    }

    /// This error with `context` put before its message, keeping its kind.
    pub(crate) fn within(self, context: impl std::fmt::Display) -> Self {
        let mut failure = self.failure();
        failure.message = format!("{context}: {}", failure.message);
        Self::Failure(failure)
    }

    /// Whether the work was stopped on request, which says nothing about what
    /// it was working on.
    pub(crate) fn cancelled(&self) -> bool {
        match self {
            Self::Failure(failure) => failure.kind == FailureKind::Cancelled,
            Self::Source(error) => matches!(error, sinex_source_core::DriverError::Cancelled),
            _ => false,
        }
    }

    /// What kind of problem this is, for status and logs, which have no
    /// class. The message itself may quote a record, a path or a cursor.
    pub(crate) fn category(&self) -> String {
        use sinex_source_core::DriverError;
        match self {
            Self::Io(source)
            | Self::File { source, .. }
            | Self::Source(DriverError::Io { source, .. }) => return source.kind().to_string(),
            Self::Source(DriverError::ReadAt { stage, cause, .. }) => {
                return match cause {
                    Some(reason) => format!("{stage} failed ({reason})"),
                    None => format!("{stage} failed"),
                };
            }
            Self::Source(DriverError::Cursor(_)) => "invalid saved cursor",
            Self::Source(DriverError::Carry(_)) => "invalid parser carry",
            Self::Source(DriverError::InvalidMaterial(_)) => "invalid material",
            Self::Source(DriverError::Cancelled) => "capture cancelled",
            Self::Source(DriverError::Store(_)) | Self::Blob(_) => "content store error",
            Self::Database(_) | Self::Store(_) => "database error",
            Self::Write(_) => "write failed",
            Self::Failure(failure) => failure.kind.name(),
            Self::Sealing(_) => "sealing failed",
            _ => "source read failed",
        }
        .to_owned()
    }

    /// The shared failure this error is reported as.
    pub(crate) fn failure(self) -> Failure {
        self.into()
    }

    /// The process exit status, from the failure's code, which context and
    /// notes keep. A schema older than this build exits with
    /// [`SCHEMA_UPGRADE_NEEDED_EXIT`] so a supervisor stops restarting a daemon
    /// that cannot start until the operator runs `sinexd admin upgrade`; a
    /// refused segment tail exits with [`SEGMENT_AHEAD_EXIT`] for the same reason.
    pub(crate) fn exit_code(self) -> u8 {
        use sinex_store::failure::{SCHEMA_UPGRADE_NEEDED, SEGMENT_AHEAD};
        let failure = self.failure();
        match failure.code.as_deref() {
            Some(SCHEMA_UPGRADE_NEEDED) => SCHEMA_UPGRADE_NEEDED_EXIT,
            Some(SEGMENT_AHEAD) => SEGMENT_AHEAD_EXIT,
            _ => failure.kind.exit_code(),
        }
    }
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        let message = error.to_string();
        match error {
            Error::Failure(failure) => failure,
            Error::Query(error) => error.failure(""),
            Error::Store(error) => error.into(),
            Error::Database(error) => sinex_store::failure::database_failure(&error),
            Error::Schema(error) => sinex_store::failure::schema_failure(error),
            Error::Write(error) => error.into(),
            Error::Blob(error) => sinex_store::failure::blob_failure(&error),
            Error::Io(error) | Error::File { source: error, .. } => {
                Failure::new(io_kind(error.kind()), message)
            }
            Error::Json(_) => Failure::new(FailureKind::BadValue, message),
            Error::Source(sinex_source_core::DriverError::Cancelled) => {
                Failure::new(FailureKind::Cancelled, message)
            }
            Error::Source(error) => {
                Failure::new(error.io_kind().map_or(FailureKind::Io, io_kind), message)
            }
            Error::Sealing(_) => Failure::new(FailureKind::Refused, message),
            Error::Telemetry(error) => match error {
                crate::telemetry::Error::Read(error) => error.into(),
                crate::telemetry::Error::Spool(error) => {
                    Failure::new(io_kind(error.kind()), message)
                }
            },
            Error::Task(_) | Error::Build(_) => Failure::new(FailureKind::Internal, message),
            Error::Nats(_) => Failure::new(FailureKind::NotRunning, message).with_code("nats"),
        }
    }
}

/// Library errors classified as one failure kind.
macro_rules! from_as {
    ($kind:ident: $($error:ty),+ $(,)?) => {$(
        impl From<$error> for Error {
            fn from(error: $error) -> Self { Self::$kind(error) }
        }
    )+};
}
from_as!(bad_value: sinex_model::time_settings::TimeSettingsError, jiff::Error,
    time::error::ComponentRange, std::num::TryFromIntError, signals::EvaluationError,
    zip::result::ZipError, sinex_analysis::methods::MethodError, sinex_analysis::recipes::UnknownRecipe, ranking::RankError);
from_as!(internal: tokio::sync::AcquireError);

impl<T> From<tokio::sync::mpsc::error::SendError<T>> for Error {
    fn from(_: tokio::sync::mpsc::error::SendError<T>) -> Self {
        Self::internal("a daemon task stopped receiving")
    }
}

impl<K> From<async_nats::error::Error<K>> for Error
where
    K: Clone + std::fmt::Debug + std::fmt::Display + PartialEq,
{
    fn from(error: async_nats::error::Error<K>) -> Self {
        Self::nats(error)
    }
}

impl From<sinex_library::reads::Error> for Error {
    fn from(error: sinex_library::reads::Error) -> Self {
        match error {
            sinex_library::reads::Error::Store(error) => error.into(),
            other => Self::internal(other),
        }
    }
}

impl From<sinex_library::curation::Error> for Error {
    fn from(error: sinex_library::curation::Error) -> Self {
        match error {
            sinex_library::curation::Error::Store(error) => error.into(),
            other => Self::internal(other),
        }
    }
}

impl From<sinex_library::plan::PlanError> for Error {
    fn from(error: sinex_library::plan::PlanError) -> Self {
        use sinex_library::plan::PlanError;
        match error {
            PlanError::Store(error) => error.into(),
            PlanError::Items(error) => error.into(),
            error @ PlanError::Invalid { .. } => Self::bad_value(error),
            error @ (PlanError::Refused(_) | PlanError::RequestConflict(_)) => {
                Self::conflict(error)
            }
        }
    }
}

impl From<zbus::Error> for Error {
    fn from(error: zbus::Error) -> Self {
        Self::new(FailureKind::NotRunning, error).within("D-Bus")
    }
}

#[cfg(test)]
mod tests;

impl From<Error> for sinex_derivations::ComputationError {
    fn from(error: Error) -> Self {
        match error {
            Error::Build(error) => Self::Build(error),
            Error::Database(error) | Error::Store(sinex_store::Error::Database(error)) => {
                match crate::writer::WriteError::from(sinex_store::Error::Database(error)) {
                    crate::writer::WriteError::Unavailable(reason) => Self::Unavailable(reason),
                    other => Self::Input(other.to_string()),
                }
            }
            Error::Io(error) | Error::File { source: error, .. } => {
                Self::Unavailable(error.to_string())
            }
            // Bytes that fail their digest stay wrong on every retry: the
            // input is refused rather than blocking the derivation.
            Error::Blob(error @ hashed_blobs::Error::Corrupt { .. })
            | Error::Store(sinex_store::Error::Blob(error @ hashed_blobs::Error::Corrupt { .. })) => {
                Self::Input(error.to_string())
            }
            Error::Blob(error) | Error::Store(sinex_store::Error::Blob(error)) => {
                Self::Unavailable(error.to_string())
            }
            other => Self::Input(other.to_string()),
        }
    }
}

impl From<sinex_derivations::ComputationError> for Error {
    fn from(error: sinex_derivations::ComputationError) -> Self {
        match error {
            sinex_derivations::ComputationError::Build(error) => Self::Build(error),
            sinex_derivations::ComputationError::Input(reason) => Self::bad_value(reason),
            sinex_derivations::ComputationError::Unavailable(reason) => {
                let mut failure =
                    Failure::new(FailureKind::Io, reason).with_code("derivation_input_unavailable");
                failure.retryable = true;
                Self::Failure(failure)
            }
        }
    }
}
