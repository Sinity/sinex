//! Store errors as the shared failures every surface reports: each error is
//! classified once here, so a caller can tell input to fix from a database to
//! wait for.
use crate::Error;
use command_surface::{Failure, FailureKind};
use std::borrow::Cow;

/// A database error's shared kind, retryability and code. The SQLSTATE is
/// kept as the code wherever a constraint name does not say more.
pub fn database_failure(error: &sqlx::Error) -> Failure {
    let message = error.to_string();
    match error {
        sqlx::Error::RowNotFound => Failure::new(FailureKind::NotFound, message),
        // A connection URL or option this build cannot use.
        sqlx::Error::Configuration(_) => Failure::new(FailureKind::BadValue, message),
        sqlx::Error::PoolTimedOut => {
            Failure::new(FailureKind::Timeout, message).with_code("read_pool_busy")
        }
        error if database_disconnected(error) => {
            Failure::new(FailureKind::NotRunning, message).with_code("database_unavailable")
        }
        sqlx::Error::Database(database) => {
            let state = database.code().map(|code| code.into_owned());
            let constraint = database.constraint().map(str::to_owned);
            let (kind, retryable, _) = sqlstate_kind(state.as_deref().unwrap_or_default());
            let code = match (kind, retryable) {
                (FailureKind::Conflict, false) | (FailureKind::BadValue, _) => constraint.or(state),
                (FailureKind::Timeout, _) => Some("statement_timeout".into()),
                (FailureKind::NotRunning, _) => Some("database_unavailable".into()),
                _ => state,
            };
            let mut failure = Failure::new(kind, message);
            failure.retryable = retryable;
            failure.code = code;
            failure
        }
        _ => Failure::new(FailureKind::Internal, message),
    }
}

enum AdmissionKind {
    Unavailable,
    Cancelled,
    InvalidData,
    Content,
    Internal,
}

// Reads preserve their typed diagnostics. Admission also needs to know when
// PostgreSQL refused the offered content and when there is no outcome yet.
fn sqlstate_kind(state: &str) -> (FailureKind, bool, AdmissionKind) {
    use AdmissionKind::*;
    match state {
        "40001" | "40P01" => (FailureKind::Conflict, true, Unavailable),
        "57014" => (FailureKind::Timeout, true, Cancelled),
        "23505" => (FailureKind::Conflict, false, Content),
        "23503" | "23502" | "23514" => (FailureKind::BadValue, false, Content),
        "42501" => (FailureKind::Refused, false, Internal),
        class if class.starts_with("08") || class.starts_with("57P") => {
            (FailureKind::NotRunning, true, Unavailable)
        }
        class if matches!(class.get(..2), Some("40" | "53" | "57" | "58")) => {
            (FailureKind::Internal, false, Unavailable)
        }
        class if class.starts_with("22") => (FailureKind::Internal, false, InvalidData),
        class if matches!(class.get(..2), Some("23" | "54")) => {
            (FailureKind::Internal, false, Content)
        }
        _ => (FailureKind::Internal, false, Internal),
    }
}

fn database_disconnected(error: &sqlx::Error) -> bool {
    matches!(
        error,
        sqlx::Error::PoolClosed
            | sqlx::Error::Io(_)
            | sqlx::Error::Tls(_)
            | sqlx::Error::WorkerCrashed
    )
}

/// What a database failure means for an admission. Server diagnostics can
/// include input values, so the writer receives only the SQLSTATE.
pub enum AdmissionDatabaseFailure<'a> {
    Unavailable(Option<Cow<'a, str>>),
    Cancelled(Cow<'a, str>),
    InvalidData(Cow<'a, str>),
    Content(Cow<'a, str>),
    Internal(Option<Cow<'a, str>>),
}

/// Schema queries can fail during admission before the writer reaches any
/// event rows. Their database errors follow the same rules as other statements.
pub fn admission_database_failure(error: &Error) -> Option<AdmissionDatabaseFailure<'_>> {
    use AdmissionDatabaseFailure::*;
    let database = match error {
        Error::Database(error) | Error::Schema(sinex_schema::Error::Database(error)) => error,
        _ => return None,
    };
    if database_disconnected(database) || matches!(database, sqlx::Error::PoolTimedOut) {
        return Some(Unavailable(None));
    }
    let Some(code) = database.as_database_error().and_then(|error| error.code()) else {
        return Some(Internal(None));
    };
    let failure = match sqlstate_kind(&code).2 {
        AdmissionKind::Unavailable => Unavailable(Some(code)),
        AdmissionKind::Cancelled => Cancelled(code),
        AdmissionKind::InvalidData => InvalidData(code),
        AdmissionKind::Content => Content(code),
        AdmissionKind::Internal => Internal(Some(code)),
    };
    Some(failure)
}

/// Native diagnostics of the database operation. Constraint failures may carry
/// the server's constraint name instead of SQLSTATE, as database_failure does.
pub fn accepts_database_failure_code(code: &str, kind: FailureKind) -> bool {
    let sqlstate = code.len() == 5
        && code
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit());
    (sqlstate && sqlstate_kind(code).0 == kind)
        || (matches!(kind, FailureKind::Conflict | FailureKind::BadValue)
            && !code.is_empty()
            && !code.contains('\0'))
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        match error {
            // Without the query text there is no place to mark; methods that
            // hold the text convert with `QueryError::failure` instead.
            Error::Query(error) => error.failure(""),
            Error::Database(error) => database_failure(&error),
            Error::Schema(error) => schema_failure(error),
            Error::Blob(error) => blob_failure(&error),
            Error::Invalid(message) | Error::InvalidCitation(message) => {
                Failure::new(FailureKind::BadValue, message)
            }
            Error::NotFound(message) => Failure::new(FailureKind::NotFound, message),
            Error::RequestConflict => {
                Failure::new(FailureKind::Conflict, error.to_string()).with_code("request_conflict")
            }
            Error::StaleCursor => Failure::new(FailureKind::StaleCursor, error.to_string()),
            Error::ArchiveFirst(_) => Failure::new(FailureKind::Refused, error.to_string()),
            Error::StaleCheckpoint => {
                let mut failure = Failure::new(FailureKind::Conflict, error.to_string())
                    .with_code("stale_checkpoint");
                failure.retryable = true;
                failure
            }
            Error::Unsealed(_)
            | Error::PrivacyChangeRefused(_)
            | Error::LifecycleGrant
            | Error::LifecycleOwner
            | Error::MaterialSource
            | Error::KeyOwnership => Failure::new(FailureKind::Refused, error.to_string()),
            Error::SegmentAhead { .. } => {
                Failure::new(FailureKind::Refused, error.to_string()).with_code(SEGMENT_AHEAD)
            }
        }
    }
}

/// A blob store error: a missing file is not found and a sealed blob without
/// its key is refused; damaged bytes are the disk's failure.
pub fn blob_failure(error: &hashed_blobs::Error) -> Failure {
    use hashed_blobs::Error as Blob;
    let kind = match error {
        Blob::Io(error) => io_kind(error.kind()),
        Blob::Locked(_) | Blob::Refused(_) => FailureKind::Refused,
        Blob::Corrupt { .. } | Blob::Unwrap(_) => FailureKind::Io,
    };
    Failure::new(kind, error.to_string())
}

/// A file error's shared kind: a missing file is not found, a forbidden one
/// refused, a slow one timed out; anything else is the disk's failure.
pub fn io_kind(kind: std::io::ErrorKind) -> FailureKind {
    match kind {
        std::io::ErrorKind::NotFound => FailureKind::NotFound,
        std::io::ErrorKind::PermissionDenied => FailureKind::Refused,
        std::io::ErrorKind::TimedOut => FailureKind::Timeout,
        _ => FailureKind::Io,
    }
}

/// The code of a schema older than this build: the operator must upgrade it.
pub const SCHEMA_UPGRADE_NEEDED: &str = "schema_upgrade_needed";
/// The code of a blob segment holding bytes this database cannot claim.
pub const SEGMENT_AHEAD: &str = "segment_ahead";

/// A schema error: the database's own errors keep their classes; a database
/// this build cannot use is refused with the step that fixes it.
pub fn schema_failure(error: sinex_schema::Error) -> Failure {
    use sinex_schema::Error as Schema;
    match error {
        Schema::Database(error) => database_failure(&error),
        Schema::WriterRunning => {
            let mut failure =
                Failure::new(FailureKind::Conflict, error.to_string()).with_code("writer_running");
            failure.retryable = true;
            failure
        }
        Schema::Declaration(_) => Failure::new(FailureKind::Internal, error.to_string()),
        Schema::UpgradeNeeded { .. } => {
            Failure::new(FailureKind::Refused, error.to_string()).with_code(SCHEMA_UPGRADE_NEEDED)
        }
        Schema::Version { .. }
        | Schema::Uninitialized
        | Schema::DeclarationMismatch
        | Schema::Unversioned
        | Schema::UnsafeReadBoundary => Failure::new(FailureKind::Refused, error.to_string()),
    }
}

#[cfg(test)]
mod tests;
