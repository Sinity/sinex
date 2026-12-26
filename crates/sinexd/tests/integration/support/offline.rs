//! Offline commands for interruption and end-to-end scenarios.
use super::daemon::{query, request, run, typed};
use serde_json::{Value, json};
use sqlx::{Connection, PgConnection};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

/// The runner may expose TMPDIR through /proc/.../fd. Give child processes
/// real paths so confined readers never have to follow that symlink.
pub(crate) fn inputs() -> tempfile::TempDir {
    tempfile::tempdir_in(std::fs::canonicalize(std::env::temp_dir()).unwrap()).unwrap()
}

/// One clone and a fresh store under the scenario's temporary directory.
/// Clone names can be reused before the scenario ends.
pub(crate) struct Target {
    _db: devkit::pg::TestDatabase,
    pub(crate) url: String,
    pub(crate) store: PathBuf,
}

const BINARY: &str = env!("CARGO_BIN_EXE_sinexd");

impl Target {
    pub(crate) fn new(root: &Path) -> Self {
        let db = devkit::pg::test_database().unwrap();
        Self {
            url: db.url(None),
            _db: db,
            store: root.join(format!("store-{}", uuid::Uuid::now_v7())),
        }
    }

    pub(crate) fn sinexd(&self, args: &[&str]) -> Command {
        let mut command = run(&self.url, &self.store, args);
        command.stdout(Stdio::piped()).stderr(Stdio::piped());
        command
    }

    pub(crate) fn typed_lifecycle(&self, selection: &str, verb: &str, preview: bool) -> Command {
        let mut command = self.sinexd(&["admin", "request"]);
        command.arg("--request").arg(typed(
            "rows",
            json!({
                "selection":selection, "steps":[{"verb":verb,"all":true,"dry_run":preview}]
            }),
        ));
        command
    }

    pub(crate) fn lifecycle(&self, verb: &str, args: &[&str]) -> Command {
        let mut command = self.sinexd(&["admin", verb, "--deadline", "none"]);
        command.args(args);
        command
    }

    pub(crate) fn derive_command(&self, host: &str) -> Command {
        let mut command = Command::new(BINARY);
        command
            .args(["derive", "--database", &self.url, "--host", host])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command
    }

    pub(crate) fn request(&self, operation: &str, arguments: Value) -> Value {
        request(&self.url, &self.store, operation, arguments)
    }

    pub(crate) fn query(&self, text: &str) -> Value {
        query(&self.url, &self.store, text)
    }

    pub(crate) async fn connect(&self) -> PgConnection {
        PgConnection::connect(&self.url).await.unwrap()
    }
}
