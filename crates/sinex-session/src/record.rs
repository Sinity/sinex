//! The recorder owns the PTY and the cast. This launcher never reads terminal input.
use sinex_sources::sources::session_socket::RecordingReport;
use std::collections::BTreeMap;
use std::fs::{self, DirBuilder, File};
use std::io::{self, Read, Seek, SeekFrom};
use std::os::unix::fs::DirBuilderExt;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, ExitStatus};

#[derive(clap::Args)]
pub(super) struct Record {
    #[arg(long)]
    recorder: PathBuf,
    #[arg(long)]
    root: PathBuf,
    #[arg(long)]
    shell: PathBuf,
    #[arg(long)]
    login: bool,
    /// The host provisioned the root with a default ACL for the daemon.
    #[arg(long)]
    daemon_readable: bool,
}

pub(super) fn run(args: Record, environment: BTreeMap<String, String>) -> ExitCode {
    let id = uuid::Uuid::now_v7();
    let session = id.to_string();
    let directory = args.root.join(&session);
    let pending = super::integration_pending(&super::integration_context(environment));
    let report = match pending.as_deref() {
        Ok(pending) => Some(RecordingReport {
            pending,
            session: id,
        }),
        Err(error) => {
            eprintln!("sinex-session: cannot report terminal recording gaps: {error}");
            None
        }
    };
    let owner = match args.prepare(&directory) {
        Ok(owner) => owner,
        Err(error) => {
            eprintln!("sinex-session: cannot prepare terminal recording: {error}");
            if let Some(report) = report
                && let Err(error) = report
                    .stage("recorder_start_failed")
                    .and_then(|()| report.publish())
            {
                eprintln!("sinex-session: cannot queue recording gap: {error}");
            }
            return args.fallback(&session);
        }
    };
    if let Some(report) = &report
        && let Err(error) = report.stage("recording_interrupted")
    {
        eprintln!(
            "sinex-session: recording continues without guaranteed interruption reporting: {error}"
        );
    }
    let result = args.record(&directory, &session);
    let started = directory.join("started");
    let launched = result.is_ok()
        && match fs::remove_file(&started) {
            Ok(()) => true,
            Err(e) if e.kind() == io::ErrorKind::NotFound => false,
            Err(e) => {
                eprintln!("sinex-session: cannot remove shell startup marker: {e}");
                true
            }
        };

    let (code, reason) = match result {
        Err(error) => {
            eprintln!("sinex-session: cannot start terminal recording: {error}");
            (1, Some("recorder_start_failed"))
        }
        Ok(status) => outcome(status, &directory.join("session.cast"), launched),
    };
    if let Some(report) = &report
        && let Err(error) = finish(report, reason)
    {
        eprintln!("sinex-session: cannot finish terminal recording {session}: {error}");
    }
    drop(owner);
    if !launched && reason == Some("recorder_start_failed") {
        return args.fallback(&session);
    }
    ExitCode::from(code as u8)
}

fn outcome(status: ExitStatus, path: &Path, launched: bool) -> (i32, Option<&'static str>) {
    let recorder = status
        .code()
        .unwrap_or_else(|| 128 + status.signal().unwrap_or(0));
    match final_exit(path) {
        Ok(code) if status.code() == Some(code) => (code, None),
        Ok(code) => {
            eprintln!("sinex-session: recorder returned {status}, shell exited {code}");
            (code, Some("recorder_status_mismatch"))
        }
        Err(error) => {
            eprintln!(
                "sinex-session: recorder returned {status}, cannot verify final exit: {error}"
            );
            (
                recorder,
                Some(if launched {
                    "missing_exit_record"
                } else {
                    "recorder_start_failed"
                }),
            )
        }
    }
}

fn finish(report: &RecordingReport<'_>, reason: Option<&str>) -> io::Result<()> {
    if let Some(reason) = reason {
        report.stage(reason)?;
        report.publish()
    } else {
        report.cancel()
    }
}

/// Only the launcher that owns the directory lock may finish a recording.
/// The kernel releases the lock even on SIGKILL. No timestamp implies abandonment.
pub(super) fn recover(root: &Path, pending: &Path) -> io::Result<()> {
    let entries = match fs::read_dir(pending) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        entries => entries?,
    };
    for entry in entries {
        let name = entry?.file_name();
        let Some(id) = name
            .to_str()
            .and_then(|s| s.strip_prefix('.'))
            .and_then(|s| s.strip_suffix(".recording"))
        else {
            continue;
        };
        let session = uuid::Uuid::parse_str(id).map_err(|error| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid pending recording identifier: {error}"),
            )
        })?;
        let owner = match File::open(root.join(session.to_string())) {
            Ok(owner) => Some(owner),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        if let Some(owner) = &owner {
            match owner.try_lock() {
                Ok(()) => (),
                Err(fs::TryLockError::WouldBlock) => continue,
                Err(fs::TryLockError::Error(error)) => return Err(error),
            }
        }
        let report = RecordingReport { pending, session };
        match report.publish() {
            Ok(()) => (),
            // A launcher can finish between read_dir and acquiring the lock.
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

impl Record {
    fn fallback(&self, session: &str) -> ExitCode {
        let mut shell = Command::new(&self.shell);
        if self.login {
            shell.arg("--login");
        }
        let error = shell
            .arg("-i")
            .env("SINEX_TERMINAL_SESSION", session)
            .exec();
        super::fail(error.to_string())
    }

    fn prepare(&self, directory: &Path) -> io::Result<File> {
        if !self.daemon_readable {
            DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(&self.root)?;
        }
        DirBuilder::new()
            .mode(if self.daemon_readable { 0o750 } else { 0o700 })
            .create(directory)?;
        let owner = File::open(directory)?;
        owner.lock()?;
        File::open(&self.root)?.sync_all()?;
        Ok(owner)
    }

    fn record(&self, directory: &Path, session: &str) -> io::Result<ExitStatus> {
        // Override system defaults too. The CLI's --capture-input is additive.
        fs::write(
            directory.join("config.toml"),
            "[session]\ncapture_input = false\ncapture_env = \"\"\n[notifications]\nenabled = false\n",
        )?;
        // asciinema runs /bin/sh -c. Keep values out of shell syntax and cast metadata.
        // Mark when the shell starts so a truncated cast cannot start it twice.
        let mut command = String::from(
            r#": > "$ASCIINEMA_CONFIG_HOME/started" || exit 1
if [ "${SINEX_PREVIOUS_CONFIG+x}" = x ]; then
    export ASCIINEMA_CONFIG_HOME="$SINEX_PREVIOUS_CONFIG"
else
    unset ASCIINEMA_CONFIG_HOME
fi
set -- "$SINEX_RECORD_SHELL"
unset SINEX_RECORD_SHELL SINEX_PREVIOUS_CONFIG
exec "$1" "#,
        );
        if self.login {
            command.push_str("--login ");
        }
        command.push_str("-i");
        let mut recorder = Command::new(&self.recorder);
        recorder.env_remove("SINEX_PREVIOUS_CONFIG");
        if let Some(previous) = std::env::var_os("ASCIINEMA_CONFIG_HOME") {
            recorder.env("SINEX_PREVIOUS_CONFIG", previous);
        }
        let result = recorder
            .env("ASCIINEMA_CONFIG_HOME", directory)
            .env("SINEX_TERMINAL_SESSION", session)
            .env("SINEX_RECORD_SHELL", &self.shell)
            .args([
                "record",
                "--quiet",
                "--return",
                "--output-format",
                "asciicast-v3",
                "--command",
            ])
            .arg(command)
            .arg(directory.join("session.cast"))
            .status();
        if let Err(error) = fs::remove_file(directory.join("config.toml")) {
            eprintln!("sinex-session: cannot remove private recorder config: {error}");
        }
        result
    }
}

fn final_exit(path: &Path) -> io::Result<i32> {
    // Inspect only the last line, even when the preceding output is large.
    let mut file = File::open(path)?;
    file.sync_all()?;
    File::open(path.parent().expect("cast in session directory"))?.sync_all()?;
    let mut offset = file.metadata()?.len();
    let mut block = [0; 4096];
    let mut tail = Vec::new();
    while offset > 0 {
        let size = offset.min(block.len() as u64) as usize;
        offset -= size as u64;
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(&mut block[..size])?;
        let bytes = &block[..size];
        let bytes = if tail.is_empty() {
            bytes.trim_ascii_end()
        } else {
            bytes
        };
        if let Some(start) = bytes.iter().rposition(|&c| c == b'\n') {
            tail.extend(bytes[start + 1..].iter().rev());
            break;
        }
        tail.extend(bytes.iter().rev());
    }
    tail.reverse();
    let (_, kind, status): (serde_json::Number, String, String) = serde_json::from_slice(&tail)?;
    if kind != "x" {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "missing v3 exit record",
        ));
    }
    status
        .parse()
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

#[cfg(test)]
mod tests;
