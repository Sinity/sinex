//! The recorder owns the PTY and the cast. This launcher never reads terminal input.
use sinex_sources::sources::session_socket;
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
}

pub(super) fn run(args: Record, environment: BTreeMap<String, String>) -> ExitCode {
    let session = uuid::Uuid::now_v7().to_string();
    let directory = args.root.join(&session);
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

    let reason = match &result {
        Err(error) => {
            eprintln!("sinex-session: cannot start terminal recording: {error}");
            Some("recorder_start_failed")
        }
        Ok(status) => match final_exit(&directory.join("session.cast")) {
            Ok(code) if status.code() == Some(code) => None,
            Ok(code) => {
                eprintln!("sinex-session: recorder returned {status}, shell exited {code}");
                Some("recorder_status_mismatch")
            }
            Err(error) => {
                eprintln!(
                    "sinex-session: recorder returned {status}, cannot verify final exit: {error}"
                );
                Some(if launched {
                    "missing_exit_record"
                } else {
                    "recorder_start_failed"
                })
            }
        },
    };
    if let Some(reason) = reason {
        eprintln!("sinex-session: terminal recording gap ({reason})");
        let report = serde_json::json!({
            "source": "asciinema", "event": "recording_gap",
            "session": session, "reason": reason,
        });
        if let Err(error) = super::integration_socket(environment).and_then(|socket| {
            session_socket::queue_report(&socket, &report).map_err(|e| e.to_string())
        }) {
            eprintln!("sinex-session: cannot queue recording gap: {error}");
        }
        if !launched {
            let mut shell = Command::new(args.shell);
            if args.login {
                shell.arg("--login");
            }
            let error = shell
                .arg("-i")
                .env("SINEX_TERMINAL_SESSION", session)
                .exec();
            return super::fail(error.to_string());
        }
    }
    match result {
        Ok(status) => ExitCode::from(
            status
                .code()
                .unwrap_or_else(|| 128 + status.signal().unwrap_or(0)) as u8,
        ),
        Err(error) => super::fail(error.to_string()),
    }
}

impl Record {
    fn record(&self, directory: &Path, session: &str) -> io::Result<ExitStatus> {
        DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&self.root)?;
        DirBuilder::new().mode(0o700).create(directory)?;
        // Override system defaults too. The CLI's --capture-input is additive.
        fs::write(
            directory.join("config.toml"),
            "[session]\ncapture_input = false\ncapture_env = \"\"\n[notifications]\nenabled = false\n",
        )?;
        // asciinema runs /bin/sh -c. Keep values out of shell syntax and cast metadata.
        // Mark the PTY handoff so a truncated cast never launches a second shell.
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
