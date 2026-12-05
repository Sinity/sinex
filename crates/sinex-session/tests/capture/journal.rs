use super::*;
use serde_json::json;

struct Journal {
    directory: tempfile::TempDir,
    configuration: PathBuf,
    arguments: PathBuf,
    spool: PathBuf,
}

impl Journal {
    fn new(configuration: serde_json::Value) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let shell = Command::new("sh")
            .args(["-c", "command -v sh"])
            .output()
            .unwrap();
        let script = format!(
            "#!{}\nprintf '%s\\n' \"$@\" > \"$JOURNAL_ARGUMENTS\"\n\
             case \" $* \" in *--after-cursor=*) exit 0 ;; esac\n\
             printf '%s\\n' \
             '{{\"__CURSOR\":\"s=fixture;i=1\",\"MESSAGE\":\"repeated synthetic entry\"}}' \
             '{{\"__CURSOR\":\"s=fixture;i=2\",\"MESSAGE\":\"repeated synthetic entry\"}}'\n",
            String::from_utf8(shell.stdout).unwrap().trim(),
        );
        let journalctl = directory.path().join("journalctl");
        std::fs::write(&journalctl, script).unwrap();
        std::fs::set_permissions(&journalctl, std::fs::Permissions::from_mode(0o700)).unwrap();
        let config_path = directory.path().join("sources.json");
        std::fs::write(&config_path, serde_json::to_vec(&configuration).unwrap()).unwrap();
        Self {
            arguments: directory.path().join("arguments"),
            spool: directory.path().join("spool"),
            configuration: config_path,
            directory,
        }
    }

    fn capture(&self, options: &[&str]) -> Output {
        let mut path = vec![self.directory.path().to_owned()];
        path.extend(std::env::split_paths(
            &std::env::var_os("PATH").unwrap_or_default(),
        ));
        let mut command = Command::new(env!("CARGO_BIN_EXE_sinex-session"));
        command
            .env("PATH", std::env::join_paths(path).unwrap())
            .env("JOURNAL_ARGUMENTS", &self.arguments)
            .args(["capture", "journald", "--spool"])
            .arg(&self.spool)
            .arg("--sources")
            .arg(&self.configuration);
        for option in options {
            command.args(["--option", option]);
        }
        command.output().unwrap()
    }

    fn arguments(&self) -> Vec<String> {
        std::fs::read_to_string(&self.arguments)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect()
    }
}

#[devkit::test]
fn configured_journal_capture_keeps_the_finite_range_on_resume() {
    let journal = Journal::new(json!({
        "sources": {
            "machine.journald": {
                "options": {
                    "directory": "/archives/journal",
                    "since": "2026-01-01 00:00:00 UTC",
                    "until": "2026-01-02 00:00:00 UTC",
                    "follow": false
                }
            }
        }
    }));
    let output = journal.capture(&[]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&output.stdout), "captured 2\n");
    let arguments = journal.arguments();
    assert!(arguments.contains(&"--directory=/archives/journal".into()));
    assert!(arguments.contains(&"--since=2026-01-01 00:00:00 UTC".into()));
    assert!(arguments.contains(&"--until=2026-01-02 00:00:00 UTC".into()));
    let segments = sinex_source_core::drivers::live_stream::segments(&journal.spool).unwrap();
    let captured: Vec<_> = segments
        .into_iter()
        .flat_map(|index| {
            std::fs::read_to_string(journal.spool.join(format!("{index:012}.ndjson")))
                .unwrap()
                .lines()
                .map(|line| {
                    serde_json::from_str::<serde_json::Map<String, serde_json::Value>>(line)
                        .unwrap()
                })
                .collect::<Vec<_>>()
        })
        .map(|record| {
            let (_, bytes) = sinex_source_core::drivers::live_stream::received(&record).unwrap();
            serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()
        })
        .collect();
    assert_eq!(
        captured,
        vec![
            json!({"__CURSOR":"s=fixture;i=1","MESSAGE":"repeated synthetic entry"}),
            json!({"__CURSOR":"s=fixture;i=2","MESSAGE":"repeated synthetic entry"}),
        ]
    );
    let output = journal.capture(&[]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&output.stdout), "captured 0\n");
    let arguments = journal.arguments();
    assert!(arguments.contains(&"--after-cursor=s=fixture;i=2".into()));
    assert!(arguments.contains(&"--until=2026-01-02 00:00:00 UTC".into()));
}

#[devkit::test]
fn explicit_capture_options_override_configuration_and_exclusions_are_honored() {
    let journal = Journal::new(json!({
        "sources": {
            "machine.journald": {
                "options": {
                    "since": "-1d",
                    "until": "2026-01-02 00:00:00 UTC",
                    "follow": true
                }
            }
        }
    }));
    let output = journal.capture(&["since=2026-01-01 12:00:00 UTC", "follow=false"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        journal
            .arguments()
            .contains(&"--since=2026-01-01 12:00:00 UTC".into())
    );
    let excluded = Journal::new(json!({
        "exclude": {"machine.journald": {"reason": "source excluded for this acquisition"}}
    }));
    let output = excluded.capture(&[]);
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("source excluded for this acquisition")
    );
    assert!(!excluded.arguments.exists());
}

#[devkit::test]
fn invalid_journal_capture_configuration_fails_before_starting_the_reader() {
    for options in [
        json!({"until": "2026-01-02", "follow": true}),
        json!({"untill": "2026-01-02"}),
        json!({"follow": "false"}),
        json!({"since": 123}),
        json!({"directory": "relative"}),
    ] {
        let journal = Journal::new(json!({
            "sources": {"machine.journald": {"options": options}}
        }));
        let output = journal.capture(&[]);
        assert!(!output.status.success(), "accepted invalid settings");
        assert!(!journal.arguments.exists());
    }
}

#[devkit::test]
fn single_capture_uses_discovery_watch_unless_options_override_it() {
    let fixture = Journal::new(json!({
        "discovery": {"watch": ["relative/watch"]}
    }));
    let mut command = Command::new(env!("CARGO_BIN_EXE_sinex-session"));
    command
        .args(["capture", "file-watch", "--seconds", "0", "--spool"])
        .arg(&fixture.spool)
        .arg("--sources")
        .arg(&fixture.configuration);
    let output = command.output().unwrap();
    assert!(
        !output.status.success(),
        "invalid configured watch was ignored"
    );
    assert!(String::from_utf8_lossy(&output.stderr).contains("absolute"));

    command
        .arg("--option")
        .arg(format!("roots={}", fixture.directory.path().display()));
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&output.stdout), "captured 0\n");
}
