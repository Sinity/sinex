//! A private session bus for one test. It takes its whole configuration from
//! the test, so it starts the same with or without the host's D-Bus files
//! (a hosted runner has no `/etc/dbus-1/session.conf`).

use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};

/// The standard session policy, without service activation or host includes.
pub(crate) const SESSION_CONFIGURATION: &str = r#"<busconfig>
  <type>session</type>
  <listen>unix:tmpdir=/tmp</listen>
  <auth>EXTERNAL</auth>
  <policy context="default">
    <allow send_destination="*" eavesdrop="true"/>
    <allow eavesdrop="true"/>
    <allow own="*"/>
  </policy>
</busconfig>"#;

pub(crate) struct Bus {
    _daemon: sinex_process::Child,
    pub(crate) address: String,
}

impl Bus {
    pub(crate) fn start() -> Self {
        // The daemon reads its configuration once, before it prints the
        // address, so the file need not outlive the start.
        let configuration = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(configuration.path(), SESSION_CONFIGURATION).unwrap();
        let mut daemon = sinex_process::Child::spawn(
            Command::new("dbus-daemon")
                .arg("--config-file")
                .arg(configuration.path())
                .args(["--nofork", "--print-address=1"])
                .stdout(Stdio::piped()),
        )
        .unwrap();
        let mut address = String::new();
        BufReader::new(daemon.stdout().unwrap())
            .read_line(&mut address)
            .unwrap();
        assert!(
            address.starts_with("unix:"),
            "private dbus-daemon gave no address"
        );
        Self {
            _daemon: daemon,
            address: address.trim().to_owned(),
        }
    }
}
