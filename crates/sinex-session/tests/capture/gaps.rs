//! What a stop, a start and a kill of the real program leave in a spool.
use super::*;
use sinex_model::Timestamp;
use sinex_source_core::drivers::live_stream::{segments, spooled_gap};

struct Source {
    directory: tempfile::TempDir,
    arguments: Vec<String>,
}

type Gaps = Vec<(Timestamp, Timestamp, String)>;

impl Source {
    fn new(format: &str, option: impl FnOnce(&Path) -> String) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let option = option(directory.path());
        Self {
            directory,
            arguments: ["capture", format, "--option", &option]
                .map(str::to_owned)
                .to_vec(),
        }
    }

    fn spool(&self) -> PathBuf {
        self.directory.path().join("spool")
    }

    fn gaps(&self) -> Gaps {
        let spool = self.spool();
        let mut gaps = Gaps::new();
        for index in segments(&spool).unwrap_or_default() {
            let path = spool.join(format!("{index:012}.ndjson"));
            if !path.exists() {
                continue;
            }
            let bytes = std::fs::read(path).unwrap();
            for line in bytes.split(|byte| *byte == b'\n') {
                if let Some(Ok(gap)) = spooled_gap(line, "example.stream") {
                    gaps.push((gap.start.unwrap(), gap.end.unwrap(), gap.reason));
                }
            }
        }
        gaps
    }

    /// Start the program and wait until it watches, which the spool shows by
    /// its mark and by the gap of the time before, if there is one.
    fn watching(&self, gaps: usize, until: Instant) -> Session {
        let mut path = vec![self.directory.path().to_owned()];
        path.extend(std::env::split_paths(
            &std::env::var_os("PATH").unwrap_or_default(),
        ));
        let mut command = Command::new(env!("CARGO_BIN_EXE_sinex-session"));
        command
            .env("PATH", std::env::join_paths(path).unwrap())
            .env_remove("WAYLAND_DISPLAY")
            .env_remove("DISPLAY")
            .env_remove("HYPRLAND_INSTANCE_SIGNATURE")
            .args(&self.arguments)
            .arg("--spool")
            .arg(self.spool())
            .stdout(Stdio::null());
        let mut session = Session::spawn(&mut command, until);
        let mark = self.spool().join("unable.json");
        while !(self.gaps().len() == gaps
            && std::fs::read_to_string(&mark).is_ok_and(|mark| mark.contains("interrupted")))
        {
            assert!(
                Instant::now() < until,
                "{} gaps; {}",
                self.gaps().len(),
                session.diagnostics("waiting for capture to watch")
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        session
    }

    /// Nothing happens at the source during the whole test, so each gap is
    /// there because the time was not watched, not because a line followed.
    fn is_stopped_started_and_killed(&self) {
        let until = fixture_deadline();
        let first = self.watching(0, until);
        let before_stop = Timestamp::now();
        assert!(first.stop().status.success());
        let stopped = Timestamp::now();

        let before_second = Timestamp::now();
        let mut second = self.watching(1, until);
        second.child.signal(libc::SIGKILL).unwrap();
        let killed = Timestamp::now();
        second.finish();

        let before_third = Timestamp::now();
        let third = self.watching(2, until);
        let watched = Timestamp::now();
        assert!(third.stop().status.success());

        let gaps = self.gaps();
        let (start, end, reason) = &gaps[0];
        assert_eq!(reason, "not_running");
        assert!(before_stop <= *start && *start <= stopped);
        assert!(before_second <= *end && *end <= killed);
        let (start, end, reason) = &gaps[1];
        assert_eq!(reason, "interrupted");
        assert!(gaps[0].1 <= *start && *start <= killed);
        assert!(before_third <= *end && *end <= watched);
    }
}

#[devkit::test]
fn file_watch_records_the_time_it_did_not_watch() {
    Source::new("file-watch", |directory| {
        let root = directory.join("watched");
        std::fs::create_dir_all(root.join("below")).unwrap();
        format!("roots={}", root.display())
    })
    .is_stopped_started_and_killed();
}

#[devkit::test]
fn the_integration_socket_records_the_time_it_did_not_listen() {
    Source::new("integration-socket", |directory| {
        format!("socket={}", directory.join("s.sock").display())
    })
    .is_stopped_started_and_killed();
}

/// A stand-in for `wl-paste --watch`: it prints the selection it finds and
/// then waits.
#[devkit::test]
fn the_clipboard_records_the_time_its_program_did_not_run() {
    Source::new("clipboard", |directory| {
        let program = directory.join("wl-paste");
        std::fs::write(
            &program,
            "#!/bin/sh\necho '{\"selection\":\"clipboard\",\"types\":[],\"secret\":false,\"text\":\"x\"}'\nexec sleep 60\n",
        )
        .unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700)).unwrap();
        "selection=clipboard".into()
    })
    .is_stopped_started_and_killed();
}
