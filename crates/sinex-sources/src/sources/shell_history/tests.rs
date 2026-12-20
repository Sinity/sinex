//! The three shell history readers, each driven through its own append
//! driver and parser.
use super::LATE;
use crate::sources::{bash, fish, zsh};
use serde_json::Value;
use sinex_model::{ReadingOrder, RecordLocation, RecordOutcome};
use sinex_source_core::drivers::append_file::{AppendFile, AppendState};
use sinex_source_core::{DrainInput, Limits, Source};
use std::collections::BTreeMap;
use std::path::Path;

type LiveReading = (u64, String, u64, Option<String>);

/// One shell's history as the store would hold it.
struct History {
    driver: AppendFile,
    source: Box<dyn Source>,
    cursor: Value,
    state: AppendState,
    carry: Value,
    /// Live readings by where they were read: file offset, command, number
    /// and identity key.
    live: BTreeMap<(sinex_model::MaterialId, u64), LiveReading>,
    /// How many readings a rewrite or a grown record removed.
    removed: usize,
}

/// How a shell writes a command that started at `start`.
type Line = fn(i64, &str) -> String;

fn shells() -> Vec<(&'static str, Line)> {
    vec![
        ("zsh", |start, command| {
            format!(": {start}:0;{}\n", command.replace('\n', "\\\n"))
        }),
        ("bash", |start, command| format!("#{start}\n{command}\n")),
        ("fish", |start, command| {
            format!("- cmd: {}\n  when: {start}\n", command.replace('\n', "\\n"))
        }),
    ]
}

impl History {
    fn open(shell: &str, path: &Path) -> Self {
        let (driver, source): (AppendFile, Box<dyn Source>) = match shell {
            "zsh" => (
                zsh::driver(path.to_owned(), "h".into()),
                Box::new(zsh::source("h".into())),
            ),
            "bash" => (
                bash::driver(path.to_owned(), "h".into()),
                Box::new(sinex_source_core::DeclaredSource {
                    spec: bash::SPEC,
                    parser: bash::BashParser { host: "h".into() },
                }),
            ),
            "fish" => (
                fish::driver(path.to_owned(), "h".into()),
                Box::new(sinex_source_core::DeclaredSource {
                    spec: fish::SPEC,
                    parser: fish::FishParser { host: "h".into() },
                }),
            ),
            other => panic!("{other}"),
        };
        Self {
            driver,
            source,
            cursor: Value::Null,
            state: AppendState::default(),
            carry: Value::Null,
            live: BTreeMap::new(),
            removed: 0,
        }
    }

    /// The reader after a restart: the committed cursor and carry, read back
    /// from their stored text, and nothing else.
    fn restarted(self, shell: &str, path: &Path) -> Self {
        Self {
            cursor: serde_json::from_str(&self.cursor.to_string()).unwrap(),
            carry: serde_json::from_str(&self.carry.to_string()).unwrap(),
            live: self.live,
            removed: self.removed,
            ..Self::open(shell, path)
        }
    }

    /// Read to the end of the file in windows of `window` bytes.
    fn read(&mut self, window: u64) {
        loop {
            let read = self
                .driver
                .poll_in_parts(&self.cursor, &mut self.state, window)
                .unwrap();
            let Some(material) = read.material else {
                self.cursor = read.cursor_without_material;
                return;
            };
            let bytes = sinex_source_core::test_support::body(&material).to_vec();
            let base = material.manifest.file_offset.unwrap();
            for RecordLocation {
                material,
                record_offset,
            } in &material.removed
            {
                self.live
                    .remove(&(*material, *record_offset))
                    .expect("a removed reading was live");
                self.removed += 1;
            }
            for chunk in self
                .source
                .drain(DrainInput {
                    manifest: &material.manifest,
                    source: self.source.spec().name,
                    class: sinex_model::Class::Open,
                    material: material.id,
                    bytes: bytes.as_slice().into(),
                    records: &material.records,
                    carry: self.carry.clone(),
                    reading_order: &|offset| ReadingOrder((base as usize + offset) as i64),
                    limits: Limits::default(),
                })
                .unwrap()
            {
                for outcome in &chunk.outcomes {
                    let RecordOutcome::Events { location, events } = outcome else {
                        panic!("{outcome:?}")
                    };
                    let location = location.unwrap();
                    for event in events {
                        self.live.insert(
                            (location.material, location.record_offset),
                            (
                                base + location.record_offset,
                                event.payload["command"].as_str().unwrap().to_owned(),
                                event.payload["n"].as_u64().unwrap(),
                                event.equivalence_key.clone().map(|key| key.0),
                            ),
                        );
                    }
                }
                self.carry = chunk.carry;
            }
            self.cursor = (material.cursor_at)(bytes.len()).unwrap();
        }
    }

    /// The live readings in file order: offset, command, number, key.
    fn readings(&self) -> Vec<LiveReading> {
        let mut readings: Vec<_> = self.live.values().cloned().collect();
        readings.sort();
        readings
    }

    fn commands(&self) -> Vec<String> {
        self.readings().into_iter().map(|r| r.1).collect()
    }
}

fn append(path: &Path, text: &str) {
    use std::io::Write;
    std::fs::OpenOptions::new()
        .append(true)
        .open(path)
        .unwrap()
        .write_all(text.as_bytes())
        .unwrap();
}

const WHOLE: u64 = 64 << 20;

/// A shell trims its own history: a command the rewritten file no longer
/// holds keeps its reading, and only the new command is read.
#[devkit::test]
fn a_command_expired_by_a_rewrite_keeps_its_reading() {
    for (shell, line) in shells() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("history");
        std::fs::write(
            &path,
            [line(100, "old"), line(200, "kept"), line(300, "kept too")].concat(),
        )
        .unwrap();
        let mut history = History::open(shell, &path);
        history.read(WHOLE);
        std::fs::write(
            &path,
            [line(200, "kept"), line(300, "kept too"), line(400, "new")].concat(),
        )
        .unwrap();
        history.read(WHOLE);
        assert_eq!(history.removed, 0, "{shell}");
        let mut commands = history.commands();
        commands.sort();
        assert_eq!(
            commands,
            ["kept", "kept too", "new", "old"],
            "{shell}: the expired command is still there, the new one once"
        );
    }
}

/// Windows that end inside a command of several lines read the same records
/// at the same places with the same carry as one read of the whole file.
#[devkit::test]
fn small_read_windows_cut_no_multiline_record() {
    for (shell, line) in shells() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("history");
        std::fs::write(
            &path,
            [
                line(100, "ls"),
                line(200, "for f in *; do\n  echo $f\ndone"),
                line(300, "pwd"),
                line(400, "while true; do\n  date\n  sleep 1\ndone"),
                line(500, "exit"),
            ]
            .concat(),
        )
        .unwrap();
        let mut whole = History::open(shell, &path);
        whole.read(WHOLE);
        assert_eq!(whole.commands().len(), 5, "{shell}");
        for window in [1, 7, 16, 33] {
            let mut cut = History::open(shell, &path);
            cut.read(window);
            assert_eq!(
                cut.readings(),
                whole.readings(),
                "{shell} in windows of {window}"
            );
            assert_eq!(cut.carry, whole.carry, "{shell} in windows of {window}");
            assert_eq!(cut.removed, 0, "{shell} in windows of {window}");
        }
    }
}

/// A command of several lines caught half written is read as it stands and,
/// when the rest arrives, read whole in its place: one command in the end.
#[devkit::test]
fn a_half_written_multiline_command_is_one_command_once_complete() {
    for (shell, half, rest, whole) in [
        (
            "bash",
            "#100\nfor f in *; do\n",
            "  echo $f\ndone\n#200\nls\n",
            "for f in *; do\n  echo $f\ndone",
        ),
        (
            "fish",
            "- cmd: make\n  when: 100\n",
            "  paths:\n    - Makefile\n- cmd: ls\n  when: 200\n",
            "make",
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("history");
        std::fs::write(&path, half).unwrap();
        let mut history = History::open(shell, &path);
        history.read(WHOLE);
        assert_eq!(history.commands().len(), 1, "{shell}");
        append(&path, rest);
        history.read(WHOLE);
        assert_eq!(history.commands(), [whole, "ls"], "{shell}");
        assert_eq!(history.removed, 1, "{shell}: the half reading was replaced");
        history.read(WHOLE);
        assert_eq!(history.commands().len(), 2, "{shell}");
    }
}

/// Two runs of one command in the same second stay two, whatever was
/// written between them and across a restart of the reader. Within a day
/// they are numbered in file order; when a command more than a day newer
/// came between them, the second is numbered by arrival.
#[devkit::test]
fn equal_runs_in_one_second_stay_distinct_across_a_later_command_and_a_restart() {
    for (shell, line) in shells() {
        for (between, second_number) in [(160, 1), (100 + 3 * 86_400, u64::from(LATE))] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("history");
            std::fs::write(&path, [line(100, "make"), line(between, "ls")].concat()).unwrap();
            let mut history = History::open(shell, &path);
            history.read(WHOLE);
            let mut history = history.restarted(shell, &path);
            append(&path, &line(100, "make"));
            history.read(WHOLE);
            let readings = history.readings();
            let runs: Vec<_> = readings.iter().filter(|r| r.1 == "make").collect();
            assert_eq!(runs.len(), 2, "{shell} with {between} between");
            assert_eq!(
                (runs[0].2, runs[1].2),
                (0, second_number),
                "{shell} with {between} between"
            );
            assert!(runs[0].3.is_some() && runs[0].3 != runs[1].3, "{shell}");
            // The same bytes read again from the start: the same identities.
            let mut again = History::open(shell, &path);
            again.read(WHOLE);
            assert_eq!(again.readings(), readings, "{shell} with {between} between");
        }
    }
}
