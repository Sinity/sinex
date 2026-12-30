//! An event mix describes the inputs, before prefill, coverage or derivation.
//! Round cumulative boundaries so the counts always add up to the request.
use super::measurements::SyntheticInput;
use super::*;
use std::io::{BufWriter, Write as _};

#[derive(Debug, Clone, Copy, serde::Serialize, PartialEq, Eq)]
pub(super) struct Mix {
    pub commands: u64,
    pub journals: u64,
    pub flows: u64,
    pub editor: u64,
    pub terminal: u64,
}

impl Mix {
    pub fn from_weights(events: u64, weights: &[u32]) -> Result<Self, String> {
        let (a, b, c, d, e) = match weights {
            [a, b, c, d] => (a, b, c, d, &0),
            [a, b, c, d, e] => (a, b, c, d, e),
            _ => {
                return Err(
                    "expected weights for commands,journals,flows,editor[,terminal]".into(),
                );
            }
        };
        let total = weights.iter().copied().map(u128::from).sum::<u128>();
        if total == 0 {
            return Err("at least one weight must be positive".into());
        }
        let mut previous = 0;
        let mut weight = 0;
        let mut count = |w: &u32| {
            weight += u128::from(*w);
            let end = (weight * u128::from(events) / total) as u64;
            let n = end - previous;
            previous = end;
            n
        };
        Ok(Self {
            commands: count(a),
            journals: count(b),
            flows: count(c),
            editor: count(d),
            terminal: count(e),
        })
    }

    pub fn mixed(self) -> bool {
        self.journals > 0 || self.flows > 0 || self.editor > 0 || self.terminal > 0
    }

    pub fn matches(self, kinds: &Value, prefill: u64) -> bool {
        [
            ("command.imported", self.commands),
            ("journal.entry", self.journals + prefill),
            ("lake.observed", self.flows),
            ("editor.reported", self.editor),
            ("terminal.session", u64::from(self.terminal > 0)),
            ("terminal.output", self.terminal.saturating_sub(1)),
        ]
        .iter()
        .all(|&(kind, n)| kinds.get(kind).map_or(n == 0, |v| v.as_u64() == Some(n)))
    }

    pub fn generate(self, out: &Path) -> Result<Vec<SyntheticInput>, String> {
        let mut inputs = Vec::new();
        if self.commands > 0 {
            let path = out.join("zsh_history");
            write_records(&path, self.commands, |file, i| {
                if self.mixed() && i % 2 == 0 {
                    writeln!(file, "echo untimed synthetic {i}")
                } else {
                    writeln!(file, ": {}:0;echo synthetic {i}", 1_600_000_000 + i * 60)
                }
            })?;
            inputs.push(SyntheticInput {
                format: "zsh",
                path,
            });
        }
        if self.journals > 0 {
            inputs.push(journal_input(out, self.journals, "measurement")?);
        }
        if self.flows > 0 {
            let path = out.join("lake");
            write_records(&path.join(FLOWS), self.flows, |file, i| {
                writeln!(
                    file,
                    "{}",
                    json!({"schema":"sinnix-capture-v1","schema_version":1,
                    "lane":"netflow","host":"bench","ts":1_760_000_000+i,"seq":i+1,
                    "payload":{"src":"192.0.2.1","dst":"198.51.100.2","bytes":i%65536},"raw_ref":null})
                )
            })?;
            inputs.push(SyntheticInput {
                format: "sinnix-lake",
                path,
            });
        }
        if self.editor > 0 {
            let path = out.join("integrations");
            write_spool(&path, self.editor, |i, _| {
                let line = json!({"source":"neovim","event":"BufEnter","path":format!("source/{i}.rs"),"filetype":"rust"});
                format!("{line}\n")
            })?;
            inputs.push(SyntheticInput {
                format: "integration-socket",
                path,
            });
        }
        if self.terminal > 0 {
            let path = out.join("recordings");
            write_records(&path.join(CAST), self.terminal, |file, i| {
                if i == 0 {
                    return writeln!(
                        file,
                        "{}",
                        json!({"version":3,"timestamp":1760000000,
                        "term":{"cols":120,"rows":40,"type":"xterm-256color"}})
                    );
                }
                // Independent of the chosen population size. Interleave short
                // writes, ordinary lines and bursts in a reproducible order.
                let rank = (i % 100) * 37 % 100;
                let bytes = match rank {
                    0..10 => 8 + rank,
                    10..50 => 18 + (rank - 10) * 8 / 5,
                    50..75 => 80 + (rank - 50) / 2,
                    75..90 => 96 + (rank - 75) * 8,
                    90..99 => 224 + (rank - 90) * 44,
                    _ => 1024,
                };
                writeln!(file, "{}", json!([0.01, "o", "x".repeat(bytes as usize)]))
            })?;
            inputs.push(SyntheticInput {
                format: "asciinema",
                path,
            });
        }
        Ok(inputs)
    }
}

pub(super) const CAST: &str = "20251009/bench/session.cast";
pub(super) const FLOWS: &str = "device/bench/netflow/netflow-20251009.jsonl";
pub(super) const SPOOL: &str = "000000000000.stream";

fn write_spool(
    path: &Path,
    events: u64,
    record: impl Fn(u64, u64) -> String,
) -> Result<(), String> {
    fs::create_dir(path).map_err(|e| e.to_string())?;
    write_records(&path.join(SPOOL), events, |file, i| {
        let us = 1_600_000_000_000_000u64 + i * 1_000_000;
        let entry = record(i, us);
        let len = entry.len() as u64;
        let received = i64::try_from(us * 1000).map_err(std::io::Error::other)?;
        let digest = blake3::Hasher::new()
            .update(&len.to_le_bytes())
            .update(&received.to_le_bytes())
            .update(entry.as_bytes())
            .finalize();
        file.write_all(&len.to_le_bytes())?;
        file.write_all(&received.to_le_bytes())?;
        file.write_all(digest.as_bytes())?;
        file.write_all(&(!len).to_le_bytes())?;
        file.write_all(entry.as_bytes())
    })
}

pub(super) fn journal_input(
    out: &Path,
    events: u64,
    namespace: &str,
) -> Result<SyntheticInput, String> {
    let path = out.join("journal");
    write_spool(&path, events, |i, us| {
        // Multiplication permutes the keys so ordered input does not make
        // equivalence-index insertion sequential.
        let key = i.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let message = match i {
            0 => String::new(),
            1 => "payload ".repeat(4097),
            _ => format!(
                "synthetic café record {i} {}",
                "payload ".repeat((i % 257) as usize)
            ),
        };
        format!(
            "__CURSOR={namespace}:s={key:016x};i={i}\n__REALTIME_TIMESTAMP={us}\nMESSAGE={message}\nPRIORITY=6\n\n"
        )
    })?;
    Ok(SyntheticInput {
        format: "journald",
        path,
    })
}

fn write_records(
    path: &Path,
    n: u64,
    mut write: impl FnMut(&mut BufWriter<fs::File>, u64) -> std::io::Result<()>,
) -> Result<(), String> {
    let create = || -> std::io::Result<_> {
        fs::create_dir_all(path.parent().expect("a generated input has a directory"))?;
        fs::File::create(path).map(BufWriter::new)
    };
    let mut file = create().map_err(|e| e.to_string())?;
    for i in 0..n {
        write(&mut file, i).map_err(|e| e.to_string())?;
    }
    file.flush().map_err(|e| e.to_string())
}
