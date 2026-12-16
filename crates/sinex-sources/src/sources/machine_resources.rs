//! Kernel counters as read, before calculating rates. A process lifetime is
//! identified by boot, PID and start ticks, even across wall-clock changes.
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sinex_model::event_types::telemetry::ResourceSampled;
use sinex_model::{Class, InputRef, Timestamp};
use sinex_source_core::discovery::{
    CaptureOption, CaptureStream, CaptureValue, CapturedBy, DiscoverySpec, Location,
};
use sinex_source_core::drivers::live_stream::{self, LiveStream, Rotation, SpoolWriter};
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{RecordError, RecordResult, Stateless, StatelessParser};
use std::fs::{self, File};
use std::io::{self, Read};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

pub const SPEC: SourceSpec = SourceSpec {
    name: "machine.resources",
    intake: Intake::Input(Shape::LiveStream),
    expect: Expectation::continuous_days(1),
    purpose: "kernel resource counters by boot, process, control group and device",
    parser: "linux-resources",
    event_types: &["resource.sampled", "capture.gap"],
    framer: sinex_source_core::Framer::LINES,
    ..SourceSpec::of_class(Class::Guarded)
};

#[derive(Serialize, Deserialize)]
struct Sample {
    boot_id: String,
    boot_ns: i64,
    ticks_per_second: u64,
    path: String,
    inode: Option<u64>,
    data: Result<String, String>,
}

impl Sample {
    fn values(&self) -> Result<Map<String, Value>, RecordError> {
        let mut values = Map::new();
        values.insert("path".into(), json!(self.path));
        values.insert("boot_ns".into(), json!(self.boot_ns));
        values.insert("ticks_per_second".into(), json!(self.ticks_per_second));
        if let Some(inode) = self.inode {
            values.insert("inode".into(), json!(inode));
        }
        let data = match &self.data {
            Ok(data) => STANDARD
                .decode(data)
                .record("invalid kernel sample encoding")?,
            Err(reason) => {
                values.insert("unavailable".into(), json!(reason));
                return Ok(values);
            }
        };
        let number = |s: &str| s.parse::<u64>().record("invalid kernel counter");
        match self.path.as_str() {
            "proc/stat" => {
                let text = std::str::from_utf8(&data).record("invalid host statistics")?;
                for line in text.lines().filter(|s| s.starts_with("cpu")) {
                    let mut fields = line.split_whitespace();
                    let cpu = fields
                        .next()
                        .ok_or_else(|| RecordError::new("missing CPU"))?;
                    let ticks = fields.map(number).collect::<Result<Vec<_>, _>>()?;
                    values.insert(format!("{cpu}_ticks"), json!(ticks));
                }
            }
            path if path.starts_with("proc/") && path.ends_with("/stat") => {
                // The parenthesized process name may include spaces, ')' or non-UTF8 bytes.
                let end = data
                    .iter()
                    .rposition(|b| *b == b')')
                    .ok_or_else(|| RecordError::new("missing process name"))?;
                let rest =
                    std::str::from_utf8(&data[end + 1..]).record("invalid process statistics")?;
                let fields: Vec<_> = rest.split_whitespace().collect();
                let pid = path
                    .split('/')
                    .nth(1)
                    .ok_or_else(|| RecordError::new("missing pid"))?;
                values.insert("pid".into(), json!(number(pid)?));
                for (name, field) in [
                    ("user_ticks", 14),
                    ("system_ticks", 15),
                    ("start_ticks", 22),
                    ("virtual_bytes", 23),
                    ("resident_pages", 24),
                ] {
                    let raw = fields
                        .get(field - 3)
                        .ok_or_else(|| RecordError::new("short process statistics"))?;
                    values.insert(name.into(), json!(number(raw)?));
                }
            }
            path if path.ends_with("/cpu.stat") => {
                for line in std::str::from_utf8(&data)
                    .record("invalid cgroup CPU statistics")?
                    .lines()
                {
                    let (name, value) = line
                        .split_once(' ')
                        .ok_or_else(|| RecordError::new("invalid cgroup counter"))?;
                    values.insert(name.into(), json!(number(value.trim())?));
                }
            }
            path if path.ends_with("/temp") => {
                let temperature = std::str::from_utf8(&data)
                    .record("invalid temperature")?
                    .trim()
                    .parse::<i64>()
                    .record("invalid temperature")?;
                values.insert("millidegrees_celsius".into(), json!(temperature));
            }
            path if path.starts_with("sys/block/") && path.ends_with("/stat") => {
                let counters = std::str::from_utf8(&data)
                    .record("invalid block statistics")?
                    .split_whitespace()
                    .map(number)
                    .collect::<Result<Vec<_>, _>>()?;
                for (index, name) in [
                    (0, "reads"),
                    (2, "sectors_read"),
                    (3, "read_ms"),
                    (4, "writes"),
                    (6, "sectors_written"),
                    (7, "write_ms"),
                    (8, "in_flight"),
                    (9, "busy_ms"),
                ] {
                    values.insert(
                        name.into(),
                        json!(
                            counters
                                .get(index)
                                .ok_or_else(|| RecordError::new("short block statistics"))?
                        ),
                    );
                }
                values.insert("sector_bytes".into(), json!(512));
            }
            _ => return Err(RecordError::new("unknown kernel sample")),
        }
        Ok(values)
    }
}

pub struct Resources {
    host: String,
}
impl StatelessParser for Resources {
    type Record<'a> = Map<String, Value>;
    type Payload = ResourceSampled;
    fn parse(
        &self,
        record: &Map<String, Value>,
        _: &sinex_source_core::RecordContext<'_>,
    ) -> Result<Vec<ResourceSampled>, RecordError> {
        let (received, bytes) = live_stream::received(record).map_err(RecordError::new)?;
        let sample: Sample = serde_json::from_slice(&bytes).record("invalid resource sample")?;
        Ok(vec![ResourceSampled {
            values: sample.values()?,
            table: format!("linux:{}:{}", sample.boot_id, sample.path),
            row_id: sample.boot_ns,
            observed_at: Some(received),
            host: Some(self.host.clone()),
            boot_id: Some(sample.boot_id),
        }])
    }
}

struct Collector<'a> {
    root: &'a Path,
    boot_id: String,
    writer: SpoolWriter,
    count: u64,
}

impl Collector<'_> {
    fn record(
        &mut self,
        path: &Path,
        read: impl FnOnce() -> io::Result<(u64, Vec<u8>)>,
    ) -> io::Result<()> {
        let clock = rustix::time::clock_gettime(rustix::time::ClockId::Boottime);
        let received = Timestamp::now();
        let (inode, data) = match read() {
            Ok((inode, bytes)) => (Some(inode), Ok(STANDARD.encode(bytes))),
            Err(error) => (None, Err(error.to_string())),
        };
        let name = path.strip_prefix(self.root).map_err(io::Error::other)?;
        // Escape percent itself so a literal %FF cannot alias a non-UTF-8 name.
        let mut path = String::new();
        for &byte in name.as_os_str().as_encoded_bytes() {
            if byte.is_ascii_graphic() && byte != b'%' {
                path.push(char::from(byte));
            } else {
                use std::fmt::Write;
                write!(path, "%{byte:02X}").expect("writing to String cannot fail");
            }
        }
        let sample = Sample {
            path,
            boot_id: self.boot_id.clone(),
            boot_ns: clock.tv_sec * 1_000_000_000 + clock.tv_nsec,
            ticks_per_second: rustix::param::clock_ticks_per_second(),
            inode,
            data,
        };
        self.writer
            .append(received, &serde_json::to_vec(&sample)?)?;
        self.count += 1;
        Ok(())
    }

    fn read(&mut self, path: &Path) -> io::Result<()> {
        self.record(path, || {
            let mut file = File::open(path)?;
            let inode = file.metadata()?.ino();
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes)?;
            Ok((inode, bytes))
        })
    }

    fn entries(
        &mut self,
        dir: &Path,
        mut visit: impl FnMut(&mut Self, fs::DirEntry) -> io::Result<()>,
    ) -> io::Result<()> {
        let entries = match fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(error) => return self.record(dir, || Err(error)),
        };
        for result in entries {
            match result {
                Ok(entry) => visit(self, entry)?,
                Err(error) => self.record(dir, || Err(error))?,
            }
        }
        Ok(())
    }

    fn collect(&mut self) -> io::Result<()> {
        self.read(&self.root.join("proc/stat"))?;
        self.entries(&self.root.join("proc"), |collector, entry| {
            if entry
                .file_name()
                .as_encoded_bytes()
                .iter()
                .all(u8::is_ascii_digit)
            {
                collector.read(&entry.path().join("stat"))?;
            }
            Ok(())
        })?;
        let mut pending = vec![self.root.join("sys/fs/cgroup")];
        while let Some(group) = pending.pop() {
            self.read(&group.join("cpu.stat"))?;
            self.entries(&group, |collector, entry| {
                match entry.file_type() {
                    Ok(kind) if kind.is_dir() => pending.push(entry.path()),
                    Ok(_) => {}
                    Err(error) => collector.record(&entry.path(), || Err(error))?,
                }
                Ok(())
            })?;
        }
        for (directory, prefix, file) in [
            ("sys/block", "", "stat"),
            ("sys/class/thermal", "thermal_zone", "temp"),
        ] {
            self.entries(&self.root.join(directory), |collector, entry| {
                if entry
                    .file_name()
                    .as_encoded_bytes()
                    .starts_with(prefix.as_bytes())
                {
                    collector.read(&entry.path().join(file))?;
                }
                Ok(())
            })?;
        }
        self.writer.sync()
    }
}

fn capture(spool: &Path, stop: &sinex_source_core::capture::CaptureStop) -> io::Result<u64> {
    let mut collector = Collector {
        root: Path::new("/"),
        boot_id: fs::read_to_string("/proc/sys/kernel/random/boot_id")?
            .trim()
            .into(),
        writer: SpoolWriter::open(spool, Rotation::default())?,
        count: 0,
    };
    while !stop.stopped() {
        let start = Instant::now();
        collector.collect()?;
        if stop.wait(Duration::from_secs(1).saturating_sub(start.elapsed())) {
            break;
        }
    }
    Ok(collector.count)
}

pub fn driver(spool: PathBuf, host: String) -> LiveStream {
    LiveStream::new(
        spool,
        InputRef {
            kind: "linux".into(),
            locator: "resources".into(),
            host,
        },
    )
}

super::input_format! {
    /// Linux kernel resource samples read from the capture spool.
    pub FORMAT = "linux-resources" {
    specs: [SPEC],
    parser: |b| Stateless(Resources { host: b.settings.host.clone() }),
    discovery: DiscoverySpec {
        captured_by: CapturedBy::System,
        locations: &[Location::new("spool", "resources")],
        streams: &[CaptureStream {
            spool: "resources",
            options: &[CaptureOption { name: "enabled", value: CaptureValue::Boolean(false) }],
            capabilities: &[],
        }],
        ..DiscoverySpec::DEFAULT
    },
    plan: single,
    reader: polled(driver),
    capture: |b, _context, stop| capture(&b.input, stop).map_err(|error| {
        match live_stream::mark_unable(&b.input, Timestamp::now(), live_stream::Outage::CaptureFailed, &error.to_string()) {
            Ok(()) => error.to_string(),
            Err(mark) => format!("{error}; cannot record resource capture interruption: {mark}"),
        }
    }),
} }

#[cfg(test)]
mod tests;
