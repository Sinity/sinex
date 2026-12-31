//! A change in available blocks already includes every writer on the
//! filesystem. Adding the changes once per directory would multiply it.
use sinex_model::Timestamp;
use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::time::Duration;

pub(crate) const WARNINGS: [(u64, bool); 2] = [(3 * 86400, true), (14 * 86400, false)];

#[derive(Debug, Clone, Default, serde::Serialize)]
pub(crate) struct Volume {
    filesystem: Option<u64>,
    components: Vec<String>,
    available_bytes: Option<u64>,
    lowest_available_bytes: Option<u64>,
    first_sample: Option<Timestamp>,
    last_sample: Option<Timestamp>,
    window_seconds: Option<u64>,
    net_growth_bytes: Option<u64>,
    consumed_bytes: Option<u64>,
    seconds_left: Option<u64>,
    reason: Option<String>,
}

impl Volume {
    pub(crate) fn warning(&self) -> Option<&'static str> {
        let seconds = self.seconds_left?;
        WARNINGS
            .iter()
            .find(|(threshold, _)| seconds < *threshold)
            .map(|(_, interrupt)| if *interrupt { "interrupt" } else { "passive" })
    }
    /// What this observation still says at `now`: a stale one says only that.
    pub(crate) fn current(&self, now: i128) -> Self {
        let mut current = self.clone();
        if let Some(last) = current.last_sample {
            let age = now - last.unix_ns();
            if age < 0 || age > 3 * super::EVERY.as_nanos() as i128 {
                current.reason = Some("stale observation".into());
                current.seconds_left = None;
                current.available_bytes = None;
            }
        }
        current
    }
    pub(crate) fn report(&self) -> serde_json::Value {
        let mut value = serde_json::json!(self);
        value["warning"] = serde_json::json!(self.warning());
        value
    }
    /// Keep a short runway visible even when it would round down to 0.0 days.
    pub(crate) fn runway(&self) -> String {
        let components = self.components.join(", ");
        let Some(seconds) = self.seconds_left else {
            return format!("disk: time to full unknown for {components}");
        };
        let left = match seconds {
            0 if self.available_bytes == Some(0) => {
                return format!("disk: the filesystem of {components} is full");
            }
            0..60 => "less than a minute".to_owned(),
            60..3600 => format!("{} min", seconds / 60),
            3600..86400 => format!("{} h {} min", seconds / 3600, seconds / 60 % 60),
            _ => format!("{}.{} days", seconds / 86400, seconds / 8640 % 10),
        };
        format!("disk: {left} until the filesystem of {components} is full")
    }
    pub(crate) fn reading(&self) -> Option<sinex_store::telemetry::Reading> {
        let mut measures = BTreeMap::from([
            ("available_bytes".into(), self.available_bytes? as f64),
            (
                "lowest_available_bytes".into(),
                self.lowest_available_bytes? as f64,
            ),
        ]);
        if let Some(bytes) = self.consumed_bytes {
            measures.insert("consumed_bytes".into(), bytes as f64);
            let span = self.last_sample?.unix_ns() - self.first_sample?.unix_ns();
            measures.insert("window_seconds".into(), span as f64 / 1e9);
        }
        if let Some(seconds) = self.seconds_left {
            measures.insert("seconds_left".into(), seconds as f64);
        }
        Some(sinex_store::telemetry::Reading {
            component: "filesystem",
            name: self.filesystem?.to_string(),
            measures,
        })
    }
}

pub(super) fn capacity(path: &Path) -> Result<(u64, u64), String> {
    let fs = rustix::fs::statvfs(path).map_err(|e| e.to_string())?;
    let available = fs
        .f_bavail
        .checked_mul(fs.f_frsize)
        .ok_or("available byte count overflow")?;
    if fs.f_fsid == 0 || fs.f_frsize == 0 {
        return Err("filesystem identity or block size unavailable".into());
    }
    Ok((fs.f_fsid, available))
}

/// Retain the full baseline even when recent growth gives a shorter runway.
const DAY: Duration = Duration::from_secs(86400);
pub(crate) const WINDOW: Duration = Duration::from_secs(3 * DAY.as_secs());
const MIN_HISTORY: Duration = Duration::from_secs(6 * 3600);

fn nanos(duration: Duration) -> i128 {
    i128::try_from(duration.as_nanos()).unwrap_or(i128::MAX)
}

/// Rate between the mean observations of two periods. A brief dip affects
/// only a few samples even when it coincides with the edge of a period.
struct Trend {
    first: Timestamp,
    net_growth_bytes: u64,
    consumed_bytes: u64,
    bytes_per_second: f64,
}

impl Trend {
    fn seconds_left(&self, free: u64) -> f64 {
        if self.bytes_per_second > 0. {
            free as f64 / self.bytes_per_second
        } else {
            f64::INFINITY
        }
    }
}

/// A recent burst may be diluted by days of flat samples. Conversely, a
/// pause today can hide a sustained decline. Use the higher rate and keep
/// its own start and consumption together.
fn trend(samples: &VecDeque<(Timestamp, u64)>, at: Timestamp) -> Option<Trend> {
    let age = |t: Timestamp| at.unix_ns() - t.unix_ns();
    let mean = |period: std::ops::Range<usize>| {
        let n = period.len() as f64;
        let (ages, free) = samples
            .range(period)
            .fold((0., 0.), |(ages, bytes), (t, free)| {
                (ages + age(*t) as f64 / 1e9, bytes + *free as f64)
            });
        (ages / n, free / n)
    };
    let estimate = |start: usize, parts: i128| {
        let &(first, initial) = samples.get(start)?;
        let covered = age(first);
        if covered < nanos(MIN_HISTORY) {
            return None;
        }
        let split = samples.partition_point(|(t, _)| age(*t) > covered / parts);
        let (earlier, later) = (mean(start..split), mean(split..samples.len()));
        // A scratch allocation can depress the second mean long after
        // cleanup. One byte left behind must not make the entire dip look
        // permanent. Bound the smoothed rate by this window's net loss.
        let net_growth_bytes = initial.saturating_sub(samples.back()?.1);
        let seconds = covered as f64 / 1e9;
        let smoothed = (earlier.1 - later.1) / (earlier.0 - later.0);
        let bytes_per_second = smoothed.clamp(0., net_growth_bytes as f64 / seconds);
        Some(Trend {
            first,
            net_growth_bytes,
            consumed_bytes: (bytes_per_second * seconds).round() as u64,
            bytes_per_second,
        })
    };
    let day = samples.partition_point(|(t, _)| age(*t) > nanos(DAY));
    let recent = estimate(day, 2);
    if day == 0 {
        return recent;
    }
    let baseline = estimate(0, 3)?;
    match recent {
        Some(short) if short.bytes_per_second > baseline.bytes_per_second => Some(short),
        _ => Some(baseline),
    }
}

/// Free space by filesystem, oldest first.
#[derive(Default, Debug, Clone)]
pub(super) struct History(BTreeMap<u64, VecDeque<(Timestamp, u64)>>);

impl History {
    /// Continue from the samples stored before this process started, so a
    /// restart does not forget the trend. They are in time order.
    pub(super) fn resume(&mut self, stored: impl IntoIterator<Item = (u64, Timestamp, u64)>) {
        for (filesystem, at, free) in stored {
            self.0.entry(filesystem).or_default().push_back((at, free));
        }
    }

    pub(super) fn observe(
        &mut self,
        at: Timestamp,
        observations: impl IntoIterator<Item = (String, Result<(u64, u64), String>)>,
    ) -> Vec<Volume> {
        let mut volumes = BTreeMap::<u64, Volume>::new();
        let mut result = Vec::new();
        for (component, observation) in observations {
            match observation {
                Err(reason) => result.push(Volume {
                    components: vec![component],
                    reason: Some(reason),
                    ..Volume::default()
                }),
                Ok((id, bytes)) => {
                    let volume = volumes.entry(id).or_default();
                    volume.filesystem = Some(id);
                    volume.components.push(component);
                    volume.available_bytes = Some(bytes);
                }
            }
        }
        // A failed stat is a missing sample. Keep the recent observations
        // so the next successful measurement can still use them.
        self.0.retain(|_, samples| {
            samples.retain(|(t, _)| *t < at && at.unix_ns() - t.unix_ns() <= nanos(WINDOW));
            !samples.is_empty()
        });
        for (id, mut volume) in volumes {
            let free = volume.available_bytes.expect("successful observation");
            let samples = self.0.entry(id).or_default();
            samples.push_back((at, free));
            volume.lowest_available_bytes = samples.iter().map(|(_, bytes)| *bytes).min();
            volume.first_sample = samples.front().map(|(t, _)| *t);
            volume.last_sample = Some(at);
            match trend(samples, at) {
                _ if free == 0 => volume.seconds_left = Some(0),
                None => volume.reason = Some("insufficient history".into()),
                Some(trend) => {
                    volume.first_sample = Some(trend.first);
                    volume.window_seconds =
                        u64::try_from((at.unix_ns() - trend.first.unix_ns()) / 1_000_000_000).ok();
                    volume.net_growth_bytes = Some(trend.net_growth_bytes);
                    volume.consumed_bytes = Some(trend.consumed_bytes);
                    let seconds = trend.seconds_left(free);
                    if trend.consumed_bytes == 0 {
                        volume.reason = Some("no observed growth".into());
                    } else if seconds < u64::MAX as f64 {
                        volume.seconds_left = Some(seconds as u64);
                    } else {
                        volume.reason = Some("estimate exceeds time range".into());
                    }
                }
            }
            result.push(volume);
        }
        result
    }
}

#[cfg(test)]
mod tests;
