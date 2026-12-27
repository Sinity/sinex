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
    first_sample: Option<Timestamp>,
    last_sample: Option<Timestamp>,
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
    /// The runway as a sentence, days rounded down to a tenth.
    pub(crate) fn runway(&self) -> String {
        let tenths = self.seconds_left.unwrap_or(0) / 8640;
        format!(
            "disk: {}.{} days until the filesystem of {} is full",
            tenths / 10,
            tenths % 10,
            self.components.join(", ")
        )
    }
    pub(super) fn reading(&self) -> Option<sinex_store::telemetry::Reading> {
        let mut measures =
            BTreeMap::from([("available_bytes".into(), self.available_bytes? as f64)]);
        if let Some(bytes) = self.consumed_bytes {
            measures.insert("consumed_bytes".into(), bytes as f64);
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

/// The samples an estimate reads. A day holds the build trees and exports that
/// take space and give it back.
pub(crate) const WINDOW: Duration = Duration::from_secs(86400);

fn nanos(duration: Duration) -> i128 {
    i128::try_from(duration.as_nanos()).unwrap_or(i128::MAX)
}

/// How fast free space shrank between the earlier and the later half of a
/// window. The halves are compared by their means, so space held for a short
/// while weighs only as long as it was held, wherever in the window that was.
struct Trend {
    first: Timestamp,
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

    /// What the window took at this rate; zero when space was given back.
    fn consumed(&self, at: Timestamp) -> u64 {
        let seconds = (at.unix_ns() - self.first.unix_ns()) as f64 / 1e9;
        (self.bytes_per_second * seconds).round().max(0.) as u64
    }
}

/// The trend of `samples`, once they cover a quarter of the window.
fn trend(samples: &VecDeque<(Timestamp, u64)>, at: Timestamp) -> Option<Trend> {
    let age = |t: Timestamp| at.unix_ns() - t.unix_ns();
    let first = samples.front()?.0;
    let covered = age(first);
    if covered < nanos(WINDOW) / 4 {
        return None;
    }
    let middle = samples.partition_point(|(t, _)| age(*t) > covered / 2);
    // Mean age in seconds and mean free bytes of a half.
    let mean = |half: std::ops::Range<usize>| {
        let n = half.len() as f64;
        let (ages, free) = samples
            .range(half)
            .fold((0., 0.), |(ages, bytes), (t, free)| {
                (ages + age(*t) as f64 / 1e9, bytes + *free as f64)
            });
        (ages / n, free / n)
    };
    let (earlier, later) = (mean(0..middle), mean(middle..samples.len()));
    Some(Trend {
        first,
        bytes_per_second: (earlier.1 - later.1) / (earlier.0 - later.0),
    })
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
        self.0.retain(|id, _| volumes.contains_key(id));
        for (id, mut volume) in volumes {
            let free = volume.available_bytes.expect("successful observation");
            let samples = self.0.entry(id).or_default();
            // A clock set back leaves samples that are not before this one.
            samples.retain(|(t, _)| *t < at && at.unix_ns() - t.unix_ns() <= nanos(WINDOW));
            samples.push_back((at, free));
            volume.first_sample = samples.front().map(|(t, _)| *t);
            volume.last_sample = Some(at);
            match trend(samples, at) {
                _ if free == 0 => volume.seconds_left = Some(0),
                None => volume.reason = Some("insufficient history".into()),
                Some(trend) => {
                    volume.first_sample = Some(trend.first);
                    volume.consumed_bytes = Some(trend.consumed(at));
                    let seconds = trend.seconds_left(free);
                    if trend.consumed(at) == 0 {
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
