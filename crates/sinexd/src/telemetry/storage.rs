//! A change in available blocks already includes every writer on the
//! filesystem. Adding the changes once per directory would multiply it.
use sinex_model::Timestamp;
use std::collections::{BTreeMap, VecDeque};
use std::path::Path;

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
    pub(crate) fn report(&self, now: i128) -> serde_json::Value {
        let mut current = self.clone();
        if let Some(last) = current.last_sample {
            let age = now - last.unix_ns();
            if age < 0 || age > 3 * super::EVERY.as_nanos() as i128 {
                current.reason = Some("stale observation".into());
                current.seconds_left = None;
                current.available_bytes = None;
            }
        }
        let mut value = serde_json::json!(current);
        value["warning"] = serde_json::json!(current.warning());
        value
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

#[derive(Default, Debug, Clone)]
pub(super) struct History(BTreeMap<u64, VecDeque<(Timestamp, u64)>>);

impl History {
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
            let samples = self.0.entry(id).or_default();
            let elapsed = |t: Timestamp| at.unix_ns() - t.unix_ns();
            if samples.back().is_some_and(|(t, _)| {
                elapsed(*t) <= 0 || elapsed(*t) > 3 * super::EVERY.as_nanos() as i128
            }) {
                samples.clear();
            }
            while samples
                .front()
                .is_some_and(|(t, _)| elapsed(*t) > crate::api::HISTORY_WINDOW.as_nanos() as i128)
            {
                samples.pop_front();
            }
            let free = volume.available_bytes.expect("successful observation");
            samples.push_back((at, free));
            let first = samples[0].0;
            volume.first_sample = Some(first);
            volume.last_sample = Some(at);
            if samples.len() < 3 {
                volume.reason = Some("insufficient history".into());
            } else {
                let used = samples
                    .iter()
                    .zip(samples.iter().skip(1))
                    .map(|(a, b)| u128::from(a.1.saturating_sub(b.1)))
                    .sum::<u128>();
                volume.consumed_bytes = u64::try_from(used).ok();
                if free == 0 {
                    volume.seconds_left = Some(0);
                } else if let Some(nanos) =
                    (u128::from(free) * elapsed(first) as u128).checked_div(used)
                {
                    volume.seconds_left = u64::try_from(nanos / 1_000_000_000).ok();
                    if volume.seconds_left.is_none() {
                        volume.reason = Some("estimate exceeds time range".into());
                    }
                } else {
                    volume.reason = Some("no observed growth".into());
                }
            }
            result.push(volume);
        }
        result
    }
}

#[cfg(test)]
mod tests;
