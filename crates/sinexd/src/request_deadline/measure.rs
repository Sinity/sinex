//! Attribute PostgreSQL pool waits to their task's request, including a wait
//! cancelled before a connection arrived. No thread-local CPU on async tasks.
use super::{Budget, Error, Instant, Ordering};
use std::collections::BTreeMap;
use std::sync::{LazyLock, Mutex};

#[derive(Default, Clone, serde::Serialize)]
struct Distribution {
    wall_us: [u64; 32],
    pool_wait_us: u64,
    acquisitions: u64,
    admitted: u64,
}

type Totals = BTreeMap<&'static str, BTreeMap<&'static str, Distribution>>;
static TOTALS: LazyLock<Mutex<Totals>> = LazyLock::new(Default::default);

pub(crate) fn snapshot() -> serde_json::Value {
    let totals = TOTALS.lock().unwrap_or_else(|e| e.into_inner()).clone();
    serde_json::json!(totals)
}

pub(super) struct Request<'a> {
    pub name: &'static str,
    pub budget: &'a Budget,
    pub outcome: &'static str,
}

impl Request<'_> {
    pub(super) fn ended<T>(&mut self, result: &crate::Result<T>) {
        self.outcome = match result {
            Ok(_) => "returned",
            Err(Error::Failure(f)) if f.kind == command_surface::FailureKind::Timeout => "timeout",
            Err(_) => "error",
        };
    }
}

impl Drop for Request<'_> {
    fn drop(&mut self) {
        let wall = self.budget.start.elapsed().as_micros().max(1);
        let mut totals = TOTALS.lock().unwrap_or_else(|e| e.into_inner());
        let row = totals
            .entry(self.name)
            .or_default()
            .entry(self.outcome)
            .or_default();
        row.wall_us[wall.ilog2().min(31) as usize] += 1;
        row.pool_wait_us += self.budget.pool_us.load(Ordering::Relaxed);
        row.acquisitions += self.budget.acquisitions.load(Ordering::Relaxed);
        row.admitted += u64::from(self.budget.admitted.load(Ordering::Acquire));
    }
}

pub(super) struct Wait<'a>(pub &'a Budget, pub Instant);
impl Drop for Wait<'_> {
    fn drop(&mut self) {
        self.0
            .pool_us
            .fetch_add(self.1.elapsed().as_micros() as u64, Ordering::Relaxed);
        self.0.acquisitions.fetch_add(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests;
