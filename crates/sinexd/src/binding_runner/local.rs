//! Poll current inputs before walking older files of the same sources.
use super::*;
use sinex_source_core::registry::Shape;

/// Many sources declare continuous arrival for a whole directory. A day
/// file from last year has the same declaration as today's. Give each
/// such source its most recently written file up front, even on restart.
/// Exact modification times do not decide whether any input gets read.
pub(super) fn order(readers: &mut [BindingReader]) -> usize {
    let mut newest = BTreeMap::new();
    let mut current = BTreeSet::new();
    for reader in readers.iter() {
        let spec = reader.source.spec();
        if reader.shared() || spec.expect.silent_after().is_none() {
            continue;
        }
        if spec.intake.shape() == Some(Shape::AppendFile) {
            let at = reader.append_mtime();
            let entry = newest
                .entry(spec.name)
                .or_insert((at, &reader.binding.name));
            if at > entry.0 {
                *entry = (at, &reader.binding.name);
            }
        } else {
            current.insert(reader.binding.name.clone());
        }
    }
    current.extend(newest.into_values().map(|(_, name)| name.clone()));
    // Keep shared passes together so compatible routes still read once.
    readers.sort_by_key(|r| {
        (
            r.shared(),
            !current.contains(&r.binding.name),
            r.source.spec().expect.silent_after().is_none(),
        )
    });
    readers.partition_point(|r| !r.shared() && current.contains(&r.binding.name))
}

impl Reads {
    pub(super) async fn local_round(
        &self,
        conn: &mut PgConnection,
        rounds: &mut Rounds,
        readers: &mut [BindingReader],
        current: usize,
        interval: Duration,
    ) {
        let (live, rest) = readers.split_at_mut(current);
        if live.is_empty() {
            return self.round(conn, rounds, rest).await;
        }
        self.round(conn, rounds, live).await;
        let mut last = std::time::Instant::now();
        let (files, shared) = rest.split_at_mut(rest.partition_point(|r| !r.shared()));
        for reader in files {
            if *self.stop.borrow() {
                return;
            }
            self.round(conn, rounds, std::slice::from_mut(reader)).await;
            if !*self.stop.borrow() && last.elapsed() >= interval {
                self.round(conn, rounds, live).await;
                last = std::time::Instant::now();
            }
        }
        if !shared.is_empty() {
            self.round(conn, rounds, shared).await;
        }
    }
}
