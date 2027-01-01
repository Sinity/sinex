//! A monitor drops its descriptor-owning message before handing bytes to
//! this queue. Only the consumer touches the filesystem or encodes blocks.
use super::parser::{Packet, Section, Statistics};
use rustix::time::{ClockId, clock_gettime};
use serde::Serialize;
use sinex_model::Timestamp;
use sinex_model::event_types::capture::{Gap, SequenceGap};
use sinex_source_core::drivers::{live_stream::Rotation, pcapng, segments::SegmentWriter};
use std::collections::VecDeque;
use std::io;
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const STREAM: &str = super::SPEC.name;
const SYNC: Duration = Duration::from_secs(1);
const PACKETS: usize = 8192;
const BYTES: usize = 64 << 20;

fn nanos(at: Timestamp) -> io::Result<u64> {
    u64::try_from(at.unix_ns()).map_err(io::Error::other)
}

fn gap_block(at: Timestamp, gap: Gap) -> io::Result<Vec<u8>> {
    let metadata = serde_json::to_string(&Statistics { gap: Some(gap) })?;
    pcapng::statistics(0, nanos(at)?, &metadata).map_err(io::Error::other)
}

struct Received {
    sequence: u64,
    at: Timestamp,
    options: Packet,
    data: Vec<u8>,
    queued: Instant,
}

// One independent control slot per run of lost packets. A run can only
// start after an accepted packet, so at most PACKETS + 1 slots are needed.
enum Item {
    Message(Received),
    Loss {
        start: Timestamp,
        end: Timestamp,
        sequence: SequenceGap,
    },
}

#[derive(Default, Serialize)]
struct Peaks {
    peak_packets: usize,
    peak_bytes: usize,
    peak_wait_ns: u128,
    overflow: u64,
}

#[derive(Default)]
struct Queue {
    items: VecDeque<Item>,
    packets: usize,
    bytes: usize,
    peaks: Peaks,
    stopped: bool,
    failure: Option<String>,
    #[cfg(test)]
    stalled_capacity: Option<usize>,
}

impl Queue {
    fn push(&mut self, received: Received, packets: usize, bytes: usize) {
        #[cfg(test)]
        let packets = self.stalled_capacity.unwrap_or(packets);
        // One packet larger than the byte budget fits in an empty queue.
        if self.packets >= packets
            || (self.packets != 0 && received.data.len() > bytes.saturating_sub(self.bytes))
        {
            self.peaks.overflow += 1;
            if let Some(Item::Loss {
                start,
                end,
                sequence,
            }) = self.items.back_mut()
            {
                *start = (*start).min(received.at);
                *end = (*end).max(received.at);
                sequence.last_missing = received.sequence;
            } else {
                self.items.push_back(Item::Loss {
                    start: received.at,
                    end: received.at,
                    sequence: SequenceGap {
                        first_missing: received.sequence,
                        last_missing: received.sequence,
                    },
                });
            }
            return;
        }
        self.packets += 1;
        self.bytes += received.data.len();
        self.peaks.peak_packets = self.peaks.peak_packets.max(self.packets);
        self.peaks.peak_bytes = self.peaks.peak_bytes.max(self.bytes);
        self.items.push_back(Item::Message(received));
    }

    fn pop(&mut self) -> Option<Item> {
        let item = self.items.pop_front()?;
        if let Item::Message(received) = &item {
            self.packets -= 1;
            self.bytes -= received.data.len();
            self.peaks.peak_wait_ns = self
                .peaks
                .peak_wait_ns
                .max(received.queued.elapsed().as_nanos());
        }
        Some(item)
    }
}

#[derive(Default)]
struct Shared {
    queue: Mutex<Queue>,
    ready: Condvar,
}

enum Work {
    Sync,
    Write(Item),
    Close(Peaks),
}

impl Shared {
    // Only bookkeeping runs under the queue lock. The same deadline
    // applies while idle and when the queue never empties.
    fn next(&self, deadline: Instant) -> Work {
        let mut queue = self.queue.lock().unwrap();
        loop {
            let wait = deadline.saturating_duration_since(Instant::now());
            if wait.is_zero() {
                return Work::Sync;
            }
            #[cfg(test)]
            if queue.stalled_capacity.is_some() && !queue.stopped {
                queue = self.ready.wait_timeout(queue, wait).unwrap().0;
                continue;
            }
            if let Some(item) = queue.pop() {
                return Work::Write(item);
            }
            if queue.stopped {
                return Work::Close(std::mem::take(&mut queue.peaks));
            }
            queue = self.ready.wait_timeout(queue, wait).unwrap().0;
        }
    }

    fn drain(&self, clock: sinex_source_core::Clock, mut writer: SegmentWriter) -> io::Result<u64> {
        let mut written = 0;
        let mut deadline = Instant::now() + SYNC;
        loop {
            match self.next(deadline) {
                Work::Sync => {
                    writer.sync()?;
                    deadline = Instant::now() + SYNC;
                }
                Work::Close(peaks) => {
                    close(clock, writer, peaks)?;
                    return Ok(written);
                }
                Work::Write(Item::Message(received)) => {
                    let block = pcapng::packet(
                        0,
                        nanos(received.at)?,
                        received.sequence,
                        &received.data,
                        &serde_json::to_string(&received.options)?,
                    )
                    .map_err(io::Error::other)?;
                    writer.append(received.sequence, &block)?;
                    written += 1;
                }
                Work::Write(Item::Loss {
                    start,
                    end,
                    sequence,
                }) => {
                    writer.record(&gap_block(
                        end,
                        Gap {
                            stream: STREAM.into(),
                            start: Some(start),
                            end: Some(end),
                            reason: "overflow".into(),
                            sequence: Some(sequence),
                        },
                    )?)?;
                }
            }
        }
    }
}

fn close(
    clock: sinex_source_core::Clock,
    mut writer: SegmentWriter,
    peaks: Peaks,
) -> io::Result<()> {
    #[derive(Serialize)]
    struct Closed {
        #[serde(flatten)]
        statistics: Statistics,
        #[serde(flatten)]
        peaks: Peaks,
        synced_sequence: Option<u64>,
        closed: bool,
    }
    writer.sync()?;
    let metadata = serde_json::to_string(&Closed {
        statistics: Statistics { gap: None },
        peaks,
        synced_sequence: writer.synced_sequence(),
        closed: true,
    })?;
    let block = pcapng::statistics(0, nanos(clock())?, &metadata).map_err(io::Error::other)?;
    writer.record(&block)?;
    writer.close()
}

pub(super) struct Writer {
    clock: sinex_source_core::Clock,
    shared: Arc<Shared>,
    worker: Option<JoinHandle<io::Result<u64>>>,
    sequence: u64,
}

impl Writer {
    pub(super) fn open(
        clock: sinex_source_core::Clock,
        spool: &Path,
        bus_id: &str,
        bootstrap: &str,
        daemon_read: bool,
    ) -> io::Result<Self> {
        let at = clock();
        let section = Section {
            capture_uuid: uuid::Uuid::now_v7().to_string(),
            bootstrap: Some(bootstrap.to_owned()),
        };
        let mut header =
            pcapng::section(&serde_json::to_string(&section)?).map_err(io::Error::other)?;
        let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")?;
        let interface = serde_json::json!({
            "bus_id": bus_id,
            "boot_id": boot.trim(),
            "uid": rustix::process::getuid().as_raw(),
            "bus": if daemon_read { "system" } else { "session" },
            "started_ns": nanos(at)?,
        });
        header.extend(
            pcapng::interface(pcapng::LINKTYPE_DBUS, &interface.to_string())
                .map_err(io::Error::other)?,
        );
        let mut writer = SegmentWriter::open(spool, Rotation::default(), header, daemon_read)?;
        writer.resume_gap(clock, at, |gap| gap_block(at, gap), STREAM)?;
        let shared = Arc::new(Shared::default());
        let consumer = shared.clone();
        let worker = thread::Builder::new()
            .name("bus-spool".into())
            .spawn(move || {
                let result = consumer.drain(clock, writer);
                if let Err(error) = &result {
                    consumer.queue.lock().unwrap().failure = Some(error.to_string());
                }
                result
            })?;
        Ok(Self {
            clock,
            shared,
            worker: Some(worker),
            sequence: 0,
        })
    }

    /// Model a stalled disk without racing the consumer or sleeping.
    #[cfg(test)]
    pub(super) fn stall_until_close(&mut self, capacity: usize) {
        self.shared.queue.lock().unwrap().stalled_capacity = Some(capacity);
    }

    pub(super) fn check(&self) -> io::Result<()> {
        if self.worker.as_ref().is_some_and(JoinHandle::is_finished) {
            return Err(io::Error::other(
                self.shared
                    .queue
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .failure
                    .clone()
                    .unwrap_or_else(|| "bus writer exited unexpectedly".into()),
            ));
        }
        Ok(())
    }

    pub(super) fn push(&mut self, data: Vec<u8>, received_fds: u32) -> io::Result<()> {
        let at = (self.clock)();
        let clock = clock_gettime(ClockId::Monotonic);
        let monotonic_ns =
            u64::try_from(i128::from(clock.tv_sec) * 1_000_000_000 + i128::from(clock.tv_nsec))
                .map_err(io::Error::other)?;
        self.check()?;
        self.sequence = self
            .sequence
            .checked_add(1)
            .ok_or_else(|| io::Error::other("bus sequence exhausted"))?;
        let received = Received {
            sequence: self.sequence,
            at,
            data,
            options: Packet {
                monotonic_ns,
                received_fds,
            },
            queued: Instant::now(),
        };
        self.shared
            .queue
            .lock()
            .unwrap()
            .push(received, PACKETS, BYTES);
        self.shared.ready.notify_one();
        Ok(())
    }

    fn stop(&mut self) -> io::Result<u64> {
        let Some(worker) = self.worker.take() else {
            return Ok(0);
        };
        self.shared
            .queue
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .stopped = true;
        self.shared.ready.notify_one();
        worker.join().map_err(|panic| {
            let reason = panic
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
                .unwrap_or("non-string panic");
            io::Error::other(format!("bus writer panicked: {reason}"))
        })?
    }

    pub(super) fn close(mut self) -> io::Result<u64> {
        self.stop()
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        if let Err(error) = self.stop() {
            eprintln!("D-Bus capture: could not finish spool during drop: {error}");
        }
    }
}

#[cfg(test)]
mod tests;
