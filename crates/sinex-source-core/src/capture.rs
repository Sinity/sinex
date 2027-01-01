//! One capture lifetime: interruptible waits and its owned child processes.
use std::io;
use std::process::Command;
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

pub use sinex_process::Child;
use sinex_process::Control;

pub struct CaptureStop {
    state: Arc<CaptureStatus>,
    deadline: Option<JoinHandle<()>>,
}

struct CaptureStatus {
    clock: crate::Clock,
    inner: Mutex<Inner>,
    changed: Condvar,
}

#[derive(Default)]
struct Inner {
    stopped: bool,
    stopped_at: Option<sinex_model::Timestamp>,
    children: Vec<Weak<Control>>,
    /// Sockets of running capture attempts, by registration number.
    readers: Vec<(u64, std::os::unix::net::UnixStream)>,
    next_reader: u64,
}

/// One capture attempt's socket, registered to be woken by stop. Dropping it
/// closes the registered descriptor, so a capture that reconnects for the
/// lifetime of its service holds one descriptor per live connection.
#[must_use = "the reader is woken by stop only while this is held"]
pub struct WokenReader {
    state: Weak<CaptureStatus>,
    reader: u64,
}

impl Drop for WokenReader {
    fn drop(&mut self) {
        if let Some(state) = self.state.upgrade() {
            state
                .inner
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .readers
                .retain(|(reader, _)| *reader != self.reader);
        }
    }
}

impl CaptureStop {
    pub fn new(clock: crate::Clock, duration: Option<Duration>) -> Self {
        let state = Arc::new(CaptureStatus {
            clock,
            inner: Mutex::new(Inner::default()),
            changed: Condvar::new(),
        });
        let deadline = duration.map(|duration| {
            let state = state.clone();
            std::thread::spawn(move || {
                if !state.wait(duration) {
                    state.stop();
                }
            })
        });
        Self { state, deadline }
    }

    /// The same clock records received bytes and the end of their coverage.
    pub fn clock(&self) -> crate::Clock {
        self.state.clock
    }

    pub fn now(&self) -> sinex_model::Timestamp {
        (self.state.clock)()
    }

    pub fn stopped(&self) -> bool {
        self.state
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .stopped
    }

    /// When the stop was asked for: captures may miss what came after.
    pub fn stopped_at(&self) -> Option<sinex_model::Timestamp> {
        self.state
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .stopped_at
    }

    /// Returns true when stopped, false when the interval elapses.
    pub fn wait(&self, duration: Duration) -> bool {
        self.state.wait(duration)
    }

    pub fn stop(&self) {
        self.state.stop();
    }

    /// Spawn in a separate process group. Stop interrupts the whole group;
    /// dropping the returned child kills and reaps it on errors and unwinding.
    /// Returns None once capture has stopped.
    pub fn spawn(&self, command: &mut Command) -> io::Result<Option<Child>> {
        let mut inner = self.state.inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner.stopped {
            return Ok(None);
        }
        let child = Child::spawn(command)?;
        inner.children.retain(|child| child.strong_count() > 0);
        inner.children.push(Arc::downgrade(&child.control()));
        Ok(Some(child))
    }

    pub fn status(&self, command: &mut Command) -> io::Result<Option<std::process::ExitStatus>> {
        match self.spawn(command)? {
            Some(mut child) => child.wait().map(Some),
            None => Ok(None),
        }
    }

    /// Read a short command's stdout while keeping it in the capture lifetime.
    pub fn output(&self, command: &mut Command) -> io::Result<Option<Vec<u8>>> {
        use std::io::Read;
        command
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null());
        let Some(mut child) = self.spawn(command)? else {
            return Ok(None);
        };
        let mut bytes = Vec::new();
        child
            .stdout()
            .expect("piped stdout")
            .read_to_end(&mut bytes)?;
        Ok(child.wait()?.success().then_some(bytes))
    }

    /// Wake a blocked socket reader when capture stops, keeping queued bytes.
    /// The registration lasts as long as the returned value: hold it for the
    /// capture attempt that reads the socket.
    pub fn shutdown_on_stop(
        &self,
        reader: &std::os::unix::net::UnixStream,
    ) -> io::Result<WokenReader> {
        let mut inner = self.state.inner.lock().unwrap_or_else(|e| e.into_inner());
        let registration = inner.next_reader;
        if inner.stopped {
            reader.shutdown(std::net::Shutdown::Read)?;
        } else {
            let clone = reader.try_clone()?;
            inner.next_reader += 1;
            inner.readers.push((registration, clone));
        }
        Ok(WokenReader {
            state: Arc::downgrade(&self.state),
            reader: registration,
        })
    }

    /// How many capture sockets are registered to be woken by stop.
    pub fn woken_readers(&self) -> usize {
        self.state
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .readers
            .len()
    }
}

impl Drop for CaptureStop {
    fn drop(&mut self) {
        self.stop();
        if let Some(deadline) = self.deadline.take()
            && deadline.join().is_err()
        {
            eprintln!("capture deadline thread panicked");
        }
    }
}

impl CaptureStatus {
    fn wait(&self, duration: Duration) -> bool {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let (inner, _) = self
            .changed
            .wait_timeout_while(inner, duration, |inner| !inner.stopped)
            .unwrap_or_else(|e| e.into_inner());
        inner.stopped
    }

    fn stop(&self) {
        let (children, readers) = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.stopped {
                return;
            }
            inner.stopped = true;
            inner.stopped_at = Some((self.clock)());
            self.changed.notify_all();
            (
                inner
                    .children
                    .iter()
                    .filter_map(Weak::upgrade)
                    .collect::<Vec<_>>(),
                std::mem::take(&mut inner.readers),
            )
        };
        for (_, reader) in readers {
            if let Err(e) = reader.shutdown(std::net::Shutdown::Read)
                && e.kind() != std::io::ErrorKind::NotConnected
            {
                eprintln!("could not stop capture reader: {e}");
            }
        }
        for child in &children {
            child.interrupt();
        }
        let until = Instant::now() + Duration::from_millis(250);
        while children.iter().any(|child| child.running()) && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(10));
        }
        for child in children {
            child.kill();
        }
    }
}

/// Wait for the normal service-stop signals in either outside producer.
pub fn shutdown_signal() -> io::Result<impl std::future::Future<Output = ()> + Send> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => {},
            _ = terminate.recv() => {},
        }
    })
}

#[cfg(test)]
mod tests;
