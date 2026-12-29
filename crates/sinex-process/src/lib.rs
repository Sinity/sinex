//! Process identity stays registered until its child has been reaped.
use rustix::process::{
    Pid, Signal, WaitId, WaitIdOptions, WaitOptions, kill_process_group, set_child_subreaper,
    waitid, waitpgid,
};
use std::io;
use std::os::unix::process::CommandExt;
use std::process::{ChildStdout, Command, ExitStatus};
use std::sync::{Arc, Mutex};
use std::time::Duration;

// Reaping releases a group ID. Keep owned spawns outside that final drain
// so another owned group cannot reuse it before cleanup finishes.
static SPAWN_REAP: Mutex<()> = Mutex::new(());

pub struct Child {
    child: std::process::Child,
    control: Arc<Control>,
    status: Option<ExitStatus>,
}

pub struct Control(Mutex<Option<Pid>>);

fn signal_group(pid: Pid, signal: Signal) -> io::Result<()> {
    match kill_process_group(pid, signal) {
        // A group can exit between observing its leader and sending the signal.
        Ok(()) | Err(rustix::io::Errno::SRCH) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

impl Control {
    pub fn interrupt(&self) {
        self.signal(Signal::INT);
    }

    pub fn kill(&self) {
        self.signal(Signal::KILL);
    }

    fn signal(&self, signal: Signal) {
        if let Some(pid) = *self.0.lock().unwrap_or_else(|e| e.into_inner())
            && let Err(error) = signal_group(pid, signal)
        {
            eprintln!("failed to signal capture process group: {error}");
        }
    }

    pub fn running(&self) -> bool {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).is_some()
    }
}

impl Child {
    pub fn spawn(command: &mut Command) -> io::Result<Self> {
        let _spawning: std::sync::MutexGuard<'_, ()> =
            SPAWN_REAP.lock().unwrap_or_else(|e| e.into_inner());
        // A nonzero value enables Linux's process-wide child-subreaper flag.
        set_child_subreaper(Some(Pid::INIT))?;
        let child = command.process_group(0).spawn()?;
        let pid = Pid::from_raw(child.id() as i32).expect("a child has a positive PID");
        Ok(Self {
            child,
            control: Arc::new(Control(Mutex::new(Some(pid)))),
            status: None,
        })
    }

    pub fn control(&self) -> Arc<Control> {
        self.control.clone()
    }

    pub fn stdin(&mut self) -> Option<std::process::ChildStdin> {
        self.child.stdin.take()
    }

    pub fn stdout(&mut self) -> Option<ChildStdout> {
        self.child.stdout.take()
    }

    pub fn interrupt(&self) {
        self.control.interrupt();
    }

    pub fn wait(&mut self) -> io::Result<ExitStatus> {
        if let Some(status) = self.status {
            return Ok(status);
        }
        loop {
            let mut registered = self.control.0.lock().unwrap_or_else(|e| e.into_inner());
            let pid = registered.expect("unreaped child stays registered");
            // Observe exit without reaping: the leader still holds its PID
            // while we stop descendants and remove the group registration.
            match waitid(
                WaitId::Pid(pid),
                WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT,
            ) {
                Ok(Some(_)) => {
                    let _reaping: std::sync::MutexGuard<'_, ()> =
                        SPAWN_REAP.lock().unwrap_or_else(|e| e.into_inner());
                    signal_group(pid, Signal::KILL)?;
                    let status = self.child.wait()?;
                    reap_group(pid)?;
                    *registered = None;
                    self.status = Some(status);
                    return Ok(status);
                }
                Ok(None) => {}
                Err(error) if error == rustix::io::Errno::INTR => continue,
                Err(error) => return Err(error.into()),
            }
            drop(registered);
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Child {
    fn drop(&mut self) {
        let mut pid = self.control.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(process) = *pid {
            let _reaping: std::sync::MutexGuard<'_, ()> =
                SPAWN_REAP.lock().unwrap_or_else(|e| e.into_inner());
            // Drop cannot return errors. Attempt both waits even if signalling fails.
            for result in [
                signal_group(process, Signal::KILL),
                self.child.wait().map(|_| ()),
                reap_group(process),
            ] {
                if let Err(error) = result {
                    eprintln!("failed to clean up capture process group: {error}");
                }
            }
            *pid = None;
        }
    }
}

fn reap_group(group: Pid) -> io::Result<()> {
    loop {
        match waitpgid(group, WaitOptions::empty()) {
            Ok(Some(_)) => {}
            Ok(None) => {}
            Err(error) if error == rustix::io::Errno::INTR => {}
            Err(error) if error == rustix::io::Errno::CHILD => return Ok(()),
            Err(error) => return Err(error.into()),
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
