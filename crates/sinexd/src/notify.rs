//! Readiness and startup phase for the service manager (`sd_notify`). The
//! socket comes from `NOTIFY_SOCKET`, which main reads; without one, as in
//! tests and when run by hand, nothing is sent.
use std::os::unix::net::{SocketAddr, UnixDatagram};
use std::path::PathBuf;

/// Where the service manager listens: a path, or an abstract name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Notify {
    Path(PathBuf),
    Abstract(Vec<u8>),
}

impl Notify {
    /// `NOTIFY_SOCKET`'s value: `@name` is an abstract socket.
    pub(crate) fn parse(value: &std::ffi::OsStr) -> Option<Self> {
        use std::os::unix::ffi::OsStrExt;
        let bytes = value.as_bytes();
        match bytes.first()? {
            b'@' => Some(Self::Abstract(bytes[1..].to_vec())),
            b'/' => Some(Self::Path(PathBuf::from(value))),
            _ => None,
        }
    }

    /// Send one notification. A failure is reported, not fatal: the service
    /// manager then times the start out, which says more than a crash would.
    pub(crate) fn send(&self, state: &str) {
        if let Err(error) = self.try_send(state) {
            eprintln!("sinexd: service manager notification {state:?}: {error}");
        }
    }

    fn try_send(&self, state: &str) -> std::io::Result<()> {
        let socket = UnixDatagram::unbound()?;
        let address = match self {
            Self::Path(path) => SocketAddr::from_pathname(path)?,
            Self::Abstract(name) => {
                use std::os::linux::net::SocketAddrExt;
                SocketAddr::from_abstract_name(name)?
            }
        };
        socket.send_to_addr(state.as_bytes(), &address)?;
        Ok(())
    }
}

/// Report a startup phase, shown by `systemctl status`.
pub(crate) fn phase(notify: Option<&Notify>, phase: &str) {
    if let Some(notify) = notify {
        notify.send(&format!("STATUS={phase}"));
    }
}

/// Report that the API accepts requests.
pub(crate) fn ready(notify: Option<&Notify>) {
    if let Some(notify) = notify {
        notify.send("READY=1\nSTATUS=serving");
    }
}

#[cfg(test)]
mod tests;
