//! Startup progress for whoever started the daemon, in the service manager's
//! notification protocol: each step as `STATUS=<phase>`, then `READY=1` once
//! the API serves and the producer subscriptions answer. A daemon that stops
//! starting leaves its last phase as the reason it is not ready.
use std::os::unix::net::UnixDatagram;
use std::path::PathBuf;

#[derive(Clone, Default)]
pub(crate) struct Readiness {
    socket: Option<std::sync::Arc<(UnixDatagram, std::os::unix::net::SocketAddr)>>,
}

impl Readiness {
    /// Notifications to `socket` (`NOTIFY_SOCKET`; a leading `@` names an
    /// abstract address), or none.
    pub(crate) fn to(socket: Option<PathBuf>) -> std::io::Result<Self> {
        let Some(socket) = socket else {
            return Ok(Self::default());
        };
        let address = match socket.to_str().and_then(|text| text.strip_prefix('@')) {
            Some(name) => {
                use std::os::linux::net::SocketAddrExt;
                std::os::unix::net::SocketAddr::from_abstract_name(name)?
            }
            None => std::os::unix::net::SocketAddr::from_pathname(&socket)?,
        };
        Ok(Self {
            socket: Some(std::sync::Arc::new((UnixDatagram::unbound()?, address))),
        })
    }

    pub(crate) fn phase(&self, phase: &str) {
        self.send(&format!("STATUS={phase}"));
    }

    pub(crate) fn ready(&self) {
        self.send("READY=1\nSTATUS=serving");
    }

    // Progress is advisory: a listener that went away does not stop startup.
    fn send(&self, message: &str) {
        if let Some(socket) = &self.socket {
            let _ = socket.0.send_to_addr(message.as_bytes(), &socket.1);
        }
    }
}
