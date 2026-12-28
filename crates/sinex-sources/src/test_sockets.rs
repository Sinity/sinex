//! Directories for the sockets tests bind.
use std::path::Path;

/// A directory whose sockets fit the 107 bytes a socket path may have. The
/// configured temporary directory can already be longer than that allows.
pub(crate) fn socket_dir() -> tempfile::TempDir {
    let shared_memory = Path::new("/dev/shm");
    let base = if shared_memory.is_dir() {
        shared_memory.to_path_buf()
    } else {
        std::env::temp_dir()
    };
    tempfile::Builder::new()
        .prefix("sx-sock-")
        .tempdir_in(base)
        .unwrap()
}
