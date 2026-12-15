use super::*;

#[test]
fn notifications_reach_a_path_socket() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("notify");
    let listener = UnixDatagram::bind(&path).unwrap();
    let notify = Notify::parse(path.as_os_str()).unwrap();
    phase(Some(&notify), "claiming the writer");
    ready(Some(&notify));
    let mut buffer = [0u8; 256];
    let n = listener.recv(&mut buffer).unwrap();
    assert_eq!(&buffer[..n], b"STATUS=claiming the writer");
    let n = listener.recv(&mut buffer).unwrap();
    assert_eq!(&buffer[..n], b"READY=1\nSTATUS=serving");
}

#[test]
fn notifications_reach_an_abstract_socket() {
    use std::os::linux::net::SocketAddrExt;
    let name = format!("sinexd-notify-test-{}", std::process::id());
    let listener =
        UnixDatagram::bind_addr(&SocketAddr::from_abstract_name(name.as_bytes()).unwrap()).unwrap();
    let notify = Notify::parse(std::ffi::OsStr::new(&format!("@{name}"))).unwrap();
    assert_eq!(notify, Notify::Abstract(name.into_bytes()));
    ready(Some(&notify));
    let mut buffer = [0u8; 64];
    let n = listener.recv(&mut buffer).unwrap();
    assert_eq!(&buffer[..n], b"READY=1\nSTATUS=serving");
}

#[test]
fn an_unusable_value_is_no_socket() {
    assert_eq!(Notify::parse(std::ffi::OsStr::new("")), None);
    assert_eq!(Notify::parse(std::ffi::OsStr::new("relative")), None);
}
