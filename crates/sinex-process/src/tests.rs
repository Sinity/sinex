use super::*;
use std::io::{BufRead, BufReader};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::path::Path;

#[test]
fn cancellation_reaps_only_the_owned_group_even_after_a_failed_spawn() {
    for drop_child in [false, true] {
        let (reader, writer) = UnixStream::pair().unwrap();
        reader
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        // Background jobs of a non-interactive shell ignore INT. The leader
        // acknowledges it by exiting, leaving the sleeping worker to us.
        let mut child = Child::spawn(
            Command::new("sh")
                .args([
                    "-c",
                    r#"trap 'exit 23' INT
sleep 30 &
echo "$$ $!"
wait"#,
                ])
                .stdout(OwnedFd::from(writer)),
        )
        .unwrap();
        let control = child.control();
        let mut line = String::new();
        BufReader::new(reader).read_line(&mut line).unwrap();
        let (leader, worker) = line.trim().split_once(' ').unwrap();
        let leader = format!("/proc/{}", leader.parse::<u32>().unwrap());
        let worker = format!("/proc/{}", worker.parse::<u32>().unwrap());
        assert!(Path::new(&leader).exists() && Path::new(&worker).exists());
        assert!(matches!(
            Child::spawn(&mut Command::new("/dev/null/missing")),
            Err(error) if error.kind() == io::ErrorKind::NotADirectory
        ));
        assert!(control.running());

        // Leave an exit status ready for a misdirected wait(-1) to steal.
        let mut unrelated = Command::new("sh").args(["-c", "exit 19"]).spawn().unwrap();
        let pid = Pid::from_raw(unrelated.id() as i32).unwrap();
        waitid(
            WaitId::Pid(pid),
            WaitIdOptions::EXITED | WaitIdOptions::NOWAIT,
        )
        .unwrap();

        if drop_child {
            drop(child);
        } else {
            control.interrupt();
            let status = child.wait().unwrap();
            assert_eq!(status.code(), Some(23));
            assert_eq!(child.wait().unwrap(), status);
        }
        assert!(!control.running());
        assert!(!Path::new(&leader).exists());
        assert!(!Path::new(&worker).exists());
        assert_eq!(unrelated.wait().unwrap().code(), Some(19));
    }
}
