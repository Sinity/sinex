use super::*;
use crate::Result;

struct SlowReader {
    entered: Option<tokio::sync::oneshot::Sender<()>>,
    release: std::sync::mpsc::Receiver<()>,
}

impl Reader for SlowReader {
    fn poll(
        &mut self,
        _clock: sinex_source_core::Clock,
        _: &Value,
    ) -> Result<drivers::Acquired, drivers::DriverError> {
        self.entered.take().unwrap().send(()).unwrap();
        self.release
            .recv_timeout(std::time::Duration::from_secs(5))
            .map_err(|error| {
                drivers::DriverError::Read(format!(
                    "runtime did not progress during the poll: {error}"
                ))
            })?;
        Err(drivers::DriverError::Read("synthetic poll finished".into()))
    }
}

#[tokio::test(flavor = "current_thread")]
async fn synchronous_poll_does_not_stop_other_runtime_tasks() {
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, resume) = std::sync::mpsc::channel();
    let reader = PolledReader::new(Box::new(SlowReader {
        entered: Some(entered),
        release: resume,
    }));
    let unrelated = async {
        waiting.await.unwrap();
        release.send(()).unwrap();
    };
    let (result, ()) = tokio::join!(
        reader.acquire(Value::Null, crate::writer::Priority::Bulk),
        unrelated
    );
    assert!(
        result
            .err()
            .unwrap()
            .to_string()
            .contains("synthetic poll finished")
    );
}

struct PanickingReader;

impl Reader for PanickingReader {
    fn poll(
        &mut self,
        _clock: sinex_source_core::Clock,
        _: &Value,
    ) -> Result<drivers::Acquired, drivers::DriverError> {
        panic!("synthetic reader panic");
    }
}

#[tokio::test]
async fn a_panic_in_poll_fails_this_binding_on_later_rounds_without_panicking() {
    let mut reader = PolledReader::new(Box::new(PanickingReader));
    for round in 0..2 {
        let error = reader
            .acquire(Value::Null, crate::writer::Priority::Bulk)
            .await
            .err()
            .unwrap_or_else(|| panic!("round {round} succeeded"));
        if round == 1 {
            assert!(error.to_string().contains(STOPPED), "{error}");
        }
        // What the binding runner asks between rounds.
        assert!(reader.append_file_facts().is_none());
        assert!(reader.spool().is_none());
        assert!(!reader.looked());
        assert!(!reader.has_more());
        let Err(error) = reader
            .as_mut()
            .poll(sinex_model::Timestamp::now, &Value::Null)
        else {
            panic!("a poisoned reader polled");
        };
        assert!(error.to_string().contains(STOPPED), "{error}");
    }
}
