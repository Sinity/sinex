//! A producer on the daemon's host: it spools frame bytes where the daemon
//! reads them, publishes frames on its ingress subject through JetStream and
//! reads the daemon's recorded acknowledgments.
use super::daemon::Daemon;
use futures::StreamExt;
use serde_json::{Value, json};
use sinex_model::{InputRef, MaterialId, RecordLocation};
use sinex_protocol::{Acknowledgment, Ingress, MaterialFrame, ProducerEvent};
use std::path::PathBuf;
use std::time::Duration;

/// Replies take this long only when the daemon stopped answering.
const HANG: Duration = Duration::from_secs(60);

pub(crate) fn source(producer: &str) -> sinex_model::SourceRef {
    sinex_model::SourceRef {
        name: producer.into(),
        version: 1,
    }
}

/// A write grant for `producer` declaring `command.imported` under a source
/// of its own name, on the fixture's host.
pub(crate) fn grant(producer: &str) -> Value {
    use sinex_model::EventPayload;
    let kind = sinex_model::event_types::CommandImported::declaration().clone();
    let declaration = sinex_model::SourceDeclaration {
        source: source(producer),
        family: producer.into(),
        kinds: vec![kind],
    };
    json!({
        "kind_prefixes": [],
        "classes": [],
        "write": {
            "family": producer,
            "host": "fixture",
            "source_prefixes": [producer],
            "source_declarations": [declaration],
            "kind_prefixes": ["command", producer, "not"],
            "classes": ["open", "guarded"],
        }
    })
}

/// A `command.imported` reading of the record at `record_offset`.
pub(crate) fn imported(material: MaterialId, record_offset: u64, command: &str) -> ProducerEvent {
    ProducerEvent {
        kind: sinex_model::KindRef {
            name: "command.imported".into(),
            version: 2,
        },
        payload: json!({
            "command": command,
            "hostname": "laptop",
            "started_at": "2026-10-18T12:00:00Z",
            "header_elapsed": 0,
            // Distinct per place, so the records stay distinct.
            "n": record_offset
        }),
        location: Some(RecordLocation {
            material,
            record_offset,
        }),
        output_index: 0,
        parents: vec![],
        reading_order: Some(0),
        class: sinex_model::Class::Open,
    }
}

pub(crate) struct Producer {
    name: String,
    client: async_nats::Client,
    subjects: sinex_protocol::Subjects,
    store: PathBuf,
}

impl Producer {
    pub(crate) async fn connect(daemon: &Daemon, name: &str) -> Self {
        Self {
            name: name.into(),
            client: async_nats::connect(daemon.nats.url()).await.unwrap(),
            subjects: sinex_protocol::Subjects::new(daemon.nats.prefix().to_owned()),
            store: daemon.store(),
        }
    }

    /// A material frame offering `bytes` from a synthetic history file.
    pub(crate) fn material(&self, frame: &str, bytes: &[u8]) -> (MaterialId, Ingress) {
        let blob = format!("blake3:{}", blake3::hash(bytes).to_hex());
        sinex_transport::frame_bytes::write(
            &self.store,
            &self.name,
            frame,
            &blob,
            bytes.len() as u64,
            bytes,
        )
        .unwrap();
        let id = MaterialId::new();
        (
            id,
            Ingress::Material {
                frame: frame.into(),
                material: Box::new(MaterialFrame {
                    source: source(&self.name),
                    id,
                    input: InputRef {
                        kind: "file".into(),
                        locator: "/home/op/.zsh_history".into(),
                        host: "laptop".into(),
                    },
                    blob,
                    length: bytes.len() as u64,
                    chunks: Vec::new(),
                    parser: sinex_sources::sources::zsh::SPEC.parser.into(),
                    parser_version: sinex_sources::sources::zsh::SPEC.parser_version,
                    part_index: 0,
                    previous_part: None,
                    manifest: sinex_model::Manifest::from_json(json!({"media_type": "text/plain"})),
                }),
            },
        )
    }

    /// An events frame from this producer's source.
    pub(crate) fn events(&self, frame: &str, events: Vec<ProducerEvent>) -> Ingress {
        Ingress::Events {
            source: Some(source(&self.name)),
            frame: frame.into(),
            events,
            failures: vec![],
        }
    }

    /// Exercise the same integrity-checked transport as production producers.
    pub(crate) async fn send(&self, frame: &Ingress) -> Acknowledgment {
        let mut hints = self
            .client
            .subscribe(self.subjects.ack(&self.name))
            .await
            .unwrap();
        self.client.flush().await.unwrap();
        sinex_transport::producer::submit_frame(
            &self.client,
            &self.subjects,
            &self.name,
            &mut hints,
            frame,
            HANG,
        )
        .await
        .unwrap()
    }

    /// Send malformed bytes or force redelivery without broker deduplication.
    /// These offers cannot go through the typed producer's normal submit path.
    pub(crate) async fn send_raw(&self, body: Vec<u8>) -> Acknowledgment {
        let mut hints = self
            .client
            .subscribe(self.subjects.ack(&self.name))
            .await
            .unwrap();
        self.client.flush().await.unwrap();
        async_nats::jetstream::new(self.client.clone())
            .publish(self.subjects.ingress(&self.name), body.into())
            .await
            .unwrap()
            .await
            .unwrap();
        let message = tokio::time::timeout(HANG, hints.next())
            .await
            .expect("an acknowledgment hint")
            .unwrap();
        let hint: sinex_protocol::AckHint = serde_json::from_slice(&message.payload).unwrap();
        let mut recorded = sinex_transport::producer::recorded(
            &self.client,
            &self.subjects,
            &self.name,
            &[],
            &[hint.number],
            HANG,
        )
        .await
        .unwrap();
        assert_eq!(recorded.len(), 1);
        recorded.pop().unwrap()
    }

    pub(crate) async fn recorded(&self, frames: &[&str]) -> Vec<Acknowledgment> {
        let frames: Vec<_> = frames.iter().map(|name| (*name).to_owned()).collect();
        sinex_transport::producer::recorded(
            &self.client,
            &self.subjects,
            &self.name,
            &frames,
            &[],
            HANG,
        )
        .await
        .unwrap()
    }
}
