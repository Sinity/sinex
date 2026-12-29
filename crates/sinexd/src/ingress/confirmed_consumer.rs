//! The daemon provisions one grant-filtered durable consumer per authenticated identity.
use super::*;
use crate::Error;
use sinex_protocol::{ConfirmedConsumer, ConfirmedConsumerReply, FetchRefusal, FetchRefusalKind};

impl Requests {
    pub(super) async fn confirmed_consumer(
        &self,
        producer: &str,
        request: &ConfirmedConsumer,
    ) -> ConfirmedConsumerReply {
        if request.after < 0 || request.cache.is_empty() {
            return ConfirmedConsumerReply::Refused(FetchRefusal {
                kind: FetchRefusalKind::Invalid,
                reason: "consumer needs a nonnegative position and an index cache identity".into(),
            });
        }
        let grant = match self.grants(producer) {
            Ok(grant) => grant,
            Err(refusal) => return ConfirmedConsumerReply::Refused(refusal),
        };
        let result: Result<_> = async {
            let (filters, scope) = grant.consumer_scope(producer, &self.subjects);
            let cache = blake3::hash(request.cache.as_bytes()).to_hex().to_string();
            let stream_name = self.subjects.confirmed_stream();
            let name = self.subjects.consumer_name(&scope);
            let js = jetstream::new(self.client.clone());
            let stream = js.get_stream(&stream_name).await?;
            let stream_start = crate::publisher::read_stream_start(&stream)?;
            let instance = crate::publisher::stream_instance(&stream);
            let mut conn = self.reads.acquire().await?;
            stream_start.validate(&mut conn).await?;
            let head = sinex_store::query::current_seq(&mut conn).await?;
            drop(conn);
            let snapshot_required = || ConfirmedConsumerReply::SnapshotRequired {
                origin: stream_start.position,
                position: head,
                scope: scope.clone(),
                stream_instance: instance.clone(),
            };
            if request.status_only {
                return Ok(ConfirmedConsumerReply::Provisioned {
                    position: head,
                    stream: stream_name,
                    stream_instance: None,
                    consumer: name,
                    scope,
                });
            }
            if request.after > head {
                return Ok(ConfirmedConsumerReply::Gap {
                    position: head,
                    scope,
                    reason: "requested position is past the commit history".into(),
                });
            }
            // A completion marker of this stream instance shows the consumer
            // followed this stream; an applied snapshot names where its read
            // stopped; a stream that starts at position zero can be read whole
            // until its first message has left. A named message that has left
            // answers that a snapshot is required.
            let start = if let Some(marker) = &request.completion {
                super::stream_messages::completion(
                    &stream,
                    marker,
                    request.after,
                    &self.subjects.confirmed_control(),
                )
                .await
            } else if let Some(start) = &request.start {
                if start.stream_instance != instance || request.after < stream_start.position {
                    return Ok(snapshot_required());
                }
                super::stream_messages::after_snapshot(&stream, &start.last).await
            } else if request.after == 0 && !stream_start.requires_snapshot {
                super::stream_messages::from_first(&stream)
            } else {
                return Ok(snapshot_required());
            };
            let start = match start {
                Ok(start) => start,
                Err(super::stream_messages::Refusal::Changed) => return Ok(snapshot_required()),
                Err(super::stream_messages::Refusal::Unavailable(error)) => return Err(error),
            };
            let _guard: tokio::sync::MutexGuard<'_, ()> = self.consumer_admin.lock().await;
            let config = consumer::pull::Config {
                durable_name: Some(name.clone()),
                filter_subjects: filters,
                ack_policy: consumer::AckPolicy::Explicit,
                deliver_policy: consumer::DeliverPolicy::ByStartSequence {
                    start_sequence: start,
                },
                ack_wait: Duration::from_secs(60),
                max_deliver: -1,
                metadata: std::collections::HashMap::from([
                    ("sinex_scope".into(), scope.clone()),
                    ("sinex_cache".into(), cache.clone()),
                ]),
                ..Default::default()
            };
            let current = match stream.consumer_info(&name).await {
                Ok(info) => Some(info),
                Err(error)
                    if error.kind() == jetstream::context::ConsumerInfoErrorKind::NotFound =>
                {
                    None
                }
                Err(error) => return Err(Error::nats(error)),
            };
            // Reoffer the completion marker itself. A seeded start sequence or a
            // previously acknowledged marker is not a delivery in this connection.
            if current.is_some() {
                stream.delete_consumer(&name).await?;
            }
            stream.create_consumer(config).await?;
            Ok(ConfirmedConsumerReply::Provisioned {
                position: head,
                stream_instance: Some(instance),
                stream: stream_name,
                consumer: name,
                scope,
            })
        }
        .await;
        result.unwrap_or_else(|error| {
            ConfirmedConsumerReply::Refused(FetchRefusal {
                kind: FetchRefusalKind::Unavailable,
                reason: error.to_string(),
            })
        })
    }
}
