//! The outlets a dispatched delivery uses: desktop notifications through the
//! shared deliverer, and value targets and action commands named in
//! deployment configuration. Each attempt is recorded unknown before it runs.
use super::*;
use crate::{Error, Result};
use ::signals::AttemptResult;
use ::signals::notifications::Notice;
use delivery::{Deliverer, NotificationRequest, NotificationUpdate};
use std::time::Duration;
use ureq::unversioned::transport::{ConnectionDetails, Connector, DefaultConnector, Transport};

/// Start the host's one desktop deliverer with its persisted state. Committed
/// notices reach it through the returned channel; every state change comes
/// back as an update the caller persists before the deliverer continues.
pub(super) async fn notifications(
    api: &Api,
    config: &Config,
) -> Result<(
    mpsc::UnboundedSender<NotificationRequest>,
    mpsc::UnboundedReceiver<NotificationUpdate>,
    tokio::task::JoinHandle<Result<()>>,
)> {
    let mut conn = api.reads.acquire().await?;
    let state = sinex_store::signals::load(&mut conn, &api.host)
        .await?
        .map_or_else(Default::default, |saved| saved.checkpoint.notifications);
    let notifications = config.notifications.as_ref();
    let connection = match notifications.map(|notifications| &notifications.bus_address) {
        Some(Some(address)) => zbus::connection::Builder::address(address.as_str())?
            .build()
            .await
            .ok(),
        Some(None) => zbus::Connection::session().await.ok(),
        None => None,
    };
    let configuration = config.outlets.notifications();
    let deliverer = Deliverer::new(connection, configuration, state);
    let (requests, receive) = mpsc::unbounded_channel();
    let (updates, changed) = mpsc::unbounded_channel();
    let worker = tokio::spawn(async move {
        delivery::run(deliverer, receive, updates)
            .await
            .map_err(Error::from)
    });
    Ok((requests, changed, worker))
}

/// The desktop notice for one delivery the decision function decided to show
/// or send away.
/// What a delivery is about: its first matched row's reference, else its
/// rule's citation.
pub(super) fn reference(delivery: &::signals::Delivery) -> String {
    delivery
        .fired
        .basis
        .first()
        .map(|row| row.reference.clone())
        .filter(|reference| !reference.is_empty())
        .unwrap_or_else(|| evaluate::rule_reference(&delivery.fired.rule_name))
}

pub(super) fn notice(delivery: &::signals::Delivery, showing: u32) -> Notice {
    let fired = &delivery.fired;
    let reference = reference(delivery);
    let what = match (&fired.change, fired.value) {
        (Some(change), _) => format!("{} joined, {} left", change.joined.len(), change.left.len()),
        (None, Some(value)) => format!("{value}"),
        (None, None) if fired.basis.len() == 1 => "new match".into(),
        (None, None) => format!("{} matches", fired.basis.len()),
    };
    Notice {
        delivery_id: fired.id.clone(),
        product: fired.trigger.rule.product.clone(),
        icon: "dialog-information".into(),
        desktop_entry: None,
        rule: fired.rule_name.clone(),
        occurrence: fired.trigger.occurrence.id.clone(),
        summary: format!("{} · {what}", fired.rule_name),
        body: delivery.why(),
        lines: Vec::new(),
        command_hint: format!("sinexctl {reference} read"),
        reference,
        current: fired.current,
        transient: false,
        critical: fired.shipped.urgency == ::signals::Urgency::Critical,
        outlets: ::signals::notifications::Outlets::of(&delivery.decision),
        actions: Vec::new(),
        showing,
    }
}

/// Run one value or action outlet. A failure before anything could have been
/// sent, or the target's own refusal (a non-zero exit, a non-success status),
/// is `not_sent`; a failure without the target's answer after it may have
/// acted is `unknown`.
pub(super) async fn effect(config: &Config, pending: &Pending) -> AttemptResult {
    match pending {
        Pending::Action { command, reference } => config.outlets.action(command, reference).await,
        Pending::Value { target, delivery } => match serde_json::to_vec(delivery) {
            Ok(bytes) => {
                config
                    .outlets
                    .value(target, bytes, |url, bytes, deadline| async move {
                        http_value(&url, bytes, deadline).await
                    })
                    .await
            }
            Err(error) => {
                eprintln!("cannot encode signal value: {error}");
                AttemptResult::NotSent("value_encode".into())
            }
        },
        Pending::Notice { .. } | Pending::Clear => {
            AttemptResult::NotSent("not_an_effect_outlet".into())
        }
    }
}

#[derive(Debug)]
struct ValueConnector(DefaultConnector);

impl Connector for ValueConnector {
    type Out = Box<dyn Transport>;

    fn connect(
        &self,
        details: &ConnectionDetails<'_>,
        chained: Option<()>,
    ) -> std::result::Result<Option<Self::Out>, ureq::Error> {
        // These failures precede the HTTP request; later I/O failures remain uncertain.
        self.0
            .connect(details, chained)
            .map_err(|error| match error {
                ureq::Error::Io(_) | ureq::Error::Rustls(_) => ureq::Error::ConnectionFailed,
                other => other,
            })
    }
}

async fn http_value(url: &str, bytes: Vec<u8>, deadline: Duration) -> AttemptResult {
    let url = url.to_owned();
    tokio::task::spawn_blocking(move || {
        let config = ureq::Agent::config_builder()
            .max_redirects(0)
            .proxy(None)
            .http_status_as_error(false)
            .timeout_global(Some(deadline))
            .build();
        let agent = ureq::Agent::with_parts(
            config,
            ValueConnector(DefaultConnector::default()),
            ureq::unversioned::resolver::DefaultResolver::default(),
        );
        match agent
            .post(&url)
            .header("content-type", "application/json")
            .send(&bytes[..])
        {
            Ok(response) if response.status().is_success() => AttemptResult::Delivered,
            Ok(_) => AttemptResult::NotSent("value_http_status".into()),
            Err(
                ureq::Error::ConnectionFailed
                | ureq::Error::HostNotFound
                | ureq::Error::BadUri(_)
                | ureq::Error::Tls(_),
            ) => AttemptResult::NotSent("value_http_connect".into()),
            Err(_) => AttemptResult::Unknown,
        }
    })
    .await
    .unwrap_or(AttemptResult::Unknown)
}

#[cfg(test)]
mod tests;
