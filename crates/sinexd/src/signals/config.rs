//! Deployment-owned outlets and host attention settings.
use crate::{Error, Result};
use delivery::outlets::{Loopback, OutletSettings, Outlets};
use serde::{Deserialize, Deserializer};

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Config {
    pub interrupt_budget_per_hour: usize,
    pub quiet_hours: Option<::signals::QuietHours>,
    pub notifications: Option<Notifications>,
    #[serde(deserialize_with = "outlets")]
    pub outlets: Outlets,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Notifications {
    /// An absent address uses the host session bus.
    pub bus_address: Option<String>,
}

fn outlets<'de, D: Deserializer<'de>>(input: D) -> std::result::Result<Outlets, D::Error> {
    Outlets::new(
        OutletSettings::deserialize(input)?,
        &["claude", "codex"],
        Loopback::Allowed,
    )
    .map_err(serde::de::Error::custom)
}

impl Config {
    pub(crate) fn configuration(&self) -> ::signals::Configuration {
        self.outlets.configuration()
    }
    pub(crate) fn host_settings(&self) -> ::signals::HostSettings {
        ::signals::HostSettings {
            product: super::PRODUCT.into(),
            quiet_hours: self.quiet_hours,
            away_command: self.outlets.notifications().away_command.is_some(),
            deep_work_deferral: ::signals::DeepWorkDeferral::default(),
        }
    }
    pub(super) fn host_policy(&self) -> ::signals::HostPolicy {
        ::signals::HostPolicy::new(
            self.host_settings(),
            ::signals::InterruptBudget {
                per_hour: self.interrupt_budget_per_hour,
                charged: vec![],
            },
        )
    }
    pub(crate) fn validate(&self) -> Result<()> {
        if self
            .quiet_hours
            .is_some_and(|hours| hours.from >= 1440 || hours.to >= 1440)
        {
            return Err(Error::bad_request("quiet hours must be civil minutes"));
        }
        if self.notifications.is_none()
            && (self.outlets.notifications().away_command.is_some()
                || self.outlets.notifications().open_command.is_some())
        {
            return Err(Error::bad_request(
                "away and open commands require notifications",
            ));
        }
        Ok(())
    }
}
