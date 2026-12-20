//! A wait owns no writer turn. Each observation uses a fresh, authorized
//! snapshot and releases the connection before sleeping.
use super::{Api, Caller, Error, Result};
use ::signals::{
    ActiveRule, Author, DayCalendar, Duration, Evaluation, Occurrence, Origin, Row, Rule,
    RuleVersion, Wait, WaitEnd, WaitUntil,
};
use sinex_protocol::rows::Read;
use sqlx::Connection;

fn duration(text: &str) -> Result<Duration> {
    query_language::time::duration_ms(text)
        .filter(|n| *n >= 0)
        .map(Duration)
        .ok_or_else(|| Error::bad_request(format!("invalid wait duration: {text}")))
}

impl Api {
    pub(super) async fn wait_for_query(
        &self,
        caller: &Caller,
        text: &str,
        timeout: &str,
        read: &Read,
    ) -> Result<WaitEnd> {
        let (mut commits, mut models) = self
            .changes
            .clone()
            .ok_or_else(|| Error::not_configured("wait needs live query notifications"))?;
        let mut stop = self.stop.clone();
        let context = self.context();
        let start = context.now.as_millisecond();
        let calendar = DayCalendar::new(context.clock()?.day);
        let version = RuleVersion {
            product: "sinex".into(),
            id: "wait".into(),
            revision: 1,
        };
        let rule = ActiveRule {
            version: version.clone(),
            author: Author::Operator,
            via: "read".into(),
            live: true,
            shipped: Default::default(),
            rule: Rule {
                name: "wait".into(),
                query: text.into(),
                fires: Default::default(),
                duration: read
                    .hold
                    .as_deref()
                    .map(duration)
                    .transpose()?
                    .unwrap_or_default(),
                min_change: 1,
                deliver: Default::default(),
                target: None,
                command: None,
                interrupt: false,
                quiet_hours: None,
                rate_limit: None,
                scope: None,
                to: vec![],
                enabled: true,
            },
        };
        let until = if read.until_empty {
            WaitUntil::Empty
        } else {
            WaitUntil::Rows
        };
        let mut wait = Wait::new(rule, until, start, duration(timeout)?, &calendar)?;
        let mut starts = std::collections::BTreeMap::new();
        let elapsed = tokio::time::Instant::now();
        let now = || {
            start.saturating_add(i64::try_from(elapsed.elapsed().as_millis()).unwrap_or(i64::MAX))
        };
        let needs_unlock = caller.grants.split(',').any(|grant| grant == "sealed");
        loop {
            if *stop.borrow() {
                return Err(Error::internal("daemon stopping during wait"));
            }
            commits.borrow_and_update();
            models.borrow_and_update();
            if needs_unlock
                && self.caller(sinex_protocol::Access::Operator).await.grants != caller.grants
            {
                return Err(Error::refused("the unlock expired while waiting"));
            }
            let answer = {
                let mut conn = self.acquire(caller).await?;
                sinex_store::query::initialize_calendar(&mut conn).await?;
                let mut tx = conn.begin().await?;
                sinex_store::query::read_one_snapshot(&mut tx).await?;
                let position = sinex_store::query::current_seq(&mut tx).await?;
                let answer = sinex_store::query::signals::evaluate(
                    &mut tx,
                    text,
                    &self.context(),
                    position,
                    crate::signals::SOURCE,
                )
                .await?;
                tx.rollback().await?;
                answer
            };
            let at = now();
            let until_change = answer
                .next_change
                .map(|time| i64::try_from(time.unix_ns().div_euclid(1_000_000)))
                .transpose()?;
            let mut next = std::collections::BTreeMap::new();
            let rows = answer
                .rows
                .into_iter()
                .map(|row| {
                    let observed = starts.get(&row.identity).copied().unwrap_or(at);
                    next.insert(row.identity.clone(), observed);
                    let reference = row.reference.unwrap_or_else(|| row.identity.clone());
                    Row {
                        occurrence: Occurrence {
                            id: row.identity,
                            period: "native".into(),
                        },
                        reference,
                        observed,
                        start: None,
                        end: None,
                        origin: Origin::Source,
                        evidence: row.result,
                    }
                })
                .collect();
            if answer.incomplete.is_none() {
                starts = next;
            }
            wait.observe(Evaluation {
                rule: version.clone(),
                at,
                complete: answer.incomplete.is_none(),
                rows,
                value: None,
            })?;
            if let Some(end) = wait.advance(at, &calendar)? {
                if needs_unlock
                    && self.caller(sinex_protocol::Access::Operator).await.grants != caller.grants
                {
                    return Err(Error::refused("the unlock expired while waiting"));
                }
                return Ok(end);
            }
            let due = until_change.map_or(wait.next_due(), |change| change.min(wait.next_due()));
            let delay = std::time::Duration::from_millis(due.saturating_sub(now()).max(0) as u64);
            tokio::select! {
                changed=commits.changed()=>changed.map_err(|error|Error::internal(format!("commit notifications stopped: {error}")))?,
                changed=models.changed()=>changed.map_err(|error|Error::internal(format!("read model notifications stopped: {error}")))?,
                _=tokio::time::sleep(delay)=>{},
                _=stop.changed()=>return Err(Error::internal("daemon stopping during wait")),
            }
        }
    }
}
