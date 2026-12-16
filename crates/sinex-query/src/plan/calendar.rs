//! SQL calendar labels have product-specific input spellings.
use super::*;

pub(super) fn time_fn_value(
    ctx: &Context,
    func: TimeFn,
    raw: &str,
    at: usize,
) -> Result<Value, QueryError> {
    let today = ctx.today();
    let date_word = |w: &str| -> Option<jiff::civil::Date> {
        match w {
            "today" => Some(today),
            "yesterday" => today.yesterday().ok(),
            _ => time::date(w),
        }
    };
    let bad = |what: &str| QueryError::at(at, format!("{}() takes {what}", func.name()));
    Ok(match func {
        TimeFn::Day => Value::Text(date_word(raw).ok_or_else(|| bad("a date"))?.to_string()),
        // A week is written as its ISO label (2026-W37) or as any date in it;
        // both compare against the shared bucket label.
        TimeFn::Week => {
            let d = match raw.parse::<jiff::civil::ISOWeekDate>() {
                Ok(week) => week.date(),
                Err(_) => match iso_week(raw) {
                    Some(d) => d,
                    None => date_word(raw).ok_or_else(|| bad("a date or an ISO week"))?,
                },
            };
            Value::Text(query_language::time::label::week(d))
        }
        TimeFn::Hour | TimeFn::Year => {
            let Ok(h) = raw.parse::<i64>() else {
                return Err(bad(if func == TimeFn::Hour {
                    "an hour, 0 to 23"
                } else {
                    "a year"
                }));
            };
            if func == TimeFn::Hour && !(0..=23).contains(&h) {
                return Err(bad("an hour, 0 to 23"));
            }
            Value::Integer(h)
        }
        TimeFn::Weekday => {
            const DAYS: [&str; 7] = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"];
            let short: String = raw.to_ascii_lowercase().chars().take(3).collect();
            if !DAYS.contains(&short.as_str()) {
                return Err(bad("a weekday: mon, tue, wed, thu, fri, sat, sun"));
            }
            Value::Text(short)
        }
        TimeFn::Month => {
            if raw == "today" || raw == "now" {
                Value::Text(format!("{:04}-{:02}", today.year(), today.month()))
            } else {
                let (y, m) = time::month(raw).ok_or_else(|| bad("a month: 2026-08"))?;
                Value::Text(format!("{y:04}-{m:02}"))
            }
        }
        TimeFn::MonthDay => {
            if let Some(d) = date_word(raw) {
                Value::Text(format!("{:02}-{:02}", d.month(), d.day()))
            } else {
                let ok = raw.len() == 5
                    && raw.as_bytes()[2] == b'-'
                    && raw[..2].parse::<u8>().is_ok_and(|m| (1..=12).contains(&m))
                    && raw[3..].parse::<u8>().is_ok_and(|d| (1..=31).contains(&d));
                if !ok {
                    return Err(bad("a calendar day: 09-14, or a date"));
                }
                Value::Text(raw.to_string())
            }
        }
    })
}

/// `2026-W37`: the Monday of that ISO week.
fn iso_week(raw: &str) -> Option<jiff::civil::Date> {
    let (year, week) = raw.split_once("-W")?;
    let week = jiff::civil::ISOWeekDate::new(
        year.parse().ok()?,
        week.parse().ok()?,
        jiff::civil::Weekday::Monday,
    )
    .ok()?;
    Some(week.date())
}
