//! Whole SQL results stream one page at a time. Only the final count
//! certifies completion. Ready requests continue to return a single page.
use crate::client::Client;
use command_surface::{Failure, RunnableRequest};
use sinex_protocol::sql::SqlReply;
use std::process::ExitCode;

pub(crate) async fn whole(client: &Client, mut request: RunnableRequest, json: bool) -> ExitCode {
    let mut count = 0;
    let local = crate::output::Local::new(None);
    loop {
        let answer = match client.surface::<SqlReply>(&request).await {
            Ok(answer) => answer,
            Err(error) => return failed(&error.failure("sql"), json, count),
        };
        if let Some(failure) = answer.failure() {
            return failed(failure, json, count);
        }
        let page = answer.value().expect("successful SQL answer has its page");
        if let Some(cursor) = &page.page.cursor {
            let Some(next) = answer.envelope.next.first().filter(|next| {
                next.request.operation == "sql"
                    && next.request.arguments == request.arguments
                    && next.request.cursor.as_ref() == Some(cursor)
            }) else {
                return failed(
                    &crate::client::protocol_mismatch(
                        "sql",
                        "SQL page has no matching read continuation",
                    ),
                    json,
                    count,
                );
            };
            request = next.request.clone();
        }
        if let Some(first) = page.rows.first() {
            if json {
                crate::output::emit(if count == 0 { "{\"rows\":[" } else { "," });
                let array = serde_json::to_string(&page.rows).expect("JSON prints");
                // The enclosing array spans every page.
                crate::output::emit(&array[1..array.len() - 1]);
            } else {
                let columns = first
                    .as_object()
                    .map(|row| row.keys().cloned().collect::<Vec<_>>())
                    .unwrap_or_default();
                crate::output::emit(&crate::output::table(&columns, &page.rows, &local));
            }
            count += page.rows.len();
        }
        if page.page.cursor.is_none() {
            break;
        }
    }
    if json {
        if count == 0 {
            crate::output::emit("{\"rows\":[");
        }
        crate::output::emit(&format!("],\"count\":{count}}}\n"));
    } else {
        crate::output::emit(&format!("{count} rows; times in UTC\n"));
    }
    crate::answered(count == 0)
}

fn failed(failure: &Failure, json: bool, count: usize) -> ExitCode {
    if json && count > 0 {
        let error = serde_json::to_string(failure).expect("JSON prints");
        crate::output::emit(&format!("],\"error\":{error}}}\n"));
        ExitCode::from(failure.kind.exit_code())
    } else {
        crate::fail(failure, json)
    }
}
