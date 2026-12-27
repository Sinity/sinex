use super::*;
use crate::request_deadline::run;
use std::time::Duration;

#[tokio::test]
async fn read_budget_separates_return_timeout_and_drop() {
    let name = "synthetic budget";
    run(name, None, async { Ok(()) }).await.unwrap();
    assert!(
        run(name, Some(Duration::ZERO), async { Ok(()) })
            .await
            .is_err()
    );
    let mut pending = Box::pin(run(name, None, std::future::pending::<crate::Result<()>>()));
    tokio::select! {
        biased;
        _=&mut pending=>panic!("request unexpectedly returned"),
        _=std::future::ready(())=>{}
    }
    drop(pending);
    let status = snapshot();
    for outcome in ["returned", "timeout", "dropped"] {
        let buckets = status[name][outcome]["wall_us"].as_array().unwrap();
        assert_eq!(buckets.iter().map(|n| n.as_u64().unwrap()).sum::<u64>(), 1);
    }
}
