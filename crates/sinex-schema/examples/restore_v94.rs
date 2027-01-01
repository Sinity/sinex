//! Rehearse a v95 to v94 rollback on an isolated database with writers stopped.
use sqlx::Connection;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::args()
        .nth(1)
        .ok_or("expected an explicit database URL")?;
    let mut conn = sqlx::PgConnection::connect(&url).await?;
    sinex_schema::test_support::restore_v94(&mut conn).await?;
    Ok(())
}
