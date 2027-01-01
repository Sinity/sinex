//! `sinex-schema apply <database-url>`: create the schema in an empty database
//! (or confirm it is current). Development tooling runs this to provision the
//! database the store's compile-time SQL checks against.
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::process::ExitCode {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let mut kind_prefixes = sinex_schema::kinds::KindPrefixes::default();
    while let Some(at) = args.iter().position(|a| a == "--kind-prefix") {
        if at + 1 >= args.len() {
            eprintln!("--kind-prefix needs PREFIX=PRODUCER");
            return std::process::ExitCode::from(2);
        }
        let mapping = args.remove(at + 1);
        args.remove(at);
        if let Err(error) = kind_prefixes.add_mapping(&mapping) {
            eprintln!("{error}");
            return std::process::ExitCode::from(2);
        }
    }
    let url = match args.as_slice() {
        [cmd, url] if cmd == "apply" => url.clone(),
        [cmd] if cmd == "apply" => match std::env::var("DATABASE_URL") {
            Ok(url) => url,
            Err(_) => {
                eprintln!("sinex-schema apply: give a database URL or set DATABASE_URL");
                return std::process::ExitCode::from(2);
            }
        },
        [cmd] if cmd == "formats" => {
            println!(
                r#"{{"durable":{{"schema":{}}},"rebuild":{{}}}}"#,
                sinex_schema::VERSION
            );
            return std::process::ExitCode::SUCCESS;
        }
        [cmd] if cmd == "hash" => {
            println!("{}", sinex_schema::declaration_hash());
            return std::process::ExitCode::SUCCESS;
        }
        _ => {
            eprintln!(
                "usage: sinex-schema apply [DATABASE_URL] [--kind-prefix PREFIX=PRODUCER]... | sinex-schema hash | sinex-schema formats"
            );
            return std::process::ExitCode::from(2);
        }
    };
    use sqlx::Connection;
    let result = async {
        let mut connection = sqlx::PgConnection::connect(&url).await?;
        sinex_schema::apply_with_kind_prefixes(&mut connection, &kind_prefixes).await
    }
    .await;
    match result {
        Ok(outcome) => {
            println!("{outcome}");
            std::process::ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("sinex-schema: {e}");
            std::process::ExitCode::FAILURE
        }
    }
}
