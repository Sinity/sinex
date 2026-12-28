//! `sinex-analyze`: one analysis recipe as JSON, computed here from figures
//! and coverage the daemon serves.
use clap::Parser;
use command_surface::{Deadline, Failure, FailureKind};
use sinex_analysis::Recipe;
use sinex_analyze::{Question, ask};
use sinex_client::{Client, Endpoint};
use std::path::PathBuf;
use std::process::ExitCode;

#[derive(Parser)]
struct Args {
    /// correlations, trends or deviations.
    recipe: Recipe,
    /// The first logical day.
    first: jiff::civil::Date,
    /// The last logical day.
    last: jiff::civil::Date,
    /// Admit days observed at least this far, from 0 to 1.
    #[arg(long, value_parser = fraction)]
    partial: Option<f64>,
    /// Read at this commit position instead of the current one.
    #[arg(long)]
    at: Option<i64>,
    /// unix:/path/to/socket or http://127.0.0.1:PORT.
    #[arg(long, env = "SINEX_ENDPOINT")]
    endpoint: String,
    /// The file holding the API token.
    #[arg(long, env = "SINEX_TOKEN_FILE")]
    token_file: PathBuf,
}

fn fraction(text: &str) -> Result<f64, String> {
    text.parse()
        .ok()
        .filter(|f| (0.0..=1.0).contains(f))
        .ok_or_else(|| format!("{text} is not a fraction from 0 to 1"))
}

async fn run(args: Args) -> Result<(), Failure> {
    let token = std::fs::read_to_string(&args.token_file).map_err(|e| {
        Failure::new(
            FailureKind::NotConfigured,
            format!("token file {}: {e}", args.token_file.display()),
        )
    })?;
    let client = Client {
        endpoint: Endpoint::parse(&args.endpoint)?,
        token: token.trim().to_owned(),
        deadline: Deadline::Default,
    };
    let answer = ask(
        &client,
        Question {
            recipe: args.recipe,
            from: args.first,
            to: args.last,
            min_observed_fraction: args.partial,
            at: args.at,
        },
    )
    .await?;
    let text = serde_json::to_string_pretty(&answer)
        .map_err(|e| Failure::new(FailureKind::Internal, e.to_string()))?;
    println!("{text}");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match run(Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(failure) => {
            eprintln!("sinex-analyze: {failure}");
            ExitCode::from(failure.kind.exit_code())
        }
    }
}
