use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use serde_json::Value;
use std::fs;
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(
    name = "atlasuri-client",
    version,
    about = "CLI for interacting with Atlasuri Server"
)]
struct Cli {
    /// Optional Bearer auth token for authenticated Atlasuri Server (overrides ATLASURI_AUTH_TOKEN)
    #[arg(long, global = true, value_name = "TOKEN")]
    auth_token: Option<String>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Submit a test plan for execution
    Run {
        /// The URL of the Atlasuri server
        #[arg(short, long, default_value = "http://localhost:8080")]
        server: String,

        /// The path to the YAML test plan
        #[arg(short, long, value_name = "FILE")]
        plan: PathBuf,
    },
    /// List all runs
    List {
        #[arg(short, long, default_value = "http://localhost:8080")]
        server: String,
    },
    /// Get the status of a specific run
    Status {
        #[arg(short, long, default_value = "http://localhost:8080")]
        server: String,

        #[arg(short, long)]
        run_id: String,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let _telemetry_guard =
        atlasuri::telemetry::init_telemetry(atlasuri::telemetry::TelemetryConfig {
            service_name: std::env::var("OTEL_SERVICE_NAME")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "atlasuri-client".to_string()),
            ..Default::default()
        })?;
    let token = cli
        .auth_token
        .or_else(|| std::env::var("ATLASURI_AUTH_TOKEN").ok());
    let client = atlasuri::admin::auth::build_http_client_with_bearer(token.as_deref())?;

    match cli.command {
        Commands::Run { server, plan } => {
            let yaml_content = fs::read_to_string(&plan)
                .with_context(|| format!("Failed to read plan file {:?}", plan))?;

            let url = format!("{}/api/v1/tests/run", server);
            let payload = serde_json::json!({
                "yaml_content": yaml_content
            });

            let res = client
                .post(&url)
                .json(&payload)
                .send()
                .await
                .with_context(|| format!("Failed to connect to server at {}", server))?;

            if res.status().is_success() {
                let response_json: Value = res.json().await?;
                println!("Run submitted successfully!");
                println!("{}", serde_json::to_string_pretty(&response_json)?);
            } else {
                eprintln!("Error submitting run: {}", res.status());
                eprintln!("{}", res.text().await?);
            }
        }
        Commands::List { server } => {
            let url = format!("{}/api/v1/tests/runs", server);
            let res = client.get(&url).send().await?;

            if res.status().is_success() {
                let runs: Vec<String> = res.json().await?;
                println!("Runs:");
                for run in runs {
                    println!("  - {}", run);
                }
            } else {
                eprintln!("Error listing runs: {}", res.status());
            }
        }
        Commands::Status { server, run_id } => {
            let url = format!("{}/api/v1/tests/runs/{}", server, run_id);
            let res = client.get(&url).send().await?;

            if res.status().is_success() {
                let status: Value = res.json().await?;
                println!("{}", serde_json::to_string_pretty(&status)?);
            } else {
                eprintln!("Error fetching status: {}", res.status());
                eprintln!("{}", res.text().await?);
            }
        }
    }

    Ok(())
}
