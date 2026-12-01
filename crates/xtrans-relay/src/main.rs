use clap::Parser;
use std::{net::SocketAddr, path::PathBuf};
use xtrans_relay::{AppState, Config, router};

#[derive(Debug, Parser)]
#[command(
    name = "xtrans-relay",
    version,
    about = "xtrans encrypted relay server"
)]
struct Args {
    #[arg(long, default_value = "0.0.0.0:8080")]
    listen: SocketAddr,
    #[arg(long, default_value = "./xtrans-relay")]
    data_dir: PathBuf,
    /// `--auth-required <bool>`; `false` disables bearer tokens for self-hosted deployments.
    #[arg(long, env = "XTRANS_RELAY_AUTH_REQUIRED", default_value_t = true, action = clap::ArgAction::Set)]
    auth_required: bool,
    #[arg(long, env = "XTRANS_RELAY_MAX_BLOB_SIZE", default_value_t = 2 * 1024 * 1024 * 1024)]
    max_blob_size: u64,
    #[arg(long, env = "XTRANS_RELAY_DAILY_QUOTA", default_value_t = 10 * 1024 * 1024 * 1024)]
    daily_quota: u64,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let args = Args::parse();
    let config = Config {
        database_path: args.data_dir.join("relay.db"),
        data_dir: args.data_dir,
        max_blob_size: args.max_blob_size,
        daily_quota: args.daily_quota,
        auth_required: args.auth_required,
        ..Config::default()
    };
    let state = AppState::new(config)?;
    tokio::spawn(xtrans_relay::http::cleanup_loop(state.clone()));
    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    tracing::info!(address = %listener.local_addr()?, "relay listening");
    axum::serve(listener, router(state))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
