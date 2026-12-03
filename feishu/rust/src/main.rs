mod api;
mod config;
mod gateway;
mod host;
mod message_log;
mod messages;

use std::{env, path::PathBuf, sync::Arc, time::Duration};

use anyhow::{bail, Context, Result};
use tokio::{
    sync::{mpsc, watch},
    task::JoinSet,
};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_target(false)
        .init();

    let mut args = env::args_os().skip(1);
    let config_path = match args.next() {
        Some(arg) if arg == "--help" || arg == "-h" => {
            println!(
                "Usage: lw-channel-feishu [CONFIG_FILE]\n\nDefault configuration file: feishu.toml"
            );
            return Ok(());
        }
        Some(arg) if arg == "--version" || arg == "-V" => {
            println!("lw-channel-feishu {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        Some(path) => PathBuf::from(path),
        None => PathBuf::from("feishu.toml"),
    };
    if args.next().is_some() {
        bail!("usage: lw-channel-feishu [CONFIG_FILE]");
    }
    let config = config::Config::load(&config_path).await?;

    let http = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(8))
        .timeout(Duration::from_secs(12))
        .redirect(reqwest::redirect::Policy::none())
        .user_agent(concat!("lw-channel-feishu/", env!("CARGO_PKG_VERSION")))
        .build()
        .context("build Feishu OpenAPI client")?;

    let (tx, rx) = mpsc::channel(256);
    let mut tasks = JoinSet::new();
    let mut accounts = Vec::with_capacity(config.bots.len());
    for bot in config.bots {
        let api = Arc::new(api::FeishuApi::new(http.clone(), bot));
        let (online_tx, online_rx) = watch::channel(false);
        tasks.spawn(gateway::run(api.clone(), tx.clone(), online_tx));
        accounts.push((api, online_rx));
    }
    drop(tx);
    tasks.spawn(host::run(config.host, accounts, rx));

    tokio::select! {
        signal = tokio::signal::ctrl_c() => {
            signal.context("listen for shutdown signal")?;
            tracing::info!("stopping Feishu platform driver");
            tasks.shutdown().await;
            Ok(())
        }
        result = tasks.join_next() => {
            result.context("no platform tasks running")?.context("platform task failed")?;
            bail!("a platform task exited unexpectedly");
        }
    }
}
