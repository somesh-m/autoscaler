use anyhow::{Context, Result};
use clickhouse_autoscaler::logging::{self, Level};
use kube::Client;
use serde_json::json;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<()> {
    let namespace = std::env::var("WATCH_NAMESPACE")
        .context("WATCH_NAMESPACE must name the single namespace managed by this operator")?;
    anyhow::ensure!(
        !namespace.trim().is_empty(),
        "WATCH_NAMESPACE must not be empty"
    );

    logging::init_from_env()?;
    let prometheus = clickhouse_autoscaler::prometheus::Prometheus::from_env()?;
    let client = Client::try_default().await?;
    logging::emit(
        Level::Info,
        "controller_started",
        json!({"namespace": namespace, "version": env!("CARGO_PKG_VERSION")}),
    );
    clickhouse_autoscaler::operator::run(client, &namespace, prometheus).await;
    logging::emit(
        Level::Info,
        "controller_stopped",
        json!({ "namespace": namespace }),
    );
    logging::flush(Duration::from_secs(5)).await;
    Ok(())
}
