use anyhow::{Context, Result};
use kube::Client;

#[tokio::main]
async fn main() -> Result<()> {
    let namespace = std::env::var("WATCH_NAMESPACE")
        .context("WATCH_NAMESPACE must name the single namespace managed by this operator")?;
    anyhow::ensure!(
        !namespace.trim().is_empty(),
        "WATCH_NAMESPACE must not be empty"
    );

    let prometheus = clickhouse_autoscaler::prometheus::Prometheus::from_env()?;
    let client = Client::try_default().await?;
    println!("Watching DatabaseAutoscaler resources in namespace {namespace}");
    clickhouse_autoscaler::operator::run(client, &namespace, prometheus).await;
    Ok(())
}
