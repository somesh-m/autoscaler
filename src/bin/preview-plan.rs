//! Read-only evaluation using the same policy and adapter as the operator.
use anyhow::{Context, Result};
use clickhouse_autoscaler::{operator::preview, prometheus::Prometheus};

#[tokio::main]
async fn main() -> Result<()> {
    let file = std::env::args()
        .nth(1)
        .context("usage: preview-plan PATH_TO_DATABASE_AUTOSCALER")?;
    let resource = serde_yaml::from_reader(std::fs::File::open(file)?)?;
    let status = preview(
        resource,
        kube::Client::try_default().await?,
        Prometheus::from_env()?,
    )
    .await?;
    println!("{}", serde_json::to_string_pretty(&status)?);
    Ok(())
}
