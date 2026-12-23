//! One read-only sample. Requires only get ClickHouseCluster and list Pods.
use anyhow::{Context, Result, ensure};
use clickhouse_autoscaler::{
    adapter::{ActuationMode, ScalingAdapter},
    adapters::clickhouse::{ClickHouseAdapter, metrics::ClickHouseMetrics},
    crd::default_metric_max_age_seconds,
    metrics::MetricsProvider,
    prometheus::Prometheus,
};

#[tokio::main]
async fn main() -> Result<()> {
    let namespace = std::env::var("WATCH_NAMESPACE").context("set WATCH_NAMESPACE")?;
    let mut args = std::env::args().skip(1);
    let usage = "usage: observe-clickhouse CLUSTER [--tables]";
    let cluster = args.next().context(usage)?;
    ensure!(
        !namespace.is_empty() && !cluster.is_empty(),
        "namespace and cluster name required"
    );
    let metrics = ClickHouseMetrics::new(Prometheus::from_env()?, default_metric_max_age_seconds());
    let tables = match args.next().as_deref() {
        None => false,
        Some("--tables") if args.next().is_none() => true,
        _ => anyhow::bail!(usage),
    };
    let adapter = ClickHouseAdapter::new(
        kube::Client::try_default().await?,
        namespace,
        &cluster,
        metrics.clone(),
        ActuationMode::DryRun,
        false,
    );
    let observation = adapter.observe().await?;
    ensure!(
        !observation.operation_in_progress,
        "waiting for a complete, ready ClickHouse topology"
    );
    if tables {
        let inventory = metrics.table_inventory(&observation.metric_target).await?;
        use std::io::Write;
        writeln!(
            std::io::stdout().lock(),
            "{}",
            serde_json::to_string(&inventory)?
        )?;
    } else {
        metrics.collect(&observation.metric_target).await?;
    }
    Ok(())
}
