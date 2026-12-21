use clickhouse_autoscaler::{
    adapter::ActuationMode, adapters::clickhouse::ClickHouseAdapter, controller::Controller,
    metrics::KubernetesMetricsProvider, policy::ScalingPolicy,
};
use kube::Client;

fn parse_mode<I, S>(args: I) -> anyhow::Result<ActuationMode>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut mode = ActuationMode::DryRun;
    for argument in args {
        match argument.as_ref() {
            "--apply" => mode = ActuationMode::Apply,
            unknown => anyhow::bail!(
                "unknown argument {unknown:?}; usage: clickhouse-autoscaler [--apply]"
            ),
        }
    }
    Ok(mode)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mode = parse_mode(std::env::args().skip(1))?;
    println!("Actuation mode: {mode:?}");
    let client = Client::try_default().await?;
    let adapter = ClickHouseAdapter::new(
        client.clone(),
        "clickhouse-lab",
        "analytics",
        "app=analytics-clickhouse",
        mode,
    );
    let metrics = KubernetesMetricsProvider::new(client);
    let policy = ScalingPolicy {
        min_units: 2,
        max_units: 6,
        target_cpu_millis_per_unit: 700.0,
    };

    Controller::new(adapter, metrics, policy)
        .reconcile_once()
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_to_dry_run() {
        assert_eq!(
            parse_mode(Vec::<String>::new()).unwrap(),
            ActuationMode::DryRun
        );
    }

    #[test]
    fn apply_requires_an_explicit_flag() {
        assert_eq!(parse_mode(["--apply"]).unwrap(), ActuationMode::Apply);
    }

    #[test]
    fn rejects_unknown_arguments() {
        assert!(parse_mode(["--dry-run"]).is_err());
    }
}
