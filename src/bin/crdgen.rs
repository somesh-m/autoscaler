use anyhow::Result;
use clickhouse_autoscaler::crd::DatabaseAutoscaler;
use kube::CustomResourceExt;

fn main() -> Result<()> {
    print!("{}", serde_yaml::to_string(&DatabaseAutoscaler::crd())?);
    Ok(())
}
