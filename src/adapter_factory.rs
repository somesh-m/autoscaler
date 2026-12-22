use anyhow::{Result, bail};
use kube::Client;

use crate::{
    adapter::{ActuationMode, ScalingAdapter},
    adapters::clickhouse::ClickHouseAdapter,
    crd::{DatabaseAutoscalerSpec, OperationMode, TargetReference},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdapterKind {
    ClickHouse,
}

pub fn select_adapter(target: &TargetReference) -> Result<AdapterKind> {
    match (target.api_version.as_str(), target.kind.as_str()) {
        ("clickhouse.com/v1alpha1", "ClickHouseCluster") => Ok(AdapterKind::ClickHouse),
        _ => bail!(
            "unsupported target {} {}; only clickhouse.com/v1alpha1 ClickHouseCluster is supported",
            target.api_version,
            target.kind
        ),
    }
}

pub fn create_adapter(
    client: Client,
    namespace: &str,
    spec: &DatabaseAutoscalerSpec,
) -> Result<Box<dyn ScalingAdapter>> {
    match select_adapter(&spec.target_ref)? {
        AdapterKind::ClickHouse => {
            let mode = match spec.mode {
                OperationMode::Observe => ActuationMode::DryRun,
                OperationMode::Apply => ActuationMode::Apply,
            };
            Ok(Box::new(ClickHouseAdapter::new(
                client,
                namespace,
                &spec.target_ref.name,
                format!("app={}-clickhouse", spec.target_ref.name),
                mode,
                spec.scale_down.enabled,
            )))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selects_clickhouse_and_rejects_unknown_targets() {
        assert_eq!(
            select_adapter(&TargetReference {
                api_version: "clickhouse.com/v1alpha1".into(),
                kind: "ClickHouseCluster".into(),
                name: "analytics".into(),
            })
            .unwrap(),
            AdapterKind::ClickHouse
        );
        assert!(
            select_adapter(&TargetReference {
                api_version: "apps/v1".into(),
                kind: "StatefulSet".into(),
                name: "analytics".into(),
            })
            .is_err()
        );
    }
}
