use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use kube::{
    Api, Client,
    api::{ApiResource, DynamicObject, GroupVersionKind, Patch, PatchParams},
};
use serde_json::{Value, json};

use crate::adapter::{
    ActuationMode, MetricTarget, Observation, ScaleRequest, ScaleRequestOutcome, ScalingAdapter,
};

pub struct ClickHouseAdapter {
    clusters: Api<DynamicObject>,
    namespace: String,
    cluster_name: String,
    pod_label_selector: String,
    mode: ActuationMode,
}

impl ClickHouseAdapter {
    pub fn new(
        client: Client,
        namespace: impl Into<String>,
        cluster_name: impl Into<String>,
        pod_label_selector: impl Into<String>,
        mode: ActuationMode,
    ) -> Self {
        let namespace = namespace.into();
        let gvk = GroupVersionKind::gvk("clickhouse.com", "v1alpha1", "ClickHouseCluster");
        let resource = ApiResource::from_gvk_with_plural(&gvk, "clickhouseclusters");

        Self {
            clusters: Api::namespaced_with(client, &namespace, &resource),
            namespace,
            cluster_name: cluster_name.into(),
            pod_label_selector: pod_label_selector.into(),
            mode,
        }
    }

    fn configured_units(cluster: &DynamicObject) -> Result<u32> {
        let replicas = cluster.data["spec"]["replicas"]
            .as_u64()
            .context("ClickHouseCluster spec.replicas is missing or is not an unsigned integer")?;
        u32::try_from(replicas).context("ClickHouseCluster spec.replicas exceeds u32")
    }

    fn validate_scale_request(request: &ScaleRequest) -> Result<()> {
        ensure!(
            request.desired_units >= request.current_units,
            "ClickHouse adapter only supports scale-up requests"
        );
        ensure!(
            request.desired_units <= request.max_units,
            "desired replica count {} exceeds configured maximum {}",
            request.desired_units,
            request.max_units
        );
        ensure!(
            !request.resource_version.is_empty(),
            "resource version is required for a safe patch"
        );
        Ok(())
    }

    fn scale_patch(request: &ScaleRequest) -> Value {
        json!({
            "metadata": {"resourceVersion": request.resource_version},
            "spec": {"replicas": request.desired_units}
        })
    }
}

#[async_trait]
impl ScalingAdapter for ClickHouseAdapter {
    fn name(&self) -> &'static str {
        "clickhouse"
    }

    async fn observe(&self) -> Result<Observation> {
        let cluster = self
            .clusters
            .get(&self.cluster_name)
            .await
            .with_context(|| {
                format!(
                    "failed to observe ClickHouseCluster {}/{}",
                    self.namespace, self.cluster_name
                )
            })?;
        let configured_units = Self::configured_units(&cluster)?;
        let resource_version = cluster
            .metadata
            .resource_version
            .clone()
            .context("ClickHouseCluster metadata.resourceVersion is missing")?;

        Ok(Observation {
            configured_units,
            resource_version,
            metric_target: MetricTarget {
                namespace: self.namespace.clone(),
                label_selector: self.pod_label_selector.clone(),
                expected_units: configured_units,
            },
        })
    }

    async fn request_scale(&self, request: &ScaleRequest) -> Result<ScaleRequestOutcome> {
        Self::validate_scale_request(request)?;
        if request.desired_units == request.current_units {
            return Ok(ScaleRequestOutcome::NoChange);
        }
        if self.mode == ActuationMode::DryRun {
            return Ok(ScaleRequestOutcome::DryRun);
        }

        let updated = self
            .clusters
            .patch(
                &self.cluster_name,
                &PatchParams::default(),
                &Patch::Merge(Self::scale_patch(request)),
            )
            .await
            .with_context(|| {
                format!(
                    "failed to patch ClickHouseCluster {}/{} from {} to {} replicas",
                    self.namespace, self.cluster_name, request.current_units, request.desired_units
                )
            })?;
        let resource_version = updated
            .metadata
            .resource_version
            .context("patched ClickHouseCluster response omitted metadata.resourceVersion")?;

        Ok(ScaleRequestOutcome::Applied { resource_version })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn test_resource() -> ApiResource {
        ApiResource::from_gvk_with_plural(
            &GroupVersionKind::gvk("clickhouse.com", "v1alpha1", "ClickHouseCluster"),
            "clickhouseclusters",
        )
    }

    #[test]
    fn reads_configured_replicas() {
        let mut cluster = DynamicObject::new("analytics", &test_resource());
        cluster.data = json!({"spec": {"replicas": 3}});
        assert_eq!(ClickHouseAdapter::configured_units(&cluster).unwrap(), 3);
    }

    #[test]
    fn rejects_missing_replicas() {
        let cluster = DynamicObject::new("analytics", &test_resource());
        assert!(ClickHouseAdapter::configured_units(&cluster).is_err());
    }

    fn request(current: u32, desired: u32, max: u32) -> ScaleRequest {
        ScaleRequest {
            current_units: current,
            desired_units: desired,
            max_units: max,
            total_cpu_millis: 2998.58,
            resource_version: "123".into(),
            reason: "high CPU".into(),
        }
    }

    #[test]
    fn patch_only_changes_replicas_and_checks_resource_version() {
        assert_eq!(
            ClickHouseAdapter::scale_patch(&request(3, 5, 6)),
            json!({
                "metadata": {"resourceVersion": "123"},
                "spec": {"replicas": 5}
            })
        );
    }

    #[test]
    fn accepts_scale_up_and_idempotent_no_change() {
        assert!(ClickHouseAdapter::validate_scale_request(&request(3, 5, 6)).is_ok());
        assert!(ClickHouseAdapter::validate_scale_request(&request(3, 3, 6)).is_ok());
    }

    #[test]
    fn rejects_scale_down_and_values_above_maximum() {
        assert!(ClickHouseAdapter::validate_scale_request(&request(3, 2, 6)).is_err());
        assert!(ClickHouseAdapter::validate_scale_request(&request(3, 7, 6)).is_err());
    }
}
