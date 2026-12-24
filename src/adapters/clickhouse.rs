pub mod metrics;
mod traffic;
use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use k8s_openapi::api::core::v1::Pod;
use kube::{
    Api, Client as KubernetesClient,
    api::{ApiResource, DynamicObject, GroupVersionKind, ListParams, Patch, PatchParams},
};
use metrics::{ClickHouseMetrics, TableInventory};
use serde_json::{Value, json};

use crate::crd::TrafficStatus;
use chrono::{DateTime, Utc};

use crate::adapter::{
    ActuationMode, DrainProgress, MetricTarget, Observation, PodIdentity, ScaleRequest,
    ScaleRequestOutcome, ScalingAdapter, ScalingWarning,
};

pub struct ClickHouseAdapter {
    clusters: Api<DynamicObject>,
    metrics: ClickHouseMetrics,
    client: KubernetesClient,
    namespace: String,
    cluster_name: String,
    pod_label_selector: String,
    mode: ActuationMode,
    allow_scale_down: bool,
}

impl ClickHouseAdapter {
    pub fn new(
        client: KubernetesClient,
        namespace: impl Into<String>,
        cluster_name: impl Into<String>,
        metrics: ClickHouseMetrics,
        mode: ActuationMode,
        allow_scale_down: bool,
    ) -> Self {
        let namespace = namespace.into();
        let cluster_name = cluster_name.into();
        let gvk = GroupVersionKind::gvk("clickhouse.com", "v1alpha1", "ClickHouseCluster");
        let resource = ApiResource::from_gvk_with_plural(&gvk, "clickhouseclusters");

        Self {
            clusters: Api::namespaced_with(client.clone(), &namespace, &resource),
            metrics,
            client,
            namespace,
            pod_label_selector: format!("app={cluster_name}-clickhouse"),
            cluster_name,
            mode,
            allow_scale_down,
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
            request.desired_units >= request.min_units,
            "desired replica count {} is below configured minimum {}",
            request.desired_units,
            request.min_units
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

    fn validate_scale_down_cluster(cluster: &DynamicObject, request: &ScaleRequest) -> Result<()> {
        let shards = u32::try_from(
            cluster.data["spec"]["shards"]
                .as_u64()
                .context("missing shard count")?,
        )?;
        ensure!(shards > 0, "empty shard layout");
        ensure!(
            request.current_units.saturating_sub(request.desired_units) == 1,
            "ClickHouse scale-down is limited to one replica per operation"
        );
        ensure!(
            Self::configured_units(cluster)? == request.current_units,
            "ClickHouse replica count changed after observation; retry reconciliation"
        );
        ensure!(
            cluster.data["spec"]["settings"]["enableDatabaseSync"].as_bool() == Some(true),
            "ClickHouse scale-down requires spec.settings.enableDatabaseSync=true"
        );
        Self::validate_operator_status(
            cluster,
            request
                .current_units
                .checked_mul(shards)
                .context("replica count overflow")?,
        )
    }

    fn validate_operator_status(cluster: &DynamicObject, configured_units: u32) -> Result<()> {
        let pending = Self::pending_conditions(cluster, configured_units);
        ensure!(
            pending.is_empty(),
            "ClickHouse synchronization pending: {}",
            pending.join(", ")
        );
        Ok(())
    }

    fn pending_conditions(cluster: &DynamicObject, expected: u32) -> Vec<String> {
        let mut pending = Vec::new();
        if cluster.metadata.generation.is_none()
            || cluster.data["status"]["observedGeneration"].as_i64() != cluster.metadata.generation
        {
            pending.push("GenerationPending".into());
        }
        if cluster.data["status"]["readyReplicas"].as_u64() != Some(u64::from(expected)) {
            pending.push("ReadyReplicasPending".into());
        }
        for required in [
            "Healthy",
            "Ready",
            "ClusterSizeAligned",
            "ConfigurationInSync",
            "SchemaInSync",
            "ReconcileSucceeded",
        ] {
            if required == "SchemaInSync"
                && cluster.data["spec"]["settings"]["enableDatabaseSync"].as_bool() == Some(false)
            {
                continue;
            }
            if !Self::current_condition(cluster, required) {
                pending.push(match required {
                    "ConfigurationInSync" => "ConfigurationPending".into(),
                    "SchemaInSync" => "SchemaPending".into(),
                    check => format!("{check}Pending"),
                });
            }
        }
        pending
    }

    fn scale_patch(request: &ScaleRequest) -> Value {
        json!({
            "metadata": {"resourceVersion": request.resource_version},
            "spec": {"replicas": request.desired_units}
        })
    }

    fn current_condition(cluster: &DynamicObject, condition_type: &str) -> bool {
        let Some(generation) = cluster.metadata.generation else {
            return false;
        };
        cluster.data["status"]["conditions"]
            .as_array()
            .is_some_and(|conditions| {
                conditions.iter().any(|condition| {
                    condition["type"].as_str() == Some(condition_type)
                        && condition["status"].as_str() == Some("True")
                        && condition["observedGeneration"].as_i64() == Some(generation)
                })
            })
    }

    fn observation(cluster: &DynamicObject, pods: &[Pod], namespace: &str) -> Result<Observation> {
        let configured_units = Self::configured_units(cluster)?;
        let shards = cluster.data["spec"]["shards"]
            .as_u64()
            .and_then(|v| u32::try_from(v).ok())
            .filter(|v| *v > 0)
            .context("invalid ClickHouse shard count")?;
        let expected = configured_units
            .checked_mul(shards)
            .context("replica count overflow")?;
        let cluster_name = cluster
            .metadata
            .name
            .as_deref()
            .context("cluster name is missing")?;
        // Count terminating Pods until deletion, even if readyReplicas already matches spec.
        let observed = u32::try_from(pods.len()).context("pod count exceeds u32")?;
        let mut layout = (0..shards)
            .map(|id| {
                (
                    id.to_string(),
                    crate::adapter::ShardState {
                        configured: configured_units,
                        ..Default::default()
                    },
                )
            })
            .collect::<BTreeMap<_, _>>();
        let mut replica_ids = BTreeSet::new();
        let mut targets = BTreeMap::new();
        for pod in pods {
            let labels = pod
                .metadata
                .labels
                .as_ref()
                .context("ClickHouse Pod has no labels")?;
            let name = pod
                .metadata
                .name
                .as_ref()
                .context("ClickHouse Pod has no name")?;
            if let Some(shard) = labels
                .get("clickhouse.com/shard-id")
                .and_then(|id| layout.get_mut(id))
            {
                shard.observed += 1;
            }
            let replica = labels
                .get("clickhouse.com/replica-id")
                .and_then(|id| id.parse::<u32>().ok());
            let ready = pod
                .status
                .as_ref()
                .and_then(|status| status.conditions.as_ref())
                .is_some_and(|conditions| {
                    conditions
                        .iter()
                        .any(|condition| condition.type_ == "Ready" && condition.status == "True")
                });
            if pod.metadata.deletion_timestamp.is_none()
                && ready
                && labels.get("clickhouse.com/cluster").map(String::as_str) == Some(cluster_name)
                && let Some(shard) = labels
                    .get("clickhouse.com/shard-id")
                    .and_then(|v| v.parse::<u32>().ok())
                && shard < shards
                && let Some(id) = replica
                && id < configured_units
                && replica_ids.insert((shard, id))
            {
                layout
                    .get_mut(&shard.to_string())
                    .context("missing shard")?
                    .healthy += 1;
                let status = pod.status.as_ref().context("missing pod status")?;
                let ip = status
                    .pod_ip
                    .clone()
                    .with_context(|| format!("missing IP for {name}"))?;
                let started_at = status
                    .start_time
                    .as_ref()
                    .with_context(|| format!("missing start time for {name}"))?
                    .0
                    .as_second();
                targets.insert(
                    name.clone(),
                    PodIdentity {
                        uid: pod.metadata.uid.clone(),
                        ip,
                        started_at,
                        labels: labels.clone(),
                    },
                );
            }
        }
        let ready = u32::try_from(targets.len()).context("ready pod count exceeds u32")?;
        let mut convergence_blockers = Self::pending_conditions(cluster, expected);
        if observed != expected {
            convergence_blockers.push("ReplicaCountPending".into());
        }
        if ready != expected {
            convergence_blockers.push("PodsNotReady".into());
        }
        let operation_in_progress = !convergence_blockers.is_empty();
        Ok(Observation {
            configured_units,
            observed_units: Some(observed),
            healthy_units: Self::current_condition(cluster, "Healthy").then_some(ready),
            shards: layout,
            target_uid: cluster.metadata.uid.clone(),
            observation_only_reason: None,
            operation_in_progress,
            convergence_blockers,
            resource_version: cluster
                .metadata
                .resource_version
                .clone()
                .context("ClickHouseCluster metadata.resourceVersion is missing")?,
            metric_target: MetricTarget {
                namespace: namespace.to_owned(),
                pods: targets,
            },
        })
    }
}

fn inventory_target(request: &ScaleRequest, target: &MetricTarget) -> Result<MetricTarget> {
    let mut selected = MetricTarget {
        namespace: target.namespace.clone(),
        pods: BTreeMap::new(),
    };
    let mut replicas = BTreeSet::new();
    let down = request.desired_units < request.current_units;
    for (name, identity) in &target.pods {
        let replica = identity
            .labels
            .get("clickhouse.com/replica-id")
            .context("missing replica id")?
            .parse::<u32>()?;
        let shard = identity
            .labels
            .get("clickhouse.com/shard-id")
            .context("missing shard id")?
            .parse::<u32>()?;
        ensure!(
            replica < request.current_units && replicas.insert((shard, replica)),
            "invalid scaling topology for {name}"
        );
        if !down || replica >= request.desired_units {
            selected.pods.insert(name.clone(), identity.clone());
        }
    }
    ensure!(
        !replicas.is_empty()
            && replicas.last().is_some_and(|(id, _)| (u64::from(*id) + 1)
                * u64::from(request.current_units)
                == replicas.len() as u64),
        "incomplete set of ClickHouse replicas"
    );
    Ok(selected)
}

fn build_table_warnings(
    request: &ScaleRequest,
    inventory: &BTreeMap<String, TableInventory>,
) -> Vec<ScalingWarning> {
    let mut affected = BTreeMap::<String, BTreeSet<(u32, u32)>>::new();
    for replica in inventory.values() {
        for table in &replica.tables {
            if table.has_own_data && !table.engine.starts_with("Replicated") {
                let key = format!("{}.{} [{}]", table.database, table.table, table.engine);
                affected
                    .entry(key)
                    .or_default()
                    .insert((replica.shard, replica.replica));
            }
        }
    }
    if affected.is_empty() {
        return Vec::new();
    }
    let affected_resources = affected
        .into_iter()
        .map(|(table, replicas)| {
            let replicas = replicas
                .into_iter()
                .map(|(shard, replica)| format!("{shard}-{replica}"))
                .collect::<Vec<_>>()
                .join(", ");
            format!("{table} on replica(s) {replicas}")
        })
        .collect();

    let (code, message) = if request.desired_units > request.current_units {
        (
            "NonReplicatedTablesNotCopiedOnScaleUp",
            "Local data in these non-replicated tables is not automatically copied to new replicas",
        )
    } else {
        (
            "NonReplicatedTableDataLossOnScaleDown",
            "Removing this replica can make local data or queued writes unavailable if they exist only on this replica",
        )
    };
    vec![ScalingWarning {
        code: code.into(),
        message: message.into(),
        affected_resources,
    }]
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
        let pods = Api::<Pod>::namespaced(self.client.clone(), &self.namespace)
            .list(&ListParams::default().labels(&self.pod_label_selector))
            .await
            .with_context(|| {
                format!(
                    "failed to list Pods for ClickHouseCluster {}/{}",
                    self.namespace, self.cluster_name
                )
            })?;
        Self::observation(&cluster, &pods.items, &self.namespace)
    }

    async fn scaling_warnings(
        &self,
        request: &ScaleRequest,
        target: &MetricTarget,
    ) -> Result<Vec<ScalingWarning>> {
        if request.current_units == request.desired_units
            || (request.desired_units < request.current_units
                && (!self.allow_scale_down || self.mode == ActuationMode::DryRun))
        {
            return Ok(Vec::new());
        }
        let same_cluster = target
            .pods
            .values()
            .all(|pod| pod.labels.get("clickhouse.com/cluster") == Some(&self.cluster_name));
        ensure!(
            target.namespace == self.namespace && same_cluster,
            "incorrect ClickHouse inventory target"
        );
        let selected = inventory_target(request, target)?;
        let inventory = self.metrics.table_inventory(&selected).await?;
        Ok(build_table_warnings(request, &inventory))
    }

    async fn request_scale(&self, request: &ScaleRequest) -> Result<ScaleRequestOutcome> {
        Self::validate_scale_request(request)?;
        if request.desired_units == request.current_units {
            return Ok(ScaleRequestOutcome::NoChange);
        }

        if request.desired_units < request.current_units {
            if !self.allow_scale_down {
                return Ok(ScaleRequestOutcome::Blocked {
                    reason: "scale-down requires the explicit --allow-scale-down flag".into(),
                });
            }

            let cluster = self
                .clusters
                .get(&self.cluster_name)
                .await
                .with_context(|| {
                    format!(
                        "failed to revalidate ClickHouseCluster {}/{} before scale-down",
                        self.namespace, self.cluster_name
                    )
                })?;
            Self::validate_scale_down_cluster(&cluster, request)?;
            ensure!(
                cluster.metadata.resource_version.as_ref() == Some(&request.resource_version),
                "target changed since inventory; reobserve before scale-down"
            );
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

    async fn admit_traffic(
        &self,
        target: &MetricTarget,
        retiring_from: Option<u32>,
    ) -> Result<TrafficStatus> {
        self.admit(target, retiring_from).await
    }

    async fn drain_traffic(
        &self,
        request: &ScaleRequest,
        target: &MetricTarget,
        since: Option<DateTime<Utc>>,
    ) -> Result<DrainProgress> {
        self.drain(request, target, since).await
    }

    async fn undrain_traffic(&self, target: &MetricTarget) -> Result<()> {
        self.undrain(target).await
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
            min_units: 2,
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
    fn accepts_scale_up_scale_down_and_idempotent_no_change() {
        assert!(ClickHouseAdapter::validate_scale_request(&request(3, 5, 6)).is_ok());
        assert!(ClickHouseAdapter::validate_scale_request(&request(3, 3, 6)).is_ok());
        assert!(ClickHouseAdapter::validate_scale_request(&request(3, 2, 6)).is_ok());
    }

    #[test]
    fn rejects_values_outside_configured_bounds() {
        assert!(ClickHouseAdapter::validate_scale_request(&request(3, 1, 6)).is_err());
        assert!(ClickHouseAdapter::validate_scale_request(&request(3, 7, 6)).is_err());
    }

    fn healthy_cluster(replicas: u32) -> DynamicObject {
        let mut cluster = DynamicObject::new("analytics", &test_resource());
        cluster.metadata.generation = Some(4);
        cluster.metadata.resource_version = Some("456".into());
        let conditions = [
            "Healthy",
            "Ready",
            "ClusterSizeAligned",
            "ConfigurationInSync",
            "SchemaInSync",
            "ReconcileSucceeded",
        ]
        .map(|condition_type| {
            json!({
                "type": condition_type,
                "status": "True",
                "observedGeneration": 4
            })
        });
        cluster.data = json!({
            "spec": {
                "replicas": replicas,
                "shards": 1,
                "settings": {"enableDatabaseSync": true}
            },
            "status": {
                "observedGeneration": 4,
                "readyReplicas": replicas,
                "conditions": conditions
            }
        });
        cluster
    }

    fn pod(id: u32) -> Pod {
        serde_json::from_value(json!({
            "metadata": {
                "name": format!("analytics-clickhouse-0-{id}-0"),
                "labels": {
                    "clickhouse.com/cluster": "analytics",
                    "clickhouse.com/shard-id": "0",
                    "clickhouse.com/replica-id": id.to_string()
                }
            },
            "status": {"podIP": "10.0.0.1", "startTime":"2026-12-22T07:00:00Z", "conditions": [{"type": "Ready", "status": "True"}]}
        }))
        .unwrap()
    }

    #[test]
    fn waits_for_retiring_pod_deletion_even_when_operator_reports_ready() {
        let cluster = healthy_cluster(2);
        let observe = |pods: &[Pod]| ClickHouseAdapter::observation(&cluster, pods, "lab").unwrap();
        let mut retiring = pod(2);
        retiring.metadata.deletion_timestamp =
            Some(serde_json::from_str(r#""2026-12-22T08:00:00Z""#).unwrap());
        let pending = observe(&[pod(0), pod(1), retiring]);
        assert!(pending.operation_in_progress);
        assert_eq!(pending.observed_units, Some(3));
        assert_eq!(pending.healthy_units, Some(2));
        let stable = observe(&[pod(0), pod(1)]);
        assert!(!stable.operation_in_progress);
        assert_eq!(stable.observed_units, Some(2));
        assert_eq!(
            stable
                .metric_target
                .pods
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["analytics-clickhouse-0-0-0", "analytics-clickhouse-0-1-0"]
        );
    }

    #[test]
    fn discovers_distinct_replicas_across_shards() {
        let mut cluster = healthy_cluster(2);
        cluster.data["spec"]["shards"] = json!(2);
        cluster.data["status"]["readyReplicas"] = json!(4);
        let mut pods = vec![pod(0), pod(1), pod(0), pod(1)];
        for (id, p) in pods[2..].iter_mut().enumerate() {
            p.metadata.name = Some(format!("analytics-clickhouse-1-{id}-0"));
            p.metadata
                .labels
                .as_mut()
                .unwrap()
                .insert("clickhouse.com/shard-id".into(), "1".into());
        }
        let observe = |pods: &[Pod]| ClickHouseAdapter::observation(&cluster, pods, "lab").unwrap();
        let stable = observe(&pods);
        assert_eq!(stable.shards.len(), 2);
        let retiring = inventory_target(&request(2, 1, 6), &stable.metric_target).unwrap();
        assert_eq!(retiring.pods.len(), 2);
        assert!(
            retiring
                .pods
                .values()
                .all(|p| p.labels["clickhouse.com/replica-id"] == "1")
        );
        assert!(
            ClickHouseAdapter::validate_scale_down_cluster(&cluster, &request(2, 1, 6)).is_ok()
        );
        assert!(!stable.operation_in_progress);
        assert_eq!(stable.configured_units, 2);
        assert_eq!(stable.healthy_units, Some(4));
        assert_eq!(stable.metric_target.pods.len(), 4);
        assert!(observe(&pods[..3]).operation_in_progress);
        pods[3]
            .metadata
            .labels
            .as_mut()
            .unwrap()
            .insert("clickhouse.com/replica-id".into(), "0".into());
        assert!(observe(&pods).operation_in_progress);
    }

    #[test]
    fn requires_ready_pods_for_every_expected_replica() {
        let cluster = healthy_cluster(2);
        let pending = |pods: &[Pod]| {
            ClickHouseAdapter::observation(&cluster, pods, "lab")
                .unwrap()
                .operation_in_progress
        };
        assert!(pending(&[pod(0)]));
        assert!(pending(&[pod(0), pod(2)]));
        let mut duplicate = pod(0);
        duplicate.metadata.name = Some("other".into());
        assert!(pending(&[pod(0), duplicate]));
        let mut unready = pod(1);
        unready.status = None;
        assert!(pending(&[pod(0), unready]));
    }

    #[test]
    fn requires_current_operator_sync_conditions_after_cleanup() {
        for name in ["SchemaInSync", "ConfigurationInSync", "Healthy"] {
            let mut cluster = healthy_cluster(2);
            let condition = cluster.data["status"]["conditions"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|c| c["type"] == name)
                .unwrap();
            condition["status"] = json!("False");
            let pending = |cluster: &DynamicObject| {
                ClickHouseAdapter::observation(cluster, &[pod(0), pod(1)], "lab")
                    .unwrap()
                    .operation_in_progress
            };
            assert!(pending(&cluster), "{name}");
            let condition = cluster.data["status"]["conditions"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|c| c["type"] == name)
                .unwrap();
            condition["status"] = json!("True");
            condition["observedGeneration"] = json!(3);
            assert!(pending(&cluster), "{name}");
        }
    }

    #[test]
    fn ready_pods_can_still_be_waiting_for_schema_and_configuration() {
        let mut cluster = healthy_cluster(2);
        for c in cluster.data["status"]["conditions"].as_array_mut().unwrap() {
            if c["type"] == "SchemaInSync" || c["type"] == "ConfigurationInSync" {
                c["status"] = json!("False");
            }
        }
        let observed = ClickHouseAdapter::observation(&cluster, &[pod(0), pod(1)], "lab").unwrap();
        assert_eq!(observed.healthy_units, Some(2));
        assert!(observed.operation_in_progress);
        assert_eq!(
            observed.convergence_blockers,
            ["ConfigurationPending", "SchemaPending"]
        );
    }

    #[test]
    fn permits_one_step_scale_down_only_when_operator_status_is_healthy() {
        assert!(
            ClickHouseAdapter::validate_scale_down_cluster(&healthy_cluster(5), &request(5, 4, 6))
                .is_ok()
        );
        assert!(
            ClickHouseAdapter::validate_scale_down_cluster(&healthy_cluster(5), &request(5, 3, 6))
                .is_err()
        );
    }

    #[test]
    fn rejects_scale_down_when_operator_status_is_stale_or_unhealthy() {
        let mut cluster = healthy_cluster(5);
        cluster.data["status"]["readyReplicas"] = json!(4);
        assert!(
            ClickHouseAdapter::validate_scale_down_cluster(&cluster, &request(5, 4, 6)).is_err()
        );

        let mut cluster = healthy_cluster(5);
        cluster.data["status"]["conditions"][0]["status"] = json!("False");
        assert!(
            ClickHouseAdapter::validate_scale_down_cluster(&cluster, &request(5, 4, 6)).is_err()
        );
    }

    #[test]
    fn inventory_uses_all_live_replicas_for_growth_and_only_retiring_for_removal() {
        let target =
            ClickHouseAdapter::observation(&healthy_cluster(3), &[pod(0), pod(1), pod(2)], "lab")
                .unwrap()
                .metric_target;
        let all = inventory_target(&request(3, 4, 6), &target).unwrap();
        assert_eq!(all.pods.len(), 3);
        let retiring = inventory_target(&request(3, 2, 6), &target).unwrap();
        assert_eq!(retiring.pods.len(), 1);
        assert!(retiring.pods.contains_key("analytics-clickhouse-0-2-0"));
        assert!(inventory_target(&request(4, 3, 6), &target).is_err());
    }

    #[test]
    fn warnings_preserve_engine_filter_and_replica_locations() {
        let inventory = (0..2)
            .map(|replica| {
                let tables = [
                    ("MergeTree", true),
                    ("ReplicatedMergeTree", true),
                    ("View", false),
                    ("Distributed", true),
                ]
                .into_iter()
                .map(|(engine, has_own_data)| metrics::Table {
                    database: "default".into(),
                    table: engine.to_lowercase(),
                    engine: engine.into(),
                    has_own_data,
                })
                .collect();
                (
                    format!("pod-{replica}"),
                    TableInventory {
                        shard: 0,
                        replica,
                        last_success_seconds: 123.,
                        tables,
                    },
                )
            })
            .collect();
        let up = build_table_warnings(&request(2, 3, 6), &inventory);
        assert_eq!(up[0].code, "NonReplicatedTablesNotCopiedOnScaleUp");
        assert_eq!(
            up[0].affected_resources,
            vec![
                "default.distributed [Distributed] on replica(s) 0-0, 0-1",
                "default.mergetree [MergeTree] on replica(s) 0-0, 0-1"
            ]
        );
        let down = build_table_warnings(&request(2, 1, 6), &inventory);
        assert_eq!(down[0].code, "NonReplicatedTableDataLossOnScaleDown");
        assert!(build_table_warnings(&request(2, 3, 6), &BTreeMap::new()).is_empty());
    }
}
