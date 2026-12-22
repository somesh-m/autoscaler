use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use k8s_openapi::api::core::v1::{Pod, Secret};
use kube::{
    Api, Client as KubernetesClient,
    api::{ApiResource, DynamicObject, GroupVersionKind, ListParams, Patch, PatchParams},
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::adapter::{
    ActuationMode, MetricTarget, Observation, ScaleRequest, ScaleRequestOutcome, ScalingAdapter,
    ScalingWarning,
};

const MANAGEMENT_PASSWORD_KEY: &str = "management-password";
const NON_REPLICATED_TABLES_QUERY: &str = r#"
SELECT database, name, engine
FROM system.tables
WHERE is_temporary = 0
  AND has_own_data = 1
  AND database NOT IN ('system', 'information_schema', 'INFORMATION_SCHEMA')
  AND engine NOT LIKE 'Replicated%'
ORDER BY database, name
FORMAT JSONEachRow
"#;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct NonReplicatedTable {
    database: String,
    name: String,
    engine: String,
}

pub struct ClickHouseAdapter {
    clusters: Api<DynamicObject>,
    secrets: Api<Secret>,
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
        pod_label_selector: impl Into<String>,
        mode: ActuationMode,
        allow_scale_down: bool,
    ) -> Self {
        let namespace = namespace.into();
        let gvk = GroupVersionKind::gvk("clickhouse.com", "v1alpha1", "ClickHouseCluster");
        let resource = ApiResource::from_gvk_with_plural(&gvk, "clickhouseclusters");

        Self {
            clusters: Api::namespaced_with(client.clone(), &namespace, &resource),
            secrets: Api::namespaced(client.clone(), &namespace),
            client,
            namespace,
            cluster_name: cluster_name.into(),
            pod_label_selector: pod_label_selector.into(),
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

    fn validate_single_shard(cluster: &DynamicObject) -> Result<()> {
        ensure!(
            cluster.data["spec"]["shards"].as_u64() == Some(1),
            "autoscaling currently supports exactly one ClickHouse shard"
        );
        Ok(())
    }

    fn validate_scale_down_cluster(cluster: &DynamicObject, request: &ScaleRequest) -> Result<()> {
        Self::validate_single_shard(cluster)?;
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
        Self::validate_operator_status(cluster, request.current_units)
    }

    fn validate_operator_status(cluster: &DynamicObject, configured_units: u32) -> Result<()> {
        let generation = cluster
            .metadata
            .generation
            .context("ClickHouseCluster metadata.generation is missing")?;
        ensure!(
            cluster.data["status"]["observedGeneration"].as_i64() == Some(generation),
            "ClickHouse operator has not observed the current generation"
        );
        ensure!(
            cluster.data["status"]["readyReplicas"].as_u64() == Some(u64::from(configured_units)),
            "not all configured ClickHouse replicas are ready"
        );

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
            ensure!(
                Self::current_condition(cluster, required),
                "ClickHouse condition {required} is not True for generation {generation}"
            );
        }
        Ok(())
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

    fn operator_secret_name(&self) -> String {
        format!("{}-clickhouse", self.cluster_name)
    }

    fn observation(
        cluster: &DynamicObject,
        pods: &[Pod],
        namespace: &str,
        selector: &str,
    ) -> Result<Observation> {
        let configured_units = Self::configured_units(cluster)?;
        let cluster_name = cluster
            .metadata
            .name
            .as_deref()
            .context("cluster name is missing")?;
        // Count terminating Pods until deletion, even if readyReplicas already matches spec.
        let observed = u32::try_from(pods.len()).context("pod count exceeds u32")?;
        let mut replica_ids = BTreeSet::new();
        let mut pod_names = BTreeSet::new();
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
                && labels.get("clickhouse.com/shard-id").map(String::as_str) == Some("0")
                && let Some(id) = replica
                && id < configured_units
                && replica_ids.insert(id)
            {
                pod_names.insert(name.clone());
            }
        }
        let ready = u32::try_from(pod_names.len()).context("ready pod count exceeds u32")?;
        let operation_in_progress = observed != configured_units
            || ready != configured_units
            || Self::validate_operator_status(cluster, configured_units).is_err();
        Ok(Observation {
            configured_units,
            observed_units: Some(observed),
            healthy_units: Self::current_condition(cluster, "Healthy").then_some(ready),
            operation_in_progress,
            resource_version: cluster
                .metadata
                .resource_version
                .clone()
                .context("ClickHouseCluster metadata.resourceVersion is missing")?,
            metric_target: MetricTarget {
                namespace: namespace.to_owned(),
                label_selector: selector.to_owned(),
                pod_names,
            },
        })
    }

    fn replica_management_proxy_path(&self, replica: u32) -> String {
        replica_management_proxy_path(&self.namespace, &self.cluster_name, replica)
    }

    async fn management_password(&self) -> Result<String> {
        let secret_name = self.operator_secret_name();
        let secret = self.secrets.get(&secret_name).await.with_context(|| {
            format!(
                "failed to read ClickHouse operator Secret {}/{} for table inspection",
                self.namespace, secret_name
            )
        })?;
        let owned_by_cluster = secret
            .metadata
            .owner_references
            .as_deref()
            .is_some_and(|owners| {
                owners.iter().any(|owner| {
                    owner.api_version == "clickhouse.com/v1alpha1"
                        && owner.kind == "ClickHouseCluster"
                        && owner.name == self.cluster_name
                })
            });
        ensure!(
            owned_by_cluster,
            "Secret {}/{} is not owned by ClickHouseCluster {}",
            self.namespace,
            secret_name,
            self.cluster_name
        );
        let password = secret
            .data
            .as_ref()
            .and_then(|data| data.get(MANAGEMENT_PASSWORD_KEY))
            .context("ClickHouse operator Secret is missing management-password")?;
        String::from_utf8(password.0.clone())
            .context("ClickHouse operator management-password is not valid UTF-8")
    }

    async fn non_replicated_tables_on_replica(
        &self,
        replica: u32,
        password: &str,
    ) -> Result<Vec<NonReplicatedTable>> {
        let request = http::Request::post(self.replica_management_proxy_path(replica))
            .header("content-type", "text/plain")
            .header("x-clickhouse-user", "operator")
            .header("x-clickhouse-key", password)
            .body(NON_REPLICATED_TABLES_QUERY.as_bytes().to_vec())
            .context("failed to build ClickHouse table inspection request")?;
        let body = tokio::time::timeout(
            Duration::from_secs(10),
            self.client.request_text(request),
        )
        .await
        .with_context(|| format!("timed out inspecting ClickHouse replica 0-{replica}"))?
        .with_context(|| {
            format!(
                "failed to inspect ClickHouse replica 0-{replica} through the Kubernetes Service proxy"
            )
        })?;
        parse_non_replicated_tables(&body)
            .with_context(|| format!("invalid table inspection response from replica 0-{replica}"))
    }

    async fn table_risk_warnings(&self, request: &ScaleRequest) -> Result<Vec<ScalingWarning>> {
        if request.desired_units == request.current_units {
            return Ok(Vec::new());
        }
        let replicas: Vec<u32> = if request.desired_units < request.current_units {
            vec![request.desired_units]
        } else {
            (0..request.current_units).collect()
        };
        let password = self.management_password().await?;
        let mut affected: BTreeMap<String, Vec<u32>> = BTreeMap::new();
        for replica in replicas {
            for table in self
                .non_replicated_tables_on_replica(replica, &password)
                .await?
            {
                affected
                    .entry(format!(
                        "{}.{} [{}]",
                        table.database, table.name, table.engine
                    ))
                    .or_default()
                    .push(replica);
            }
        }
        Ok(build_table_warnings(request, affected))
    }
}

fn build_table_warnings(
    request: &ScaleRequest,
    affected: BTreeMap<String, Vec<u32>>,
) -> Vec<ScalingWarning> {
    if affected.is_empty() {
        return Vec::new();
    }
    let affected_resources = affected
        .into_iter()
        .map(|(table, replicas)| {
            let replicas = replicas
                .into_iter()
                .map(|replica| format!("0-{replica}"))
                .collect::<Vec<_>>()
                .join(", ");
            format!("{table} on replica(s) {replicas}")
        })
        .collect();

    let (code, message) = if request.desired_units > request.current_units {
        (
            "NonReplicatedTablesNotCopiedOnScaleUp",
            "ClickHouse will create the new replica, but data in these non-replicated tables is not automatically copied to it",
        )
    } else {
        (
            "NonReplicatedTableDataLossOnScaleDown",
            "ClickHouse will remove the retiring replica without copying these non-replicated tables; data held only there will be lost from the active cluster",
        )
    };
    vec![ScalingWarning {
        code: code.into(),
        message: message.into(),
        affected_resources,
    }]
}

fn parse_non_replicated_tables(body: &str) -> Result<Vec<NonReplicatedTable>> {
    body.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).map_err(anyhow::Error::from))
        .collect()
}

fn replica_management_proxy_path(namespace: &str, cluster_name: &str, replica: u32) -> String {
    format!(
        "/api/v1/namespaces/{namespace}/services/http:{cluster_name}-clickhouse-internal-0-{replica}:management-http/proxy/"
    )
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
        Self::validate_single_shard(&cluster)?;
        let pods = Api::<Pod>::namespaced(self.client.clone(), &self.namespace)
            .list(&ListParams::default().labels(&self.pod_label_selector))
            .await
            .with_context(|| {
                format!(
                    "failed to list Pods for ClickHouseCluster {}/{}",
                    self.namespace, self.cluster_name
                )
            })?;
        Self::observation(
            &cluster,
            &pods.items,
            &self.namespace,
            &self.pod_label_selector,
        )
    }

    async fn scaling_warnings(&self, request: &ScaleRequest) -> Result<Vec<ScalingWarning>> {
        self.table_risk_warnings(request).await
    }

    async fn request_scale(&self, request: &ScaleRequest) -> Result<ScaleRequestOutcome> {
        Self::validate_scale_request(request)?;
        if request.desired_units == request.current_units {
            return Ok(ScaleRequestOutcome::NoChange);
        }

        let mut current_request = request.clone();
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
            current_request.resource_version = cluster
                .metadata
                .resource_version
                .context("ClickHouseCluster metadata.resourceVersion is missing")?;
        }

        if self.mode == ActuationMode::DryRun {
            return Ok(ScaleRequestOutcome::DryRun);
        }

        let updated = self
            .clusters
            .patch(
                &self.cluster_name,
                &PatchParams::default(),
                &Patch::Merge(Self::scale_patch(&current_request)),
            )
            .await
            .with_context(|| {
                format!(
                    "failed to patch ClickHouseCluster {}/{} from {} to {} replicas",
                    self.namespace,
                    self.cluster_name,
                    current_request.current_units,
                    current_request.desired_units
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
            "status": {"conditions": [{"type": "Ready", "status": "True"}]}
        }))
        .unwrap()
    }

    #[test]
    fn waits_for_retiring_pod_deletion_even_when_operator_reports_ready() {
        let cluster = healthy_cluster(2);
        let observe = |pods: &[Pod]| {
            ClickHouseAdapter::observation(&cluster, pods, "lab", "app=analytics-clickhouse")
                .unwrap()
        };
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
            stable.metric_target.pod_names,
            [
                "analytics-clickhouse-0-0-0".into(),
                "analytics-clickhouse-0-1-0".into()
            ]
            .into()
        );
    }

    #[test]
    fn requires_ready_pods_for_every_expected_replica() {
        let cluster = healthy_cluster(2);
        let pending = |pods: &[Pod]| {
            ClickHouseAdapter::observation(&cluster, pods, "lab", "app=test")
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
                ClickHouseAdapter::observation(cluster, &[pod(0), pod(1)], "lab", "app=test")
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
    fn parses_non_replicated_table_inventory() {
        let tables = parse_non_replicated_tables(
            r#"{"database":"default","name":"orders","engine":"MergeTree"}
{"database":"analytics","name":"cache","engine":"Memory"}
"#,
        )
        .unwrap();
        assert_eq!(
            tables,
            vec![
                NonReplicatedTable {
                    database: "default".into(),
                    name: "orders".into(),
                    engine: "MergeTree".into(),
                },
                NonReplicatedTable {
                    database: "analytics".into(),
                    name: "cache".into(),
                    engine: "Memory".into(),
                },
            ]
        );
    }

    #[test]
    fn table_query_excludes_system_replication_and_metadata_only_tables() {
        assert!(NON_REPLICATED_TABLES_QUERY.contains("has_own_data = 1"));
        assert!(NON_REPLICATED_TABLES_QUERY.contains("engine NOT LIKE 'Replicated%'"));
        assert!(NON_REPLICATED_TABLES_QUERY.contains("database NOT IN"));
    }

    #[test]
    fn management_query_uses_the_kubernetes_service_proxy() {
        assert_eq!(
            replica_management_proxy_path("clickhouse-lab", "analytics", 3),
            "/api/v1/namespaces/clickhouse-lab/services/http:analytics-clickhouse-internal-0-3:management-http/proxy/"
        );
    }

    #[test]
    fn warning_explains_scale_up_and_scale_down_risks() {
        let affected = BTreeMap::from([("default.orders [MergeTree]".into(), vec![0, 1])]);
        let up = build_table_warnings(&request(2, 3, 6), affected.clone());
        assert_eq!(up[0].code, "NonReplicatedTablesNotCopiedOnScaleUp");
        assert_eq!(
            up[0].affected_resources,
            vec!["default.orders [MergeTree] on replica(s) 0-0, 0-1"]
        );

        let down = build_table_warnings(&request(2, 1, 6), affected);
        assert_eq!(down[0].code, "NonReplicatedTableDataLossOnScaleDown");
        assert!(down[0].message.contains("will be lost"));
    }

    #[tokio::test]
    #[ignore = "requires a live Kubernetes context and ClickHouse operator cluster"]
    async fn live_service_proxy_reads_non_replicated_tables() {
        let namespace =
            std::env::var("CLICKHOUSE_TEST_NAMESPACE").unwrap_or_else(|_| "clickhouse-lab".into());
        let cluster =
            std::env::var("CLICKHOUSE_TEST_CLUSTER").unwrap_or_else(|_| "analytics".into());
        let client = KubernetesClient::try_default().await.unwrap();
        let adapter = ClickHouseAdapter::new(
            client,
            namespace,
            &cluster,
            format!("app={cluster}-clickhouse"),
            ActuationMode::DryRun,
            false,
        );
        let password = adapter.management_password().await.unwrap();
        let tables = adapter
            .non_replicated_tables_on_replica(0, &password)
            .await
            .unwrap();

        assert!(
            tables
                .iter()
                .all(|table| !table.engine.starts_with("Replicated"))
        );
    }
}
