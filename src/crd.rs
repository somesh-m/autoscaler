mod decision;
pub use decision::*;
mod scaling;
pub use scaling::*;
use std::{str::FromStr, time::Duration};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use cron::Schedule;
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

pub const API_GROUP: &str = "autoscaling.example.io";
pub const API_VERSION: &str = "v1alpha1";
pub const MIN_RECONCILE_INTERVAL_SECONDS: u32 = 5;
pub const MAX_RECONCILE_INTERVAL_SECONDS: u32 = 3600;
pub const MIN_METRIC_MAX_AGE_SECONDS: u32 = 5;
pub const MAX_METRIC_MAX_AGE_SECONDS: u32 = 3600;

#[derive(CustomResource, Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[kube(
    group = "autoscaling.example.io",
    version = "v1alpha1",
    kind = "DatabaseAutoscaler",
    plural = "databaseautoscalers",
    shortname = "dba",
    namespaced,
    status = "DatabaseAutoscalerStatus",
    validation = "self.spec.minReplicas <= self.spec.maxReplicas",
    validation = "self.spec.targetRef.apiVersion == 'clickhouse.com/v1alpha1' && self.spec.targetRef.kind == 'ClickHouseCluster'",
    validation = "!has(self.spec.scheduledScaling) || !has(self.spec.scheduledScaling.windows) || self.spec.scheduledScaling.windows.all(window, window.replicas >= self.spec.minReplicas && window.replicas <= self.spec.maxReplicas)",
    validation = "!has(self.spec.scheduledScaling) || !self.spec.scheduledScaling.enabled || (has(self.spec.scheduledScaling.windows) && size(self.spec.scheduledScaling.windows) > 0)"
)]
#[serde(rename_all = "camelCase")]
pub struct DatabaseAutoscalerSpec {
    pub target_ref: TargetReference,
    #[schemars(with = "i32", range(min = 1))]
    pub min_replicas: u32,
    #[schemars(with = "i32", range(min = 1))]
    pub max_replicas: u32,
    /// Multi-shard writes require both Apply and an explicit symmetric strategy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replica_scaling: Option<ReplicaScaling>,
    #[serde(default)]
    pub scale_up: ScaleUpSpec,
    #[serde(default)]
    pub workload_analysis: AnalysisSpec,
    pub metrics: MetricsSpec,
    #[serde(default = "default_reconcile_interval_seconds")]
    #[schemars(with = "i32", range(min = 5, max = 3600))]
    pub reconcile_interval_seconds: u32,
    #[serde(default)]
    pub mode: OperationMode,
    #[serde(default)]
    pub scale_down: ScaleDownSpec,
    #[serde(default)]
    pub traffic_management: TrafficSpec,
    #[serde(default)]
    pub scheduled_scaling: ScheduledScalingSpec,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TargetReference {
    pub api_version: String,
    pub kind: String,
    #[schemars(length(min = 1))]
    pub name: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct MetricsSpec {
    pub cpu: CpuMetricSpec,
    #[serde(default)]
    pub workload: WorkloadSpec,
    #[serde(default)]
    pub latency: LatencySpec,
    #[serde(default)]
    pub replication: ReplicationSpec,
    #[serde(default)]
    pub table_inventory: InventorySpec,
    #[serde(default)]
    pub memory: MemorySpec,
    #[serde(default)]
    pub concurrency: ConcurrencySpec,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct CpuMetricSpec {
    #[schemars(range(min = 0.000_001))]
    pub target_millicores: f64,
    #[serde(default = "default_metric_max_age_seconds")]
    #[schemars(with = "i32", range(min = 5, max = 3600))]
    pub max_age_seconds: u32,
    #[serde(default = "scaling::hundred")]
    #[schemars(with = "i32", range(min = 100))]
    pub scale_up_threshold_percent: u32,
    #[serde(default = "scaling::hundred")]
    #[schemars(with = "i32", range(min = 1, max = 100))]
    pub scale_down_threshold_percent: u32,
    #[serde(default = "scaling::two")]
    #[schemars(range(min = 1.0))]
    pub max_skew_ratio: f64,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ScaleDownSpec {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_scale_down_stabilization_seconds")]
    #[schemars(with = "i32", range(min = 30, max = 86400))]
    pub stabilization_window_seconds: u32,
    #[serde(default = "default_scale_down_cooldown_seconds")]
    #[schemars(with = "i32", range(min = 30, max = 86400))]
    pub cooldown_seconds: u32,
}

impl Default for ScaleDownSpec {
    fn default() -> Self {
        Self {
            enabled: false,
            stabilization_window_seconds: default_scale_down_stabilization_seconds(),
            cooldown_seconds: default_scale_down_cooldown_seconds(),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub enum OperationMode {
    #[default]
    Observe,
    Apply,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ScalingWindow {
    /// Standard five-field cron expression interpreted in UTC.
    pub schedule: String,
    #[schemars(with = "i32", range(min = 1))]
    pub replicas: u32,
    #[schemars(with = "i32", range(min = 1, max = 86400))]
    pub duration_seconds: u32,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ScheduledScalingSpec {
    /// Enable UTC replica floors. CPU-based scaling remains active when disabled.
    #[serde(default)]
    pub enabled: bool,
    /// Overlapping windows use the highest active replica floor.
    #[serde(default)]
    pub windows: Vec<ScalingWindow>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DatabaseAutoscalerStatus {
    pub decision: Option<ScalingDecision>,
    pub traffic: Option<TrafficStatus>,
    pub scaling_strategy: Option<Strategy>,
    pub target_uid: Option<String>,
    #[serde(default)]
    pub shards: Vec<ShardStatus>,
    pub total_configured_replicas: Option<i64>,
    pub total_healthy_replicas: Option<i64>,
    pub total_recommended_replicas: Option<i64>,
    pub total_planned_replicas: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Option<i32>")]
    pub current_configured_replicas: Option<u32>,
    #[schemars(with = "Option<i32>")]
    pub observed_replicas: Option<u32>,
    #[schemars(with = "Option<i32>")]
    pub healthy_replicas: Option<u32>,
    // Explicit null clears stale recommendations on observation-only targets.
    #[schemars(with = "Option<i32>")]
    pub recommended_replicas: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_cpu_millicores: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_metric_observation_time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_scaling_request_time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
    // A merge patch must send null to remove a previous stabilization timestamp.
    pub low_load_since: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub operation_journal: Vec<ScalingOperation>,
    // A merge patch must send [] to clear warnings from a previous reconciliation.
    #[serde(default)]
    pub warnings: Vec<AutoscalerWarning>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<AutoscalerCondition>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ScalingOperation {
    /// Frozen at planning. Never reconstructed from a subsequent policy.
    pub snapshot: Option<DecisionSnapshot>,
    pub timeline: Option<OperationTimeline>,
    #[serde(default)]
    pub strategy: Strategy,
    #[serde(default)]
    pub changes: Vec<ShardChange>,
    pub target_uid: Option<String>,
    pub policy_generation: Option<i64>,
    pub id: String,
    pub direction: ScalingDirection,
    #[schemars(with = "i32")]
    pub from_replicas: u32,
    #[schemars(with = "i32")]
    pub desired_replicas: u32,
    pub reason: String,
    pub phase: ScalingOperationPhase,
    pub created_at: String,
    pub updated_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub accepted_resource_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_cpu_millicores: Option<f64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<AutoscalerWarning>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct AutoscalerWarning {
    pub code: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub affected_resources: Vec<String>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub enum ScalingDirection {
    ScaleUp,
    ScaleDown,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub enum ScalingOperationPhase {
    Planned,
    Converging,
    Succeeded,
    Failed,
    Cancelled,
}

impl ScalingOperationPhase {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Cancelled)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct AutoscalerCondition {
    #[serde(rename = "type")]
    pub condition_type: String,
    pub status: String,
    pub reason: String,
    pub message: String,
    pub observed_generation: i64,
    pub last_transition_time: String,
}

pub fn default_reconcile_interval_seconds() -> u32 {
    30
}

pub fn default_metric_max_age_seconds() -> u32 {
    60
}

pub fn default_scale_down_stabilization_seconds() -> u32 {
    300
}

pub fn default_scale_down_cooldown_seconds() -> u32 {
    300
}

impl DatabaseAutoscalerSpec {
    pub fn validate(&self) -> Result<()> {
        self.validate_scaling()?;
        ensure!(self.min_replicas > 0, "minReplicas must be positive");
        ensure!(
            self.min_replicas <= self.max_replicas,
            "minReplicas must not exceed maxReplicas"
        );
        ensure!(
            self.metrics.cpu.target_millicores.is_finite()
                && self.metrics.cpu.target_millicores > 0.0,
            "metrics.cpu.targetMillicores must be finite and positive"
        );
        ensure!(
            (MIN_METRIC_MAX_AGE_SECONDS..=MAX_METRIC_MAX_AGE_SECONDS)
                .contains(&self.metrics.cpu.max_age_seconds),
            "metrics.cpu.maxAgeSeconds must be between {MIN_METRIC_MAX_AGE_SECONDS} and {MAX_METRIC_MAX_AGE_SECONDS}"
        );
        ensure!(
            (30..=86400).contains(&self.scale_down.stabilization_window_seconds),
            "scaleDown.stabilizationWindowSeconds must be between 30 and 86400"
        );
        ensure!(
            (30..=86400).contains(&self.scale_down.cooldown_seconds),
            "scaleDown.cooldownSeconds must be between 30 and 86400"
        );
        ensure!(
            (MIN_RECONCILE_INTERVAL_SECONDS..=MAX_RECONCILE_INTERVAL_SECONDS)
                .contains(&self.reconcile_interval_seconds),
            "reconcileIntervalSeconds must be between {MIN_RECONCILE_INTERVAL_SECONDS} and {MAX_RECONCILE_INTERVAL_SECONDS}"
        );
        ensure!(
            self.target_ref.api_version == "clickhouse.com/v1alpha1"
                && self.target_ref.kind == "ClickHouseCluster",
            "unsupported targetRef: expected clickhouse.com/v1alpha1 ClickHouseCluster"
        );
        ensure!(
            !self.target_ref.name.trim().is_empty(),
            "targetRef.name must not be empty"
        );

        ensure!(
            !self.scheduled_scaling.enabled || !self.scheduled_scaling.windows.is_empty(),
            "scheduledScaling requires at least one window when enabled"
        );
        for window in &self.scheduled_scaling.windows {
            ensure!(
                (self.min_replicas..=self.max_replicas).contains(&window.replicas),
                "scheduledScaling replicas must be within minReplicas and maxReplicas"
            );
            ensure!(
                window.duration_seconds > 0
                    && window.duration_seconds <= MAX_RECONCILE_INTERVAL_SECONDS * 24,
                "scheduledScaling durationSeconds must be between 1 and 86400"
            );
            parse_five_field_schedule(&window.schedule).with_context(|| {
                format!("invalid scheduledScaling schedule {:?}", window.schedule)
            })?;
        }
        Ok(())
    }

    pub fn reconcile_interval(&self) -> Duration {
        Duration::from_secs(u64::from(self.reconcile_interval_seconds))
    }

    pub fn active_scheduled_replicas(&self, now: DateTime<Utc>) -> Result<Option<u32>> {
        if !self.scheduled_scaling.enabled {
            return Ok(None);
        }
        let mut floor = None;
        for window in &self.scheduled_scaling.windows {
            let schedule = parse_five_field_schedule(&window.schedule)?;
            let start = now - chrono::Duration::seconds(i64::from(window.duration_seconds));
            let active = schedule
                .after(&start)
                .take_while(|time| *time <= now)
                .next()
                .is_some();
            if active {
                floor = Some(
                    floor.map_or(window.replicas, |current: u32| current.max(window.replicas)),
                );
            }
        }
        Ok(floor)
    }
}

fn parse_five_field_schedule(expression: &str) -> Result<Schedule> {
    ensure!(
        expression.split_whitespace().count() == 5,
        "cron expression must contain exactly five fields"
    );
    Schedule::from_str(&format!("0 {expression}")).map_err(anyhow::Error::from)
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use kube::CustomResourceExt;

    use super::*;

    fn spec() -> DatabaseAutoscalerSpec {
        DatabaseAutoscalerSpec {
            target_ref: TargetReference {
                api_version: "clickhouse.com/v1alpha1".into(),
                kind: "ClickHouseCluster".into(),
                name: "analytics".into(),
            },
            min_replicas: 3,
            max_replicas: 5,
            replica_scaling: None,
            scale_up: Default::default(),
            workload_analysis: Default::default(),
            metrics: MetricsSpec {
                memory: Default::default(),
                concurrency: Default::default(),
                table_inventory: Default::default(),
                replication: Default::default(),
                workload: Default::default(),
                latency: Default::default(),
                cpu: CpuMetricSpec {
                    scale_up_threshold_percent: 100,
                    scale_down_threshold_percent: 100,
                    max_skew_ratio: 2.,
                    target_millicores: 600.0,
                    max_age_seconds: 60,
                },
            },
            reconcile_interval_seconds: 15,
            mode: OperationMode::Observe,
            scale_down: ScaleDownSpec::default(),
            traffic_management: Default::default(),
            scheduled_scaling: Default::default(),
        }
    }

    #[test]
    fn serializes_the_public_api_shape() {
        let resource = DatabaseAutoscaler::new("analytics-autoscaler", spec());
        let yaml = serde_yaml::to_string(&resource).unwrap();
        assert!(yaml.contains("apiVersion: autoscaling.example.io/v1alpha1"));
        assert!(yaml.contains("kind: DatabaseAutoscaler"));
        assert!(yaml.contains("targetMillicores: 600.0"));
        assert!(yaml.contains("maxAgeSeconds: 60"));
        assert!(yaml.contains("mode: Observe"));
        assert!(yaml.contains("scaleDown:"));
        assert!(yaml.contains("scheduledScaling:"));
        assert!(!yaml.contains("preScale:"));
        assert!(yaml.contains("enabled: false"));
    }

    #[test]
    fn example_manifest_deserializes_and_validates() {
        let resource: DatabaseAutoscaler = serde_yaml::from_str(include_str!(
            "../manifests/example-clickhouse-autoscaler.yaml"
        ))
        .unwrap();
        assert_eq!(resource.spec.target_ref.name, "analytics");
        assert_eq!(resource.spec.scheduled_scaling.windows.len(), 1);
        resource.spec.validate().unwrap();
    }

    #[test]
    fn generated_crd_has_status_and_openapi_schema() {
        let crd = serde_json::to_value(DatabaseAutoscaler::crd()).unwrap();
        assert_eq!(crd["spec"]["scope"], "Namespaced");
        assert_eq!(crd["spec"]["versions"][0]["name"], "v1alpha1");
        assert!(crd["spec"]["versions"][0]["subresources"]["status"].is_object());
        assert!(crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"].is_object());
        assert!(
            crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["status"]
                ["properties"]["warnings"]
                .is_object()
        );
        assert!(
            crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["status"]
                ["properties"]["operationJournal"]["items"]["properties"]["warnings"]
                .is_object()
        );
    }

    #[test]
    fn validates_configuration() {
        assert!(spec().validate().is_ok());

        let mut invalid = spec();
        invalid.min_replicas = 6;
        assert!(invalid.validate().is_err());

        let mut invalid = spec();
        invalid.metrics.cpu.target_millicores = 0.0;
        assert!(invalid.validate().is_err());

        let mut invalid = spec();
        invalid.target_ref.kind = "StatefulSet".into();
        assert!(invalid.validate().is_err());

        let mut invalid = spec();
        invalid.reconcile_interval_seconds = 1;
        assert!(invalid.validate().is_err());

        let mut invalid = spec();
        invalid.metrics.cpu.max_age_seconds = 1;
        assert!(invalid.validate().is_err());

        let mut invalid = spec();
        invalid.scale_down.stabilization_window_seconds = 1;
        assert!(invalid.validate().is_err());
    }

    #[test]
    fn scheduled_scaling_is_opt_in_and_uses_the_highest_active_utc_floor() {
        let mut configured = spec();
        configured.scheduled_scaling.windows.push(ScalingWindow {
            schedule: "0 8 * * *".into(),
            replicas: 5,
            duration_seconds: 3600,
        });
        configured.validate().unwrap();

        let during = Utc.with_ymd_and_hms(2026, 12, 22, 8, 30, 0).unwrap();
        let after = Utc.with_ymd_and_hms(2026, 12, 22, 9, 0, 0).unwrap();
        assert_eq!(configured.active_scheduled_replicas(during).unwrap(), None);
        configured.scheduled_scaling.enabled = true;
        configured.scheduled_scaling.windows.push(ScalingWindow {
            schedule: "0 8 * * *".into(),
            replicas: 4,
            duration_seconds: 3600,
        });
        assert_eq!(
            configured.active_scheduled_replicas(during).unwrap(),
            Some(5)
        );
        assert_eq!(configured.active_scheduled_replicas(after).unwrap(), None);
    }

    #[test]
    fn scheduled_scaling_defaults_and_validation() {
        let mut value = serde_json::to_value(spec()).unwrap();
        value.as_object_mut().unwrap().remove("scheduledScaling");
        let mut configured: DatabaseAutoscalerSpec = serde_json::from_value(value).unwrap();
        assert!(!configured.scheduled_scaling.enabled);
        configured.scheduled_scaling.enabled = true;
        assert!(configured.validate().is_err());
        configured.scheduled_scaling.windows.push(ScalingWindow {
            schedule: "invalid".into(),
            replicas: 5,
            duration_seconds: 60,
        });
        assert!(configured.validate().is_err());
        configured.scheduled_scaling.windows[0].schedule = "0 8 * * *".into();
        configured.scheduled_scaling.windows[0].replicas = 6;
        assert!(configured.validate().is_err());
    }
}
