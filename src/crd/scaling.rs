//! Replica strategy, configurable thresholds and durable per-shard evidence.
use super::*;

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub enum Strategy {
    #[default]
    Symmetric,
    Asymmetric,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ReplicaScaling {
    pub strategy: Strategy,
}

/// Label Pods with `autoscaling.example.io/traffic` so that a Service selecting
/// `enabled` reaches only replicas that have caught up. Only acts in Apply mode.
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TrafficSpec {
    #[serde(default)]
    pub enabled: bool,
    /// A replica still busy after this returns to service and the reduction is cancelled.
    #[serde(default = "three_hundred")]
    #[schemars(with = "i32", range(min = 30, max = 86400))]
    pub drain_timeout_seconds: u32,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TrafficStatus {
    pub enabled: Vec<String>,
    pub draining: Vec<String>,
    /// Ready Pods that receive no Service traffic yet.
    pub waiting: Vec<TrafficBlocker>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TrafficBlocker {
    pub pod: String,
    pub reason: String,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ScaleUpSpec {
    #[serde(default)]
    #[schemars(with = "i32", range(min = 0, max = 86400))]
    pub stabilization_window_seconds: u32,
    #[serde(default)]
    #[schemars(with = "i32", range(min = 0, max = 86400))]
    pub cooldown_seconds: u32,
    #[schemars(with = "Option<i32>", range(min = 1))]
    pub max_step: Option<u32>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AnalysisSpec {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub mode: AnalysisMode,
    #[serde(default = "five")]
    #[schemars(with = "i32", range(min = 1, max = 20))]
    pub top_tables: u32,
    #[serde(default = "seventy")]
    #[schemars(with = "i32", range(min = 1, max = 100))]
    pub dominant_workload_threshold_percent: u32,
    #[serde(default = "eighty")]
    #[schemars(with = "i32", range(min = 1, max = 100))]
    pub min_attribution_coverage_percent: u32,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub enum AnalysisMode {
    #[default]
    Advisory,
    Enforce,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct WorkloadSpec {
    #[serde(default = "default_metric_max_age_seconds")]
    #[schemars(with = "i32", range(min = 5, max = 3600))]
    pub max_age_seconds: u32,
    #[serde(default = "hundred")]
    #[schemars(with = "i32", range(min = 1))]
    pub min_query_samples: u32,
    #[serde(default = "eighty")]
    #[schemars(with = "i32", range(min = 1, max = 100))]
    pub min_cpu_coverage_percent: u32,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct LatencySpec {
    #[serde(default = "yes")]
    pub enabled: bool,
    #[serde(default = "ninety_five")]
    #[schemars(with = "i32", range(min = 1, max = 99))]
    pub percentile: u32,
    #[serde(default = "five_hundred")]
    #[schemars(with = "i32", range(min = 1))]
    pub threshold_milliseconds: u32,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ReplicationSpec {
    #[serde(default = "ten")]
    #[schemars(with = "i32", range(min = 0))]
    pub max_delay_seconds: u32,
    #[serde(default = "hundred")]
    #[schemars(with = "i32", range(min = 0))]
    pub max_queue_size: u32,
    #[serde(default = "fifty")]
    #[schemars(with = "i32", range(min = 0))]
    pub max_inserts_in_queue: u32,
    #[serde(default = "default_metric_max_age_seconds")]
    #[schemars(with = "i32", range(min = 5, max = 3600))]
    pub max_age_seconds: u32,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct InventorySpec {
    #[serde(default = "default_metric_max_age_seconds")]
    #[schemars(with = "i32", range(min = 5, max = 3600))]
    pub max_age_seconds: u32,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct MemorySpec {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "eighty")]
    #[schemars(with = "i32", range(min = 1, max = 100))]
    pub target_utilization_percent: u32,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ConcurrencySpec {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "ten")]
    #[schemars(with = "i32", range(min = 1))]
    pub target_queries_per_replica: u32,
}

fn yes() -> bool {
    true
}
fn five() -> u32 {
    5
}
fn ten() -> u32 {
    10
}
fn fifty() -> u32 {
    50
}
fn seventy() -> u32 {
    70
}
fn eighty() -> u32 {
    80
}
fn ninety_five() -> u32 {
    95
}
pub(super) fn hundred() -> u32 {
    100
}
pub(super) fn two() -> f64 {
    2.
}
fn three_hundred() -> u32 {
    300
}
fn five_hundred() -> u32 {
    500
}

// Use the same field defaults for omitted blocks and partial YAML blocks.
macro_rules! defaults {
    ($($ty:ty),+) => {$(impl Default for $ty {
        fn default()->Self { serde_json::from_value(serde_json::json!({})).expect("valid block defaults") }
    })+};
}
defaults!(
    TrafficSpec,
    AnalysisSpec,
    WorkloadSpec,
    LatencySpec,
    ReplicationSpec,
    InventorySpec,
    MemorySpec,
    ConcurrencySpec
);

impl DatabaseAutoscalerSpec {
    pub fn strategy(&self) -> Strategy {
        self.replica_scaling
            .as_ref()
            .map(|r| r.strategy)
            .unwrap_or_default()
    }

    pub(super) fn validate_scaling(&self) -> Result<()> {
        let m = &self.metrics;
        let a = &self.workload_analysis;
        ensure!(
            m.cpu.scale_up_threshold_percent >= 100
                && (1..=100).contains(&m.cpu.scale_down_threshold_percent)
                && m.cpu.max_skew_ratio.is_finite()
                && m.cpu.max_skew_ratio >= 1.,
            "invalid CPU thresholds or skew ratio"
        );
        ensure!(
            self.scale_up.max_step != Some(0)
                && self.scale_up.cooldown_seconds <= 86400
                && self.scale_up.stabilization_window_seconds <= 86400,
            "invalid scaleUp step or timing"
        );
        for age in [
            m.workload.max_age_seconds,
            m.replication.max_age_seconds,
            m.table_inventory.max_age_seconds,
        ] {
            ensure!(
                (5..=3600).contains(&age),
                "metric ages must be 5..3600 seconds"
            );
        }
        for pct in [
            m.workload.min_cpu_coverage_percent,
            m.memory.target_utilization_percent,
            a.dominant_workload_threshold_percent,
            a.min_attribution_coverage_percent,
        ] {
            ensure!((1..=100).contains(&pct), "invalid percentage");
        }
        ensure!(
            (1..=99).contains(&m.latency.percentile)
                && m.latency.threshold_milliseconds > 0
                && m.workload.min_query_samples > 0
                && (1..=20).contains(&a.top_tables)
                && m.concurrency.target_queries_per_replica > 0,
            "invalid analysis thresholds"
        );
        ensure!(
            (30..=86400).contains(&self.traffic_management.drain_timeout_seconds),
            "trafficManagement.drainTimeoutSeconds must be between 30 and 86400"
        );
        ensure!(
            a.enabled || a.mode == AnalysisMode::Advisory,
            "workloadAnalysis.mode Enforce requires enabled: true"
        );
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub enum Eligibility {
    Eligible,
    Ineligible,
    #[default]
    Unknown,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TableEvidence {
    pub table: String,
    pub engine: Option<String>,
    pub origin: String,
    pub query_type: String,
    pub cpu_seconds: f64,
    pub cpu_share_percent: Option<f64>,
    pub samples: f64,
    pub cpu_coverage_percent: f64,
    pub latency_ms: Option<f64>,
    pub latency_high: Option<bool>,
    pub eligibility: Eligibility,
    pub reason: String,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WorkloadAnalysis {
    pub eligibility: Eligibility,
    pub reason: String,
    pub window_end_seconds: Option<i64>,
    pub top_tables: Vec<TableEvidence>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ShardStatus {
    pub evidence: Option<ShardEvidence>,
    pub id: String,
    #[schemars(with = "i32")]
    pub configured_replicas: u32,
    #[schemars(with = "i32")]
    pub healthy_replicas: u32,
    #[schemars(with = "i32")]
    pub observed_replicas: u32,
    #[schemars(with = "i32")]
    pub recommended_replicas: u32,
    #[schemars(with = "i32")]
    pub planned_replicas: u32,
    pub observed_cpu_millicores: f64,
    pub cpu_skew_ratio: f64,
    pub observed_at: String,
    pub demand_since: Option<String>,
    pub decision: String,
    pub reason: String,
    pub diagnostics: Vec<String>,
    pub workload_analysis: Option<WorkloadAnalysis>,
    pub replication_issue: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ShardChange {
    pub shard_id: String,
    #[schemars(with = "i32")]
    pub from_replicas: u32,
    #[schemars(with = "i32")]
    pub desired_replicas: u32,
}
