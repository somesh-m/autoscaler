//! Serializable explanations. Old resources and journal entries omit these fields.
use super::*;

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ScalingDecision {
    pub action: DecisionAction,
    pub reason: String,
    pub message: String,
    pub operation_id: Option<String>,
    pub triggering_shards: Vec<String>,
    pub blockers: Vec<String>,
    pub policy: Option<DecisionPolicy>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub enum DecisionAction {
    Hold,
    ScaleUp,
    ScaleDown,
    Wait,
    Error,
}

/// Effective settings when the decision was made, including absolute timer deadlines.
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DecisionPolicy {
    pub target_millicores: f64,
    pub scale_up_threshold_millicores: f64,
    pub scale_down_threshold_millicores: f64,
    pub min_replicas: i64,
    pub max_replicas: i64,
    pub scheduled_floor: Option<i64>,
    pub scale_down_enabled: bool,
    pub scale_up_max_step: Option<i64>,
    pub scale_down_max_step: i64,
    pub scale_up_cooldown_seconds: i64,
    pub scale_down_cooldown_seconds: i64,
    pub scale_up_cooldown_until: Option<String>,
    pub scale_down_cooldown_until: Option<String>,
    pub scale_up_stabilization_seconds: i64,
    pub scale_down_stabilization_seconds: i64,
    pub workload_enforced: bool,
    pub max_metric_age_seconds: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ShardEvidence {
    pub shard_id: String,
    pub observed_at: String,
    pub total_cpu_millicores: f64,
    pub average_cpu_millicores: f64,
    pub utilization_percent: f64,
    pub raw_cpu_replicas: i64,
    pub recommended_replicas: i64,
    /// Per-shard result before applying the topology strategy.
    pub local_planned_replicas: i64,
    pub trigger: String,
    pub blockers: Vec<String>,
    pub eligibility: Option<Eligibility>,
    pub demand_since: Option<String>,
    pub stabilization_until: Option<String>,
    pub stabilization_elapsed_seconds: Option<i64>,
    pub stabilization_remaining_seconds: Option<i64>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DecisionSnapshot {
    pub policy: DecisionPolicy,
    pub triggering_shards: Vec<String>,
    pub shards: Vec<ShardEvidence>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct OperationTimeline {
    pub drain_started_at: Option<String>,
    pub drained_at: Option<String>,
    pub requested_at: Option<String>,
    pub configuration_observed_at: Option<String>,
    pub pods_ready_at: Option<String>,
    pub converged_at: Option<String>,
    pub finished_at: Option<String>,
    pub outcome_reason: Option<String>,
    pub outcome_message: Option<String>,
}
