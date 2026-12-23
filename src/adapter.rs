use std::collections::BTreeMap;

use anyhow::Result;
use async_trait::async_trait;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetricTarget {
    pub namespace: String,
    pub pods: BTreeMap<String, PodIdentity>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PodIdentity {
    pub ip: String,
    pub started_at: i64,
    pub labels: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Observation {
    pub shards: BTreeMap<String, ShardState>,
    pub target_uid: Option<String>,
    pub configured_units: u32,
    pub observed_units: Option<u32>,
    pub healthy_units: Option<u32>,
    /// The adapter can report metrics but cannot safely resize this topology.
    pub observation_only_reason: Option<String>,
    pub operation_in_progress: bool,
    pub resource_version: String,
    pub metric_target: MetricTarget,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ScaleRequest {
    pub current_units: u32,
    pub desired_units: u32,
    pub min_units: u32,
    pub max_units: u32,
    pub total_cpu_millis: f64,
    pub resource_version: String,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScalingWarning {
    pub code: String,
    pub message: String,
    pub affected_resources: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScaleRequestOutcome {
    DryRun,
    NoChange,
    Blocked { reason: String },
    Applied { resource_version: String },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActuationMode {
    DryRun,
    Apply,
}

#[async_trait]
pub trait ScalingAdapter: Send + Sync {
    fn name(&self) -> &'static str;
    async fn observe(&self) -> Result<Observation>;
    async fn scaling_warnings(
        &self,
        _request: &ScaleRequest,
        _target: &MetricTarget,
    ) -> Result<Vec<ScalingWarning>> {
        Ok(Vec::new())
    }
    async fn request_scale(&self, request: &ScaleRequest) -> Result<ScaleRequestOutcome>;
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShardState {
    pub configured: u32,
    pub observed: u32,
    pub healthy: u32,
}
