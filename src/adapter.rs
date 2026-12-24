use std::collections::BTreeMap;

use anyhow::{Result, bail};
use async_trait::async_trait;
use chrono::{DateTime, Utc};

use crate::crd::TrafficStatus;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetricTarget {
    pub namespace: String,
    pub pods: BTreeMap<String, PodIdentity>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PodIdentity {
    pub uid: Option<String>,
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
    pub convergence_blockers: Vec<String>,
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

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DrainProgress {
    pub started: bool,
    pub blockers: Vec<String>,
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

    /// Send client traffic to ready replicas that have caught up. Replicas numbered
    /// `retiring_from` and above are left alone. Never stops traffic to a replica.
    async fn admit_traffic(
        &self,
        _target: &MetricTarget,
        _retiring_from: Option<u32>,
    ) -> Result<TrafficStatus> {
        bail!("{} does not support trafficManagement", self.name())
    }
    /// Stop client traffic to the replicas `request` removes and report what still
    /// runs there. `since` is when an earlier call started the drain.
    async fn drain_traffic(
        &self,
        _request: &ScaleRequest,
        _target: &MetricTarget,
        _since: Option<DateTime<Utc>>,
    ) -> Result<DrainProgress> {
        bail!("{} does not support trafficManagement", self.name())
    }
    /// Return drained replicas to service after a reduction is abandoned.
    async fn undrain_traffic(&self, _target: &MetricTarget) -> Result<()> {
        bail!("{} does not support trafficManagement", self.name())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShardState {
    pub configured: u32,
    pub observed: u32,
    pub healthy: u32,
}
