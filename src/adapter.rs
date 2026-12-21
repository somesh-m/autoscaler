use anyhow::Result;
use async_trait::async_trait;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetricTarget {
    pub namespace: String,
    pub label_selector: String,
    pub expected_units: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Observation {
    pub configured_units: u32,
    pub resource_version: String,
    pub metric_target: MetricTarget,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ScaleRequest {
    pub current_units: u32,
    pub desired_units: u32,
    pub max_units: u32,
    pub total_cpu_millis: f64,
    pub resource_version: String,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScaleRequestOutcome {
    DryRun,
    NoChange,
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
    async fn request_scale(&self, request: &ScaleRequest) -> Result<ScaleRequestOutcome>;
}
