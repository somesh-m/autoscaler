use anyhow::Result;
use async_trait::async_trait;

use crate::adapter::MetricTarget;

#[derive(Clone, Debug, PartialEq)]
pub struct WorkloadMetrics {
    pub sampled_units: u32,
    pub total_cpu_millis: f64,
    pub observed_at: String,
}

#[async_trait]
pub trait MetricsProvider: Send + Sync {
    async fn collect(&self, target: &MetricTarget) -> Result<WorkloadMetrics>;
}
