use anyhow::Result;
use async_trait::async_trait;

use crate::adapter::MetricTarget;

#[derive(Clone, Debug, PartialEq)]
pub struct WorkloadMetrics {
    pub replicas: Vec<ReplicaMetrics>,
    pub analysis: std::collections::BTreeMap<String, crate::crd::WorkloadAnalysis>,
    pub replication_issues: std::collections::BTreeMap<String, String>,
    pub sampled_units: u32,
    pub total_cpu_millis: f64,
    pub observed_at: String,
}

#[async_trait]
pub trait MetricsProvider: Send + Sync {
    async fn collect(&self, target: &MetricTarget) -> Result<WorkloadMetrics>;
}

#[derive(Clone, Debug, PartialEq)]
pub struct ReplicaMetrics {
    pub pod: String,
    pub shard: String,
    pub replica: String,
    pub cpu_millis: f64,
    pub memory_bytes: f64,
    pub memory_percent: Option<f64>,
    pub executing_queries: f64,
    pub observed_at: chrono::DateTime<chrono::Utc>,
}

/// Stable classification across providers. Preserve detailed context in the error chain.
#[derive(Debug, thiserror::Error)]
pub enum MetricFailure {
    #[error("stale metric observation")]
    Stale,
    #[error("incomplete metric observation")]
    Incomplete,
    #[error("metric source unavailable")]
    Unavailable,
    #[error("invalid metric observation")]
    Invalid,
}
