use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use chrono::DateTime;
use kube::{
    Api, Client,
    api::{ApiResource, DynamicObject, GroupVersionKind, ListParams},
};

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

pub struct KubernetesMetricsProvider {
    client: Client,
}

impl KubernetesMetricsProvider {
    pub fn new(client: Client) -> Self {
        Self { client }
    }
}

#[async_trait]
impl MetricsProvider for KubernetesMetricsProvider {
    async fn collect(&self, target: &MetricTarget) -> Result<WorkloadMetrics> {
        let gvk = GroupVersionKind::gvk("metrics.k8s.io", "v1beta1", "PodMetrics");
        let resource = ApiResource::from_gvk_with_plural(&gvk, "pods");
        let metrics: Api<DynamicObject> =
            Api::namespaced_with(self.client.clone(), &target.namespace, &resource);
        let params = ListParams::default().labels(&target.label_selector);
        let pods = metrics.list(&params).await.with_context(|| {
            format!(
                "failed to collect pod metrics in {} for selector {}",
                target.namespace, target.label_selector
            )
        })?;

        aggregate_metrics(target, &pods.items)
    }
}

fn aggregate_metrics(target: &MetricTarget, pods: &[DynamicObject]) -> Result<WorkloadMetrics> {
    let mut missing = target.pod_names.clone();
    ensure!(!missing.is_empty(), "no live pods to sample");
    let mut total_cpu_millis = 0.0;
    let mut observed_at = None;
    for pod in pods {
        let pod_name = pod
            .metadata
            .name
            .as_deref()
            .context("pod metric has no name")?;
        // Metrics Server can still list a retired Pod after it disappears from the core API.
        if !target.pod_names.contains(pod_name) {
            continue;
        }
        ensure!(
            missing.remove(pod_name),
            "duplicate metric for pod {pod_name}"
        );
        let timestamp = pod.data["timestamp"]
            .as_str()
            .with_context(|| format!("metric timestamp missing for pod {pod_name}"))?;
        let timestamp = DateTime::parse_from_rfc3339(timestamp)
            .with_context(|| format!("invalid metric timestamp for pod {pod_name}"))?;
        observed_at = Some(timestamp.min(observed_at.unwrap_or(timestamp)));
        let containers = pod.data["containers"]
            .as_array()
            .filter(|containers| !containers.is_empty())
            .with_context(|| format!("container metrics missing for pod {pod_name}"))?;
        for container in containers {
            let cpu = container["usage"]["cpu"]
                .as_str()
                .with_context(|| format!("CPU metric missing for pod {pod_name}"))?;
            total_cpu_millis += cpu_to_millicores(cpu)
                .with_context(|| format!("invalid CPU metric for pod {pod_name}"))?;
        }
    }

    ensure!(
        missing.is_empty(),
        "metric sample is incomplete: missing pods {missing:?}"
    );
    Ok(WorkloadMetrics {
        sampled_units: u32::try_from(target.pod_names.len()).context("pod count exceeds u32")?,
        total_cpu_millis,
        observed_at: observed_at
            .context("metric response contained no pod timestamps")?
            .to_rfc3339(),
    })
}

pub fn cpu_to_millicores(value: &str) -> Result<f64> {
    let (number, multiplier) = if let Some(value) = value.strip_suffix('n') {
        (value, 0.000_001)
    } else if let Some(value) = value.strip_suffix('u') {
        (value, 0.001)
    } else if let Some(value) = value.strip_suffix('m') {
        (value, 1.0)
    } else {
        (value, 1000.0)
    };
    let cpu = number.parse::<f64>()? * multiplier;
    ensure!(cpu.is_finite() && cpu >= 0.0, "invalid CPU value");
    Ok(cpu)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_kubernetes_cpu_quantities() {
        assert_eq!(cpu_to_millicores("2").unwrap(), 2000.0);
        assert_eq!(cpu_to_millicores("250m").unwrap(), 250.0);
        assert_eq!(cpu_to_millicores("1200u").unwrap(), 1.2);
        assert_eq!(cpu_to_millicores("500000n").unwrap(), 0.5);
    }

    #[test]
    fn rejects_invalid_cpu_quantities() {
        for value in ["", "invalid", "-1m", "NaN", "inf"] {
            assert!(cpu_to_millicores(value).is_err(), "accepted {value}");
        }
    }

    fn target() -> MetricTarget {
        MetricTarget {
            namespace: "lab".into(),
            label_selector: "app=test".into(),
            pod_names: ["a".into(), "b".into()].into(),
        }
    }

    fn sample(name: &str, timestamp: &str) -> DynamicObject {
        serde_json::from_value(serde_json::json!({
            "metadata": {"name": name},
            "timestamp": timestamp,
            "containers": [{"usage":{"cpu":"200m"}}]
        }))
        .unwrap()
    }

    #[test]
    fn ignores_retired_pods_when_aggregating_cpu_and_freshness() {
        let metrics = aggregate_metrics(
            &target(),
            &[
                sample("a", "2026-12-22T08:00:15Z"),
                sample("retired", "2026-12-22T07:00:00Z"),
                sample("b", "2026-12-22T08:00:00Z"),
            ],
        )
        .unwrap();
        assert_eq!(metrics.sampled_units, 2);
        assert_eq!(metrics.total_cpu_millis, 400.0);
        assert_eq!(metrics.observed_at, "2026-12-22T08:00:00+00:00");
    }

    #[test]
    fn rejects_missing_duplicate_and_empty_live_pod_samples() {
        let pod = |name| sample(name, "2026-12-22T08:00:15Z");
        assert!(aggregate_metrics(&target(), &[pod("a"), pod("retired")]).is_err());
        assert!(aggregate_metrics(&target(), &[pod("a"), pod("a"), pod("b")]).is_err());
        let mut empty = pod("b");
        empty.data["containers"] = serde_json::json!([]);
        assert!(aggregate_metrics(&target(), &[pod("a"), empty]).is_err());
    }
}
