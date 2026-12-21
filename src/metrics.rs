use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use kube::{
    Api, Client,
    api::{ApiResource, DynamicObject, GroupVersionKind, ListParams},
};

use crate::adapter::MetricTarget;

#[derive(Clone, Debug, PartialEq)]
pub struct WorkloadMetrics {
    pub sampled_units: u32,
    pub total_cpu_millis: f64,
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

        let sampled_units = u32::try_from(pods.items.len()).context("pod count exceeds u32")?;
        ensure!(
            sampled_units == target.expected_units,
            "metric sample is incomplete: expected {} units, found {}",
            target.expected_units,
            sampled_units
        );

        let mut total_cpu_millis = 0.0;
        for pod in &pods.items {
            let pod_name = pod.metadata.name.as_deref().unwrap_or("<unknown>");
            let containers = pod.data["containers"]
                .as_array()
                .with_context(|| format!("container metrics missing for pod {pod_name}"))?;
            for container in containers {
                let cpu = container["usage"]["cpu"]
                    .as_str()
                    .with_context(|| format!("CPU metric missing for pod {pod_name}"))?;
                total_cpu_millis += cpu_to_millicores(cpu)
                    .with_context(|| format!("invalid CPU metric for pod {pod_name}"))?;
            }
        }

        Ok(WorkloadMetrics {
            sampled_units,
            total_cpu_millis,
        })
    }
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
}
