use anyhow::Result;

use crate::{
    adapter::{ScaleRequest, ScaleRequestOutcome, ScalingAdapter},
    metrics::MetricsProvider,
    policy::ScalingPolicy,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReconcileOutcome {
    NoChange,
    ScaleDownBlocked {
        current: u32,
        desired: u32,
    },
    ScaleRequested {
        current: u32,
        desired: u32,
        outcome: ScaleRequestOutcome,
    },
}

pub struct Controller<A, M> {
    adapter: A,
    metrics: M,
    policy: ScalingPolicy,
}

impl<A: ScalingAdapter, M: MetricsProvider> Controller<A, M> {
    pub fn new(adapter: A, metrics: M, policy: ScalingPolicy) -> Self {
        Self {
            adapter,
            metrics,
            policy,
        }
    }

    pub async fn reconcile_once(&self) -> Result<ReconcileOutcome> {
        let observation = self.adapter.observe().await?;
        let metrics = self.metrics.collect(&observation.metric_target).await?;
        let desired = self.policy.desired_units(metrics.total_cpu_millis)?;
        let current = observation.configured_units;
        let reason = format!(
            "total CPU {:.2}m with a {:.2}m target per unit",
            metrics.total_cpu_millis, self.policy.target_cpu_millis_per_unit
        );

        println!("Adapter: {}", self.adapter.name());
        println!("Current units: {current}");
        println!("Desired units: {desired}");
        println!("Scaling reason: {reason}");

        if desired == current {
            return Ok(ReconcileOutcome::NoChange);
        }
        if desired < current {
            println!("Scale-down blocked: only scale-up is supported in this milestone.");
            return Ok(ReconcileOutcome::ScaleDownBlocked { current, desired });
        }

        let outcome = self
            .adapter
            .request_scale(&ScaleRequest {
                current_units: current,
                desired_units: desired,
                max_units: self.policy.max_units,
                total_cpu_millis: metrics.total_cpu_millis,
                resource_version: observation.resource_version,
                reason,
            })
            .await?;
        println!("Scale request result: {outcome:?}");
        Ok(ReconcileOutcome::ScaleRequested {
            current,
            desired,
            outcome,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        adapter::{MetricTarget, Observation},
        metrics::WorkloadMetrics,
    };
    use anyhow::bail;
    use async_trait::async_trait;
    use std::sync::Mutex;

    struct FakeAdapter {
        current: u32,
        requests: Mutex<Vec<ScaleRequest>>,
    }

    #[async_trait]
    impl ScalingAdapter for FakeAdapter {
        fn name(&self) -> &'static str {
            "fake"
        }
        async fn observe(&self) -> Result<Observation> {
            Ok(Observation {
                configured_units: self.current,
                resource_version: "123".into(),
                metric_target: MetricTarget {
                    namespace: "test".into(),
                    label_selector: "app=test".into(),
                    expected_units: self.current,
                },
            })
        }
        async fn request_scale(&self, request: &ScaleRequest) -> Result<ScaleRequestOutcome> {
            self.requests.lock().unwrap().push(request.clone());
            Ok(ScaleRequestOutcome::DryRun)
        }
    }

    struct FakeMetrics(Result<WorkloadMetrics, &'static str>);
    #[async_trait]
    impl MetricsProvider for FakeMetrics {
        async fn collect(&self, _target: &MetricTarget) -> Result<WorkloadMetrics> {
            match &self.0 {
                Ok(metrics) => Ok(metrics.clone()),
                Err(message) => bail!(*message),
            }
        }
    }

    fn policy() -> ScalingPolicy {
        ScalingPolicy {
            min_units: 2,
            max_units: 6,
            target_cpu_millis_per_unit: 700.0,
        }
    }

    struct FailingAdapter;

    #[async_trait]
    impl ScalingAdapter for FailingAdapter {
        fn name(&self) -> &'static str {
            "failing"
        }

        async fn observe(&self) -> Result<Observation> {
            Ok(Observation {
                configured_units: 3,
                resource_version: "123".into(),
                metric_target: MetricTarget {
                    namespace: "test".into(),
                    label_selector: "app=test".into(),
                    expected_units: 3,
                },
            })
        }

        async fn request_scale(&self, _request: &ScaleRequest) -> Result<ScaleRequestOutcome> {
            bail!("Kubernetes API rejected the patch")
        }
    }

    #[tokio::test]
    async fn high_load_requests_a_dry_run_scale_up() {
        let controller = Controller::new(
            FakeAdapter {
                current: 3,
                requests: Mutex::new(Vec::new()),
            },
            FakeMetrics(Ok(WorkloadMetrics {
                sampled_units: 3,
                total_cpu_millis: 2998.58,
            })),
            policy(),
        );
        assert_eq!(
            controller.reconcile_once().await.unwrap(),
            ReconcileOutcome::ScaleRequested {
                current: 3,
                desired: 5,
                outcome: ScaleRequestOutcome::DryRun,
            }
        );
        assert_eq!(controller.adapter.requests.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn low_load_never_requests_scale_down() {
        let controller = Controller::new(
            FakeAdapter {
                current: 3,
                requests: Mutex::new(Vec::new()),
            },
            FakeMetrics(Ok(WorkloadMetrics {
                sampled_units: 3,
                total_cpu_millis: 500.0,
            })),
            policy(),
        );
        assert_eq!(
            controller.reconcile_once().await.unwrap(),
            ReconcileOutcome::ScaleDownBlocked {
                current: 3,
                desired: 2
            }
        );
        assert!(controller.adapter.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn equal_desired_and_current_units_avoids_a_redundant_request() {
        let controller = Controller::new(
            FakeAdapter {
                current: 3,
                requests: Mutex::new(Vec::new()),
            },
            FakeMetrics(Ok(WorkloadMetrics {
                sampled_units: 3,
                total_cpu_millis: 2100.0,
            })),
            policy(),
        );
        assert_eq!(
            controller.reconcile_once().await.unwrap(),
            ReconcileOutcome::NoChange
        );
        assert!(controller.adapter.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn metric_failure_prevents_a_scale_request() {
        let controller = Controller::new(
            FakeAdapter {
                current: 3,
                requests: Mutex::new(Vec::new()),
            },
            FakeMetrics(Err("metrics unavailable")),
            policy(),
        );
        assert!(controller.reconcile_once().await.is_err());
        assert!(controller.adapter.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn adapter_patch_failure_is_returned_to_the_caller() {
        let controller = Controller::new(
            FailingAdapter,
            FakeMetrics(Ok(WorkloadMetrics {
                sampled_units: 3,
                total_cpu_millis: 2998.58,
            })),
            policy(),
        );

        let error = controller.reconcile_once().await.unwrap_err();
        assert!(error.to_string().contains("Kubernetes API rejected"));
    }
}
