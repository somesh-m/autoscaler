use std::{future::Future, sync::Mutex, time::Duration};

use anyhow::Result;
use tokio::time::sleep;

use crate::{
    adapter::{ScaleRequest, ScaleRequestOutcome, ScalingAdapter},
    metrics::MetricsProvider,
    policy::ScalingPolicy,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReconcileOutcome {
    NoChange,
    ScaleDownDeferred {
        current: u32,
        desired: u32,
        observed_samples: u32,
        required_samples: u32,
    },
    ScaleRequested {
        current: u32,
        desired: u32,
        outcome: ScaleRequestOutcome,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReconcileLoopConfig {
    pub interval: Duration,
    pub max_error_backoff: Duration,
}

fn error_backoff(base: Duration, maximum: Duration, consecutive_errors: u32) -> Duration {
    let mut delay = base.min(maximum);
    for _ in 1..consecutive_errors {
        delay = delay.saturating_mul(2).min(maximum);
    }
    delay
}

pub struct Controller<A, M> {
    adapter: A,
    metrics: M,
    policy: ScalingPolicy,
    scale_down_state: Mutex<ScaleDownState>,
    required_scale_down_samples: u32,
}

#[derive(Default)]
struct ScaleDownState {
    consecutive_samples: u32,
}

impl<A: ScalingAdapter, M: MetricsProvider> Controller<A, M> {
    pub fn new(adapter: A, metrics: M, policy: ScalingPolicy) -> Self {
        Self {
            adapter,
            metrics,
            policy,
            scale_down_state: Mutex::new(ScaleDownState::default()),
            required_scale_down_samples: 3,
        }
    }

    fn reset_scale_down_samples(&self) {
        self.scale_down_state
            .lock()
            .expect("scale-down state mutex poisoned")
            .consecutive_samples = 0;
    }

    fn record_scale_down_sample(&self) -> u32 {
        let mut state = self
            .scale_down_state
            .lock()
            .expect("scale-down state mutex poisoned");
        state.consecutive_samples = state.consecutive_samples.saturating_add(1);
        state.consecutive_samples
    }

    pub async fn reconcile_once(&self) -> Result<ReconcileOutcome> {
        let observation = match self.adapter.observe().await {
            Ok(observation) => observation,
            Err(error) => {
                self.reset_scale_down_samples();
                return Err(error);
            }
        };
        if observation.shards.len() > 1
            || observation.operation_in_progress
            || observation.observation_only_reason.is_some()
        {
            self.reset_scale_down_samples();
            return Ok(ReconcileOutcome::NoChange);
        }
        let metrics = match self.metrics.collect(&observation.metric_target).await {
            Ok(metrics) => metrics,
            Err(error) => {
                self.reset_scale_down_samples();
                return Err(error);
            }
        };
        let current = observation.configured_units;
        let (calculated, desired) = match self
            .policy
            .bounded_desired_units(current, metrics.total_cpu_millis)
        {
            Ok(decision) => decision,
            Err(error) => {
                self.reset_scale_down_samples();
                return Err(error);
            }
        };
        let reason = if calculated < desired {
            format!(
                "total CPU {:.2}m with a {:.2}m target calculated {calculated} units; limited to a {}-unit scale-down step",
                metrics.total_cpu_millis,
                self.policy.target_cpu_millis_per_unit,
                self.policy.max_scale_down_step
            )
        } else {
            format!(
                "total CPU {:.2}m with a {:.2}m target per unit",
                metrics.total_cpu_millis, self.policy.target_cpu_millis_per_unit
            )
        };

        println!("Adapter: {}", self.adapter.name());
        println!("Current units: {current}");
        println!("Desired units: {desired}");
        println!("Scaling reason: {reason}");

        if desired == current {
            self.reset_scale_down_samples();
            println!("Reconciliation result: no change required.");
            return Ok(ReconcileOutcome::NoChange);
        }
        if desired < current {
            let observed_samples = self.record_scale_down_sample();
            if observed_samples < self.required_scale_down_samples {
                println!(
                    "Scale-down deferred: low load observed {observed_samples}/{} required consecutive samples.",
                    self.required_scale_down_samples
                );
                return Ok(ReconcileOutcome::ScaleDownDeferred {
                    current,
                    desired,
                    observed_samples,
                    required_samples: self.required_scale_down_samples,
                });
            }
        } else {
            self.reset_scale_down_samples();
        }

        let request = ScaleRequest {
            current_units: current,
            desired_units: desired,
            min_units: self.policy.min_units,
            max_units: self.policy.max_units,
            total_cpu_millis: metrics.total_cpu_millis,
            resource_version: observation.resource_version,
            reason,
        };
        self.reset_scale_down_samples();
        for warning in self
            .adapter
            .scaling_warnings(&request, &observation.metric_target)
            .await?
        {
            eprintln!(
                "{}: {} {:?}",
                warning.code, warning.message, warning.affected_resources
            );
        }
        let outcome = self.adapter.request_scale(&request).await?;
        println!("Scale request result: {outcome:?}");
        Ok(ReconcileOutcome::ScaleRequested {
            current,
            desired,
            outcome,
        })
    }

    /// Reconciles sequentially until shutdown. Each cycle observes Kubernetes
    /// again, so no in-memory replica count is required for crash recovery.
    pub async fn run_until_shutdown<F>(&self, config: ReconcileLoopConfig, shutdown: F)
    where
        F: Future<Output = ()>,
    {
        let mut cycle = 0_u64;
        let mut consecutive_errors = 0_u32;
        tokio::pin!(shutdown);

        loop {
            cycle = cycle.saturating_add(1);
            println!("Starting reconciliation cycle {cycle}.");

            let delay = match self.reconcile_once().await {
                Ok(outcome) => {
                    consecutive_errors = 0;
                    println!("Reconciliation cycle {cycle} completed: {outcome:?}");
                    config.interval
                }
                Err(error) => {
                    consecutive_errors = consecutive_errors.saturating_add(1);
                    let delay = error_backoff(
                        config.interval,
                        config.max_error_backoff,
                        consecutive_errors,
                    );
                    eprintln!(
                        "Reconciliation cycle {cycle} failed (consecutive failures: {consecutive_errors}); retrying in {:.1}s: {error:#}",
                        delay.as_secs_f64()
                    );
                    delay
                }
            };

            tokio::select! {
                _ = sleep(delay) => {}
                _ = &mut shutdown => {
                    println!("Shutdown requested; reconciliation loop stopped.");
                    break;
                }
            }
        }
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
    use std::collections::VecDeque;
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicU32, Ordering},
    };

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
                observed_units: Some(self.current),
                healthy_units: Some(self.current),
                shards: Default::default(),
                target_uid: None,
                observation_only_reason: None,
                convergence_blockers: Vec::new(),
                operation_in_progress: false,
                resource_version: "123".into(),
                metric_target: MetricTarget {
                    namespace: "test".into(),
                    pods: Default::default(),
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

    struct SequencedMetrics(Mutex<VecDeque<Result<WorkloadMetrics, &'static str>>>);

    #[async_trait]
    impl MetricsProvider for SequencedMetrics {
        async fn collect(&self, _target: &MetricTarget) -> Result<WorkloadMetrics> {
            match self.0.lock().unwrap().pop_front().unwrap() {
                Ok(metrics) => Ok(metrics),
                Err(message) => bail!(message),
            }
        }
    }

    fn policy() -> ScalingPolicy {
        ScalingPolicy {
            min_units: 2,
            max_units: 6,
            target_cpu_millis_per_unit: 700.0,
            max_scale_down_step: 1,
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
                observed_units: Some(3),
                healthy_units: Some(3),
                shards: Default::default(),
                target_uid: None,
                observation_only_reason: None,
                convergence_blockers: Vec::new(),
                operation_in_progress: false,
                resource_version: "123".into(),
                metric_target: MetricTarget {
                    namespace: "test".into(),
                    pods: Default::default(),
                },
            })
        }

        async fn request_scale(&self, _request: &ScaleRequest) -> Result<ScaleRequestOutcome> {
            bail!("Kubernetes API rejected the patch")
        }
    }

    struct ClusterStateAdapter {
        configured_units: Arc<AtomicU32>,
        requests: Arc<AtomicU32>,
    }

    #[async_trait]
    impl ScalingAdapter for ClusterStateAdapter {
        fn name(&self) -> &'static str {
            "cluster-state"
        }

        async fn observe(&self) -> Result<Observation> {
            let current = self.configured_units.load(Ordering::SeqCst);
            Ok(Observation {
                configured_units: current,
                observed_units: Some(current),
                healthy_units: Some(current),
                shards: Default::default(),
                target_uid: None,
                observation_only_reason: None,
                convergence_blockers: Vec::new(),
                operation_in_progress: false,
                resource_version: format!("rv-{current}"),
                metric_target: MetricTarget {
                    namespace: "test".into(),
                    pods: Default::default(),
                },
            })
        }

        async fn request_scale(&self, request: &ScaleRequest) -> Result<ScaleRequestOutcome> {
            self.requests.fetch_add(1, Ordering::SeqCst);
            self.configured_units
                .store(request.desired_units, Ordering::SeqCst);
            Ok(ScaleRequestOutcome::Applied {
                resource_version: format!("rv-{}", request.desired_units),
            })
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
                replicas: vec![],
                analysis: Default::default(),
                replication_issues: Default::default(),
                sampled_units: 3,
                total_cpu_millis: 2998.58,
                observed_at: "2026-12-22T08:00:00Z".into(),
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
    async fn low_load_is_deferred_until_the_sustained_sample_threshold() {
        let controller = Controller::new(
            FakeAdapter {
                current: 3,
                requests: Mutex::new(Vec::new()),
            },
            FakeMetrics(Ok(WorkloadMetrics {
                replicas: vec![],
                analysis: Default::default(),
                replication_issues: Default::default(),
                sampled_units: 3,
                total_cpu_millis: 500.0,
                observed_at: "2026-12-22T08:00:00Z".into(),
            })),
            policy(),
        );
        assert_eq!(
            controller.reconcile_once().await.unwrap(),
            ReconcileOutcome::ScaleDownDeferred {
                current: 3,
                desired: 2,
                observed_samples: 1,
                required_samples: 3,
            }
        );
        assert!(controller.adapter.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn sustained_low_load_requests_a_single_step_scale_down() {
        let controller = Controller::new(
            FakeAdapter {
                current: 5,
                requests: Mutex::new(Vec::new()),
            },
            FakeMetrics(Ok(WorkloadMetrics {
                replicas: vec![],
                analysis: Default::default(),
                replication_issues: Default::default(),
                sampled_units: 5,
                total_cpu_millis: 500.0,
                observed_at: "2026-12-22T08:00:00Z".into(),
            })),
            policy(),
        );

        for observed_samples in 1..3 {
            assert_eq!(
                controller.reconcile_once().await.unwrap(),
                ReconcileOutcome::ScaleDownDeferred {
                    current: 5,
                    desired: 4,
                    observed_samples,
                    required_samples: 3,
                }
            );
        }
        assert_eq!(
            controller.reconcile_once().await.unwrap(),
            ReconcileOutcome::ScaleRequested {
                current: 5,
                desired: 4,
                outcome: ScaleRequestOutcome::DryRun,
            }
        );
        let requests = controller.adapter.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].desired_units, 4);
    }

    #[tokio::test]
    async fn metric_failure_resets_consecutive_scale_down_samples() {
        let low = || WorkloadMetrics {
            replicas: vec![],
            analysis: Default::default(),
            replication_issues: Default::default(),
            sampled_units: 5,
            total_cpu_millis: 500.0,
            observed_at: "2026-12-22T08:00:00Z".into(),
        };
        let controller = Controller::new(
            FakeAdapter {
                current: 5,
                requests: Mutex::new(Vec::new()),
            },
            SequencedMetrics(Mutex::new(VecDeque::from([
                Ok(low()),
                Err("metrics unavailable"),
                Ok(low()),
                Ok(low()),
                Ok(low()),
            ]))),
            policy(),
        );

        assert!(matches!(
            controller.reconcile_once().await.unwrap(),
            ReconcileOutcome::ScaleDownDeferred {
                observed_samples: 1,
                ..
            }
        ));
        assert!(controller.reconcile_once().await.is_err());
        assert!(matches!(
            controller.reconcile_once().await.unwrap(),
            ReconcileOutcome::ScaleDownDeferred {
                observed_samples: 1,
                ..
            }
        ));
        assert!(matches!(
            controller.reconcile_once().await.unwrap(),
            ReconcileOutcome::ScaleDownDeferred {
                observed_samples: 2,
                ..
            }
        ));
        assert!(matches!(
            controller.reconcile_once().await.unwrap(),
            ReconcileOutcome::ScaleRequested { desired: 4, .. }
        ));
    }

    #[tokio::test]
    async fn equal_desired_and_current_units_avoids_a_redundant_request() {
        let controller = Controller::new(
            FakeAdapter {
                current: 3,
                requests: Mutex::new(Vec::new()),
            },
            FakeMetrics(Ok(WorkloadMetrics {
                replicas: vec![],
                analysis: Default::default(),
                replication_issues: Default::default(),
                sampled_units: 3,
                total_cpu_millis: 2100.0,
                observed_at: "2026-12-22T08:00:00Z".into(),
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
                replicas: vec![],
                analysis: Default::default(),
                replication_issues: Default::default(),
                sampled_units: 3,
                total_cpu_millis: 2998.58,
                observed_at: "2026-12-22T08:00:00Z".into(),
            })),
            policy(),
        );

        let error = controller.reconcile_once().await.unwrap_err();
        assert!(error.to_string().contains("Kubernetes API rejected"));
    }

    #[tokio::test]
    async fn restart_rereads_cluster_state_and_does_not_repeat_an_applied_scale() {
        let configured_units = Arc::new(AtomicU32::new(3));
        let requests = Arc::new(AtomicU32::new(0));
        let metrics = |sampled_units| {
            FakeMetrics(Ok(WorkloadMetrics {
                replicas: vec![],
                analysis: Default::default(),
                replication_issues: Default::default(),
                sampled_units,
                total_cpu_millis: 2998.58,
                observed_at: "2026-12-22T08:00:00Z".into(),
            }))
        };

        let first_process = Controller::new(
            ClusterStateAdapter {
                configured_units: configured_units.clone(),
                requests: requests.clone(),
            },
            metrics(3),
            policy(),
        );
        assert!(matches!(
            first_process.reconcile_once().await.unwrap(),
            ReconcileOutcome::ScaleRequested { desired: 5, .. }
        ));
        drop(first_process);

        let restarted_process = Controller::new(
            ClusterStateAdapter {
                configured_units: configured_units.clone(),
                requests: requests.clone(),
            },
            metrics(5),
            policy(),
        );
        assert_eq!(
            restarted_process.reconcile_once().await.unwrap(),
            ReconcileOutcome::NoChange
        );
        assert_eq!(configured_units.load(Ordering::SeqCst), 5);
        assert_eq!(requests.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn error_backoff_doubles_and_is_capped() {
        let base = Duration::from_secs(10);
        let maximum = Duration::from_secs(60);
        assert_eq!(error_backoff(base, maximum, 1), Duration::from_secs(10));
        assert_eq!(error_backoff(base, maximum, 2), Duration::from_secs(20));
        assert_eq!(error_backoff(base, maximum, 3), Duration::from_secs(40));
        assert_eq!(error_backoff(base, maximum, 4), Duration::from_secs(60));
        assert_eq!(error_backoff(base, maximum, 20), Duration::from_secs(60));
    }
}
