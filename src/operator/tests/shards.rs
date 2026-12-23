use super::*;
use crate::{
    adapter::{PodIdentity, ShardState},
    crd::{AnalysisMode, Eligibility, ReplicaScaling, WorkloadAnalysis},
    metrics::ReplicaMetrics,
};

fn layout(count: u32, totals: &[f64], t: DateTime<Utc>) -> (FakeAdapter, FakeMetrics) {
    let mut o = observation(count, false);
    o.target_uid = Some("db-one".into());
    o.observed_units = Some(count * totals.len() as u32);
    o.healthy_units = o.observed_units;
    let mut m = metrics_at(totals.iter().sum(), t).0.unwrap();
    m.sampled_units = o.observed_units.unwrap();
    for (i, total) in totals.iter().enumerate() {
        let id = format!("group-{i}");
        o.shards.insert(
            id.clone(),
            ShardState {
                configured: count,
                observed: count,
                healthy: count,
            },
        );
        for j in 0..count {
            let pod = format!("db-{i}-{j}");
            o.metric_target.pods.insert(
                pod.clone(),
                PodIdentity {
                    ip: "127.0.0.1".into(),
                    started_at: 1,
                    labels: Default::default(),
                },
            );
            m.replicas.push(ReplicaMetrics {
                pod,
                shard: id.clone(),
                replica: j.to_string(),
                cpu_millis: *total / count as f64,
                observed_at: t,
                memory_bytes: 100.,
                memory_percent: Some(75.),
                executing_queries: 3.,
            });
        }
    }
    (
        FakeAdapter {
            observation: o,
            outcome: Ok(ScaleRequestOutcome::Applied {
                resource_version: "new".into(),
            }),
            requests: AtomicU32::new(0),
        },
        FakeMetrics(Ok(m)),
    )
}
fn policy(mode: OperationMode, strategy: Strategy) -> DatabaseAutoscaler {
    let mut r = resource(mode);
    r.spec.replica_scaling = Some(ReplicaScaling { strategy });
    r.spec.metrics.cpu.target_millicores = 600.;
    r
}
fn counts(status: &DatabaseAutoscalerStatus) -> Vec<(u32, u32)> {
    status
        .shards
        .iter()
        .map(|s| (s.recommended_replicas, s.planned_replicas))
        .collect()
}

#[tokio::test]
async fn plans_independently_and_applies_the_uniform_maximum_only_when_supported() {
    let (adapter, m) = layout(2, &[1800., 600.], now());
    let mut r = policy(OperationMode::Observe, Strategy::Symmetric);
    let observed = evaluate_resource(&r, &adapter, &m, now())
        .await
        .unwrap()
        .status;
    assert_eq!(counts(&observed), [(3, 3), (2, 3)]);
    assert_eq!(observed.total_recommended_replicas, Some(5));
    assert_eq!(observed.total_planned_replicas, Some(6));
    assert!(observed.operation_journal.is_empty());
    r.spec.mode = OperationMode::Apply;
    r.spec.replica_scaling = None;
    let implicit = evaluate_resource(&r, &adapter, &m, now())
        .await
        .unwrap()
        .status;
    assert!(implicit.operation_journal.is_empty());
    assert_eq!(implicit.conditions[0].reason, "MultiShardPreview");
    r.spec.replica_scaling = Some(ReplicaScaling {
        strategy: Strategy::Asymmetric,
    });
    let blocked = evaluate_resource(&r, &adapter, &m, now())
        .await
        .unwrap()
        .status;
    assert_eq!(counts(&blocked), [(3, 3), (2, 2)]);
    assert_eq!(blocked.recommended_replicas, None);
    assert_eq!(blocked.conditions[0].reason, "UnsupportedScalingStrategy");
    assert!(blocked.operation_journal.is_empty());
    assert_eq!(adapter.requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn symmetric_request_revalidates_each_shard_and_waits_for_convergence() {
    let (adapter, m) = layout(2, &[1800., 600.], now());
    let mut r = policy(OperationMode::Apply, Strategy::Symmetric);
    let planned = evaluate_resource(&r, &adapter, &m, now())
        .await
        .unwrap()
        .status;
    let entry = &planned.operation_journal[0];
    assert_eq!(entry.changes.len(), 2);
    assert_eq!(entry.desired_replicas, 3);
    assert_eq!(entry.phase, ScalingOperationPhase::Planned);
    r.status = Some(serde_json::from_value(json!(planned)).unwrap());
    // Same cluster total, different distribution. The old plan is no longer valid.
    let (_, balanced) = layout(2, &[1200., 1200.], now());
    let cancelled = evaluate_resource(&r, &adapter, &balanced, now())
        .await
        .unwrap()
        .status;
    assert_eq!(
        cancelled.operation_journal[0].phase,
        ScalingOperationPhase::Cancelled
    );
    let (mut replaced, _) = layout(2, &[1800., 600.], now());
    replaced.observation.target_uid = Some("another".into());
    let conflict = evaluate_resource(&r, &replaced, &m, now())
        .await
        .unwrap()
        .status;
    assert_eq!(conflict.conditions[0].reason, "OperationTopologyConflict");
    assert_eq!(replaced.requests.load(Ordering::SeqCst), 0);
    let accepted = evaluate_resource(&r, &adapter, &m, now())
        .await
        .unwrap()
        .status;
    assert_eq!(
        accepted.operation_journal[0].phase,
        ScalingOperationPhase::Converging
    );
    assert_eq!(adapter.requests.load(Ordering::SeqCst), 1);
    r.status = Some(accepted);
    let (grown, mut fresh) = layout(3, &[1800., 600.], now());
    fresh
        .0
        .as_mut()
        .unwrap()
        .replication_issues
        .insert("group-1".into(), "lag".into());
    let waiting = evaluate_resource(&r, &grown, &fresh, now())
        .await
        .unwrap()
        .status;
    assert_eq!(
        waiting.operation_journal[0].phase,
        ScalingOperationPhase::Converging
    );
    r.status = Some(waiting);
    fresh.0.as_mut().unwrap().replication_issues.clear();
    let complete = evaluate_resource(&r, &grown, &fresh, now())
        .await
        .unwrap()
        .status;
    assert_eq!(
        complete.operation_journal[0].phase,
        ScalingOperationPhase::Succeeded
    );
    assert_eq!(grown.requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn uniform_reduction_needs_continuous_low_demand_and_replication_on_every_shard() {
    let mut r = policy(OperationMode::Apply, Strategy::Symmetric);
    r.spec.scale_down.enabled = true;
    r.spec.scale_down.stabilization_window_seconds = 30;
    let (adapter, m) = layout(4, &[100., 100.], now());
    r.status = Some(
        evaluate_resource(&r, &adapter, &m, now())
            .await
            .unwrap()
            .status,
    );
    let later = now() + chrono::Duration::seconds(40);
    let repeated = evaluate_resource(&r, &adapter, &m, later)
        .await
        .unwrap()
        .status;
    assert!(repeated.operation_journal.is_empty());
    let (_, mut current) = layout(4, &[100., 100.], later);
    current
        .0
        .as_mut()
        .unwrap()
        .replication_issues
        .insert("group-0".into(), "lag".into());
    let unsafe_plan = evaluate_resource(&r, &adapter, &current, later)
        .await
        .unwrap()
        .status;
    assert_eq!(counts(&unsafe_plan), [(2, 4), (2, 4)]);
    current.0.as_mut().unwrap().replication_issues.clear();
    let safe = evaluate_resource(&r, &adapter, &current, later)
        .await
        .unwrap()
        .status;
    assert_eq!(counts(&safe), [(2, 3), (2, 3)]);
    assert_eq!(
        safe.operation_journal[0].direction,
        ScalingDirection::ScaleDown
    );
    r.status = Some(safe);
    evaluate_resource(&r, &adapter, &current, later)
        .await
        .unwrap();
    assert_eq!(adapter.requests.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn bounded_growth_respects_cpu_tolerance_step_stabilization_generation_and_floors() {
    let mut r = policy(OperationMode::Observe, Strategy::Symmetric);
    r.spec.metrics.cpu.scale_up_threshold_percent = 120;
    r.spec.scale_up.stabilization_window_seconds = 30;
    r.spec.scale_up.max_step = Some(1);
    let (adapter, m) = layout(2, &[5000., 1300.], now());
    let first = evaluate_resource(&r, &adapter, &m, now())
        .await
        .unwrap()
        .status;
    assert_eq!(counts(&first), [(6, 2), (3, 2)]);
    assert_eq!(first.shards[1].reason, "CpuWithinTolerance");
    r.status = Some(first);
    let later = now() + chrono::Duration::seconds(30);
    let (_, m) = layout(2, &[5000., 1300.], later);
    let second = evaluate_resource(&r, &adapter, &m, later)
        .await
        .unwrap()
        .status;
    assert_eq!(counts(&second), [(6, 3), (3, 3)]);
    r.metadata.generation = Some(8);
    let reset = evaluate_resource(&r, &adapter, &m, later)
        .await
        .unwrap()
        .status;
    assert_eq!(counts(&reset), [(6, 2), (3, 2)]);
    r.spec.scheduled_scaling.enabled = true;
    r.spec.scheduled_scaling.windows.push(ScalingWindow {
        schedule: "0 8 * * *".into(),
        replicas: 4,
        duration_seconds: 300,
    });
    let (_, low) = layout(2, &[10., 10.], later);
    let floor = evaluate_resource(&r, &adapter, &low, later)
        .await
        .unwrap()
        .status;
    assert_eq!(counts(&floor), [(4, 3), (4, 3)]);
}

#[tokio::test]
async fn enforcement_blocks_unverified_growth_and_missing_samples_never_become_idle() {
    let mut r = policy(OperationMode::Observe, Strategy::Symmetric);
    r.spec.workload_analysis.enabled = true;
    let (adapter, mut m) = layout(2, &[1800., 400.], now());
    m.0.as_mut().unwrap().analysis.insert(
        "group-0".into(),
        WorkloadAnalysis {
            eligibility: Eligibility::Ineligible,
            ..Default::default()
        },
    );
    let advisory = evaluate_resource(&r, &adapter, &m, now())
        .await
        .unwrap()
        .status;
    assert_eq!(counts(&advisory), [(3, 3), (2, 3)]);
    r.spec.workload_analysis.mode = AnalysisMode::Enforce;
    let blocked = evaluate_resource(&r, &adapter, &m, now())
        .await
        .unwrap()
        .status;
    assert_eq!(counts(&blocked), [(3, 2), (2, 2)]);
    m.0.as_mut().unwrap().replicas[0].observed_at = now() - chrono::Duration::seconds(61);
    assert!(evaluate_resource(&r, &adapter, &m, now()).await.is_err());
    m.0.as_mut().unwrap().replicas.remove(0);
    assert!(evaluate_resource(&r, &adapter, &m, now()).await.is_err());
}

#[test]
fn explicit_strategy_and_valid_measurement_thresholds_are_required() {
    let mut r = policy(OperationMode::Observe, Strategy::Symmetric);
    let mut serialized = serde_json::to_value(&r).unwrap();
    serialized["spec"]["replicaScaling"] = serde_json::json!({});
    assert!(serde_json::from_value::<DatabaseAutoscaler>(serialized).is_err());
    r.spec.metrics.latency.percentile = 100;
    assert!(r.spec.validate().is_err());
    r.spec.metrics.latency.percentile = 95;
    r.spec.metrics.cpu.scale_up_threshold_percent = 99;
    assert!(r.spec.validate().is_err());
    r.spec.metrics.cpu.scale_up_threshold_percent = 100;
    r.spec.workload_analysis.mode = AnalysisMode::Enforce;
    assert!(r.spec.validate().is_err());
    r.spec.workload_analysis.enabled = true;
    assert!(r.spec.validate().is_ok());
}

#[tokio::test]
async fn capacity_floor_cannot_bypass_stabilization_for_extra_growth() {
    let mut r = policy(OperationMode::Observe, Strategy::Symmetric);
    r.spec.min_replicas = 3;
    r.spec.scale_up.stabilization_window_seconds = 30;
    let (adapter, m) = layout(2, &[5000., 10.], now());
    let status = evaluate_resource(&r, &adapter, &m, now())
        .await
        .unwrap()
        .status;
    assert_eq!(counts(&status), [(6, 3), (3, 3)]);
    r.spec.scale_down.enabled = true;
    r.spec.scale_down.stabilization_window_seconds = 30;
    let (adapter, m) = layout(8, &[0., 0.], now());
    r.status = Some(
        evaluate_resource(&r, &adapter, &m, now())
            .await
            .unwrap()
            .status,
    );
    let later = now() + chrono::Duration::seconds(30);
    let (_, m) = layout(8, &[0., 0.], later);
    let held = evaluate_resource(&r, &adapter, &m, later)
        .await
        .unwrap()
        .status;
    assert_eq!(counts(&held), [(3, 8), (3, 8)]);
    assert_eq!(held.shards[0].reason, "OutsideReplicaBounds");
}
