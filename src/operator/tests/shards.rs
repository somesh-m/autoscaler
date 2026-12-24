use super::*;
use crate::{
    adapter::{PodIdentity, ShardState},
    crd::{AnalysisMode, Eligibility, ReplicaScaling, WorkloadAnalysis},
    metrics::ReplicaMetrics,
};

pub(super) fn layout(count: u32, totals: &[f64], t: DateTime<Utc>) -> (FakeAdapter, FakeMetrics) {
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
                    uid: None,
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
pub(super) fn policy(mode: OperationMode, strategy: Strategy) -> DatabaseAutoscaler {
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
    let snapshot = safe.operation_journal[0].snapshot.as_ref().unwrap();
    assert_eq!(snapshot.triggering_shards, ["group-0", "group-1"]);
    assert_eq!(snapshot.shards[0].trigger, "SustainedLowCpu");
    assert_eq!(snapshot.shards[0].raw_cpu_replicas, 1);
    assert_eq!(snapshot.shards[0].recommended_replicas, 2);
    assert_eq!(snapshot.shards[0].local_planned_replicas, 3);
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
    let failure = evaluate_resource(&r, &adapter, &m, now())
        .await
        .unwrap_err();
    assert_eq!(failure_reason(&failure), "MetricsStale");
    m.0.as_mut().unwrap().replicas.remove(0);
    let failure = evaluate_resource(&r, &adapter, &m, now())
        .await
        .unwrap_err();
    assert_eq!(failure_reason(&failure), "MetricsIncomplete");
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

#[tokio::test]
async fn cooldown_is_absolute_and_stabilization_advances_only_with_fresh_evidence() {
    let mut r = policy(OperationMode::Apply, Strategy::Symmetric);
    r.spec.scale_up.cooldown_seconds = 120;
    r.spec.scale_up.stabilization_window_seconds = 60;
    r.spec.metrics.cpu.scale_up_threshold_percent = 120;
    r.status = Some(DatabaseAutoscalerStatus {
        last_scaling_request_time: Some(now().to_rfc3339()),
        ..Default::default()
    });
    let t = |secs| now() + chrono::Duration::seconds(secs);
    let (adapter, m) = layout(4, &[3300., 2600.], now());
    let held = evaluate_resource(&r, &adapter, &m, now())
        .await
        .unwrap()
        .status;
    let d = held.decision.as_ref().unwrap();
    assert_eq!(d.blockers, ["Cooldown", "CpuWithinTolerance"]);
    let settings = d.policy.as_ref().unwrap();
    assert_eq!(settings.scale_up_cooldown_until, Some(t(120).to_rfc3339()));
    assert_eq!(settings.scale_up_threshold_millicores, 720.);
    let e = held.shards[0].evidence.as_ref().unwrap();
    assert_eq!(e.average_cpu_millicores, 825.);
    assert_eq!(e.utilization_percent, 137.5);
    assert_eq!(e.raw_cpu_replicas, 6);
    assert!(e.demand_since.is_none());
    r.status = Some(held.clone());
    assert_eq!(
        evaluate_resource(&r, &adapter, &m, t(10))
            .await
            .unwrap()
            .status,
        held
    );
    let (_, m) = layout(4, &[3300., 2600.], t(120));
    let first = evaluate_resource(&r, &adapter, &m, t(120))
        .await
        .unwrap()
        .status;
    r.status = Some(first.clone());
    let repeated = evaluate_resource(&r, &adapter, &m, t(150))
        .await
        .unwrap()
        .status;
    assert_eq!(first, repeated);
    let (_, m) = layout(4, &[3300., 2600.], t(162));
    let fresh = evaluate_resource(&r, &adapter, &m, t(165))
        .await
        .unwrap()
        .status;
    let e = fresh.shards[0].evidence.as_ref().unwrap();
    assert_eq!(e.stabilization_elapsed_seconds, Some(42));
    assert_eq!(e.stabilization_remaining_seconds, Some(18));
    assert_eq!(e.stabilization_until, Some(t(180).to_rfc3339()));
    assert_eq!(adapter.requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn journal_freezes_driver_and_distinguishes_acceptance_readiness_and_convergence() {
    let mut r = policy(OperationMode::Apply, Strategy::Symmetric);
    r.spec.scale_up.max_step = Some(2);
    r.spec.scale_up.cooldown_seconds = 120;
    let (adapter, m) = layout(2, &[3300., 600.], now());
    let planned = evaluate_resource(&r, &adapter, &m, now())
        .await
        .unwrap()
        .status;
    let snapshot = planned.operation_journal[0].snapshot.clone().unwrap();
    assert_eq!(snapshot.triggering_shards, ["group-0"]);
    assert_eq!(snapshot.shards[0].raw_cpu_replicas, 6);
    assert_eq!(snapshot.shards[0].local_planned_replicas, 4);
    assert_eq!(snapshot.shards[1].local_planned_replicas, 2);
    assert_eq!(
        planned.decision.as_ref().unwrap().reason,
        "CpuThresholdExceeded"
    );
    assert!(
        planned.operation_journal[0]
            .timeline
            .as_ref()
            .unwrap()
            .requested_at
            .is_none()
    );
    r.status = Some(serde_json::from_value(json!(planned)).unwrap());
    let t = |secs| now() + chrono::Duration::seconds(secs);
    let accepted = evaluate_resource(&r, &adapter, &m, t(1))
        .await
        .unwrap()
        .status;
    assert_eq!(
        accepted.operation_journal[0]
            .timeline
            .as_ref()
            .unwrap()
            .requested_at,
        Some(t(1).to_rfc3339())
    );
    r.status = Some(accepted);
    let (mut grown, metrics) = layout(4, &[1200., 800.], t(15));
    grown.observation.operation_in_progress = true;
    grown.observation.convergence_blockers = vec!["ConfigurationPending".into()];
    r.spec.metrics.cpu.target_millicores = 850.;
    r.metadata.generation = Some(8);
    let syncing = evaluate_resource(&r, &grown, &metrics, t(15))
        .await
        .unwrap()
        .status;
    assert_eq!(
        syncing.decision.as_ref().unwrap().blockers,
        ["ConfigurationPending", "ScaleUpCooldown"]
    );
    assert_eq!(
        syncing.operation_journal[0].snapshot.as_ref(),
        Some(&snapshot)
    );
    assert!(
        syncing.operation_journal[0]
            .timeline
            .as_ref()
            .unwrap()
            .converged_at
            .is_none()
    );
    r.status = Some(syncing.clone());
    assert_eq!(
        evaluate_resource(&r, &grown, &metrics, t(18))
            .await
            .unwrap()
            .status,
        syncing
    );
    grown.observation.operation_in_progress = false;
    grown.observation.convergence_blockers.clear();
    let done = evaluate_resource(&r, &grown, &metrics, t(30))
        .await
        .unwrap()
        .status;
    let op = &done.operation_journal[0];
    assert_eq!(op.snapshot.as_ref(), Some(&snapshot));
    let timeline = op.timeline.as_ref().unwrap();
    assert_eq!(timeline.pods_ready_at, Some(t(15).to_rfc3339()));
    assert_eq!(timeline.configuration_observed_at, Some(t(15).to_rfc3339()));
    assert_eq!(timeline.converged_at, Some(t(30).to_rfc3339()));
    assert_eq!(
        timeline.outcome_reason.as_deref(),
        Some("OperationSucceeded")
    );
    assert_eq!(op.snapshot.as_ref().unwrap().policy.target_millicores, 600.);
    assert_eq!(
        done.decision.unwrap().policy.unwrap().target_millicores,
        850.
    );
}

#[tokio::test]
async fn cancellation_preserves_original_schedule_and_does_not_invent_a_request() {
    let mut r = policy(OperationMode::Apply, Strategy::Symmetric);
    r.spec.scheduled_scaling.enabled = true;
    r.spec.scheduled_scaling.windows.push(ScalingWindow {
        schedule: "0 8 * * *".into(),
        replicas: 4,
        duration_seconds: 300,
    });
    let (a, m) = layout(2, &[100., 200.], now());
    let planned = evaluate_resource(&r, &a, &m, now()).await.unwrap().status;
    assert_eq!(
        planned.decision.as_ref().unwrap().reason,
        "ScheduledCapacityRequired"
    );
    r.status = Some(planned);
    r.spec.mode = OperationMode::Observe;
    let result = evaluate_resource(&r, &a, &m, now()).await.unwrap().status;
    let op = &result.operation_journal[0];
    assert_eq!(
        op.snapshot.as_ref().unwrap().policy.scheduled_floor,
        Some(4)
    );
    assert_eq!(op.phase, ScalingOperationPhase::Cancelled);
    let timeline = op.timeline.as_ref().unwrap();
    assert!(timeline.requested_at.is_none() && timeline.converged_at.is_none());
    assert!(
        timeline
            .outcome_message
            .as_ref()
            .unwrap()
            .contains("Observe")
    );
    assert_eq!(a.requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn legacy_journal_deserializes_without_manufacturing_historical_evidence() {
    let r = policy(OperationMode::Apply, Strategy::Symmetric);
    let (a, m) = layout(2, &[1800., 600.], now());
    let mut old = json!(evaluate_resource(&r, &a, &m, now()).await.unwrap().status);
    old.as_object_mut().unwrap().remove("decision");
    let op = old["operationJournal"][0].as_object_mut().unwrap();
    op.remove("snapshot");
    op.remove("timeline");
    for row in old["shards"].as_array_mut().unwrap() {
        row.as_object_mut().unwrap().remove("evidence");
    }
    let legacy: DatabaseAutoscalerStatus = serde_json::from_value(old).unwrap();
    assert!(legacy.decision.is_none());
    assert!(legacy.operation_journal[0].snapshot.is_none());
    assert!(legacy.operation_journal[0].timeline.is_none());
    assert!(legacy.shards[0].evidence.is_none());
}

#[test]
fn failures_keep_thresholds_and_cooldowns_unless_the_policy_is_invalid() {
    let mut r = policy(OperationMode::Apply, Strategy::Symmetric);
    r.status = Some(DatabaseAutoscalerStatus {
        last_scaling_request_time: Some(now().to_rfc3339()),
        ..Default::default()
    });
    let decision = |r: &DatabaseAutoscaler| {
        failure_status(r, "MetricsUnavailable", "down", now())
            .decision
            .unwrap()
    };
    let settings = decision(&r).policy.unwrap();
    assert_eq!(
        settings.target_millicores,
        r.spec.metrics.cpu.target_millicores
    );
    assert!(settings.scale_up_cooldown_until.is_some());
    r.spec.min_replicas = 0;
    assert!(decision(&r).policy.is_none());
}

/// Run with LOKI_URL set. Uses fake Kubernetes and Prometheus adapters.
#[tokio::test]
#[ignore = "requires LOKI_URL"]
async fn live_loki_keeps_decisions_and_the_operation_timeline() {
    crate::logging::init_from_env().unwrap();
    let mut r = policy(OperationMode::Apply, Strategy::Symmetric);
    r.metadata.name = Some(format!("test-{}", Utc::now().timestamp_micros()));
    let t = now();
    let (adapter, m) = layout(2, &[3300., 2600.], t);
    for _ in 0..2 {
        let status = evaluate_resource(&r, &adapter, &m, t).await.unwrap().status;
        events::evaluated(&r, &status, true);
        r.status = Some(status);
    }
    let status = r.status.as_ref().unwrap();
    let operation = &status.operation_journal[0];
    assert_eq!(operation.phase, ScalingOperationPhase::Converging);
    crate::logging::flush(Duration::from_secs(10)).await;

    let query = |query: String| async move {
        let base = std::env::var("LOKI_URL").unwrap();
        let body: serde_json::Value = reqwest::Client::new()
            .get(format!("{base}/loki/api/v1/query_range"))
            .query(&[("query", query.as_str()), ("direction", "forward")])
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        // Parsed fields split the response into streams, so restore the time order.
        let mut lines = body["data"]["result"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|stream| stream["values"].as_array().unwrap())
            .map(|v| (v[0].as_str().unwrap(), v[1].as_str().unwrap()))
            .collect::<Vec<_>>();
        lines.sort();
        lines
            .into_iter()
            .map(|(_, line)| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .collect::<Vec<_>>()
    };
    let selector = format!(
        r#"{{app="clickhouse-autoscaler", autoscaler="{}""#,
        r.name_any()
    );
    let decisions = query(format!(
        r#"{selector}, event="decision"}} | json | decision_action="ScaleUp""#
    ))
    .await;
    assert_eq!(decisions.len(), 2);
    assert_eq!(
        decisions[0]["shards"][0]["evidence"]["totalCpuMillicores"],
        3300.
    );
    let history = query(format!(
        r#"{selector}, event="operation"}} | json | operationId="{}""#,
        operation.id
    ))
    .await;
    let phases = history.iter().map(|h| &h["phase"]).collect::<Vec<_>>();
    assert_eq!(phases, ["Planned", "Converging"]);
    assert_eq!(history[1]["operation"], json!(operation));
}

#[tokio::test]
async fn status_is_identical_after_a_json_round_trip() {
    let (adapter, m) = layout(2, &[3300., 2600.], now());
    let status = evaluate_resource(
        &policy(OperationMode::Apply, Strategy::Symmetric),
        &adapter,
        &m,
        now(),
    )
    .await
    .unwrap()
    .status;
    let stored = serde_json::to_string(&status).unwrap();
    assert_eq!(
        serde_json::from_str::<DatabaseAutoscalerStatus>(&stored).unwrap(),
        status
    );
}
