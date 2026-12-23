//! Pure per-shard demand calculation and topology planning. No API calls.
use crate::{
    adapter::Observation,
    crd::{AnalysisMode, DatabaseAutoscaler, Eligibility, ShardStatus, Strategy},
    metrics::{ReplicaMetrics, WorkloadMetrics},
    policy::ScalingPolicy,
};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Duration, Utc};
use std::collections::{BTreeMap, BTreeSet};

fn instant(value: &str) -> Result<DateTime<Utc>> {
    Ok(DateTime::parse_from_rfc3339(value)?.with_timezone(&Utc))
}

pub fn plan(
    resource: &DatabaseAutoscaler,
    observation: &Observation,
    sample: &WorkloadMetrics,
    now: DateTime<Utc>,
) -> Result<Vec<ShardStatus>> {
    let spec = &resource.spec;
    spec.validate()?;
    let cpu = &spec.metrics.cpu;
    let floor = spec
        .active_scheduled_replicas(now)?
        .unwrap_or(spec.min_replicas);
    let policy = ScalingPolicy {
        min_units: spec.min_replicas,
        max_units: spec.max_replicas,
        target_cpu_millis_per_unit: cpu.target_millicores,
        max_scale_down_step: 1,
    };
    let previous = resource.status.as_ref().filter(|s| {
        s.observed_generation == Some(resource.metadata.generation.unwrap_or_default())
            && s.target_uid == observation.target_uid
    });
    let last_request = resource
        .status
        .as_ref()
        .and_then(|s| s.last_scaling_request_time.as_deref())
        .map(instant)
        .transpose()?;
    let mut by_shard = BTreeMap::<&str, Vec<&ReplicaMetrics>>::new();
    let mut identities = BTreeSet::new();
    let mut pods = BTreeSet::new();
    ensure!(
        !observation.shards.is_empty() && !observation.operation_in_progress,
        "unstable or missing topology"
    );
    ensure!(
        sample.replicas.len() == sample.sampled_units as usize
            && sample.replicas.len() == observation.metric_target.pods.len(),
        "incomplete pod metrics"
    );
    for r in &sample.replicas {
        ensure!(
            observation.metric_target.pods.contains_key(&r.pod)
                && observation.shards.contains_key(&r.shard)
                && pods.insert(&r.pod)
                && identities.insert((&r.shard, &r.replica)),
            "unexpected or duplicate replica {}",
            r.pod
        );
        ensure!(
            r.cpu_millis.is_finite()
                && r.cpu_millis >= 0.
                && r.observed_at <= now + Duration::seconds(1)
                && now - r.observed_at <= Duration::seconds(cpu.max_age_seconds.into()),
            "invalid or stale replica CPU for {}",
            r.pod
        );
        by_shard.entry(&r.shard).or_default().push(r);
    }
    let mut rows = Vec::new();
    for (id, state) in &observation.shards {
        let replicas = by_shard.get(id.as_str()).context("missing shard metrics")?;
        let current = state.configured;
        ensure!(
            current > 0
                && state.healthy == current
                && state.observed == current
                && replicas.len() == current as usize,
            "incomplete or unhealthy shard {id}"
        );
        let total = replicas.iter().map(|r| r.cpu_millis).sum::<f64>();
        let measured = replicas
            .iter()
            .map(|r| r.observed_at)
            .min()
            .context("empty shard")?;
        let mean = total / f64::from(current);
        let skew = if mean > 0. {
            replicas.iter().map(|r| r.cpu_millis).fold(0., f64::max) / mean
        } else {
            0.
        };
        let raw = policy.desired_units(total)?;
        let recommended = raw.max(floor);
        let mut planned = recommended;
        let mut reason = "CpuDemand";
        let mut diagnostics = Vec::new();
        if skew > cpu.max_skew_ratio {
            diagnostics.push("WorkloadImbalanceDetected".into());
        }
        if spec.metrics.memory.enabled {
            if replicas.iter().any(|r| r.memory_percent.is_none()) {
                diagnostics.push("MemoryLimitUnknown".into());
            }
            if replicas.iter().any(|r| {
                r.memory_percent
                    .is_some_and(|v| v >= spec.metrics.memory.target_utilization_percent.into())
            }) {
                diagnostics.push("HighMemoryUtilization".into());
            }
        }
        if spec.metrics.concurrency.enabled
            && replicas.iter().any(|r| {
                r.executing_queries >= spec.metrics.concurrency.target_queries_per_replica.into()
            })
        {
            diagnostics.push("HighConcurrency".into());
        }
        let analysis = sample.analysis.get(id).cloned();
        let replication_issue = sample.replication_issues.get(id).cloned();
        let mut since = None;
        if recommended == current {
            reason = "AtTarget";
        } else {
            let up = recommended > current;
            let (cooldown, stabilization) = if up {
                (
                    spec.scale_up.cooldown_seconds,
                    spec.scale_up.stabilization_window_seconds,
                )
            } else {
                (
                    spec.scale_down.cooldown_seconds,
                    spec.scale_down.stabilization_window_seconds,
                )
            };
            let hold = if !up && !spec.scale_down.enabled {
                Some("ScaleDownDisabled")
            } else if !up && replication_issue.is_some() {
                Some("ReplicationUnhealthy")
            } else if up
                && mean < cpu.target_millicores * f64::from(cpu.scale_up_threshold_percent) / 100.
                || !up
                    && mean
                        > cpu.target_millicores * f64::from(cpu.scale_down_threshold_percent) / 100.
            {
                Some("CpuWithinTolerance")
            } else if up
                && spec.workload_analysis.mode == AnalysisMode::Enforce
                && !analysis
                    .as_ref()
                    .is_some_and(|a| a.eligibility == Eligibility::Eligible)
            {
                Some("WorkloadNotEligible")
            } else if last_request.is_some_and(|t| now - t < Duration::seconds(cooldown.into())) {
                Some("Cooldown")
            } else {
                None
            };
            if let Some(block) = hold {
                planned = current;
                reason = block;
            } else if stabilization > 0 {
                let gap = Duration::seconds(
                    cpu.max_age_seconds
                        .max(spec.reconcile_interval_seconds * 2)
                        .into(),
                );
                let old = previous.and_then(|p| {
                    p.shards.iter().find(|s| {
                        s.id == *id
                            && s.configured_replicas == current
                            && s.recommended_replicas.cmp(&current) == recommended.cmp(&current)
                    })
                });
                let mut start = measured;
                if let Some(old) = old
                    && let Some(from) = &old.demand_since
                {
                    let prior = instant(&old.observed_at)?;
                    ensure!(measured >= prior, "out-of-order metric for shard {id}");
                    let candidate = instant(from)?;
                    if measured - prior <= gap
                        && candidate <= prior
                        && last_request
                            .is_none_or(|t| candidate >= t + Duration::seconds(cooldown.into()))
                    {
                        start = candidate;
                    }
                }
                since = Some(start.to_rfc3339());
                if measured - start < Duration::seconds(stabilization.into()) {
                    planned = current;
                    reason = if up {
                        "ScaleUpStabilizing"
                    } else {
                        "ScaleDownStabilizing"
                    };
                }
            }
        }
        // A capacity floor bypasses demand gates only up to the floor itself.
        if floor > current && planned <= floor {
            planned = floor;
            reason = "CapacityFloor";
        }
        let bounded = planned.clamp(
            current.saturating_sub(1),
            current
                .saturating_add(spec.scale_up.max_step.unwrap_or(u32::MAX))
                .max(spec.min_replicas),
        );
        if bounded != planned {
            reason = "StepLimited";
        }
        // A larger reduction would violate the one-replica safety limit.
        let bounded = if bounded > spec.max_replicas && bounded < current {
            reason = "OutsideReplicaBounds";
            current
        } else {
            bounded
        };
        rows.push(ShardStatus {
            id: id.clone(),
            configured_replicas: current,
            observed_replicas: state.observed,
            healthy_replicas: state.healthy,
            recommended_replicas: recommended,
            planned_replicas: bounded,
            observed_cpu_millicores: total,
            cpu_skew_ratio: skew,
            observed_at: measured.to_rfc3339(),
            demand_since: since,
            reason: reason.into(),
            diagnostics,
            workload_analysis: analysis,
            replication_issue,
            ..Default::default()
        });
    }
    if spec.strategy() == Strategy::Symmetric {
        ensure!(
            rows.iter()
                .all(|s| s.configured_replicas == observation.configured_units),
            "symmetric planning requires a uniform starting layout"
        );
        let uniform = rows
            .iter()
            .map(|s| s.planned_replicas)
            .max()
            .context("no shard recommendations")?;
        for row in &mut rows {
            if row.planned_replicas != uniform {
                row.reason = "SymmetricScaling".into();
            }
            row.planned_replicas = uniform;
        }
    }
    for row in &mut rows {
        row.decision = match row.planned_replicas.cmp(&row.configured_replicas) {
            std::cmp::Ordering::Greater => "ScaleUp",
            std::cmp::Ordering::Less => "ScaleDown",
            _ => "Hold",
        }
        .into();
    }
    Ok(rows)
}
