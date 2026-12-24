//! Pure per-shard demand calculation and topology planning. No API calls.
use crate::{
    adapter::Observation,
    crd::{
        AnalysisMode, DatabaseAutoscaler, DecisionPolicy, Eligibility, ShardEvidence, ShardStatus,
        Strategy,
    },
    metrics::{MetricFailure, ReplicaMetrics, WorkloadMetrics},
    policy::ScalingPolicy,
};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Duration, Utc};
use std::collections::{BTreeMap, BTreeSet};

fn instant(value: &str) -> Result<DateTime<Utc>> {
    Ok(DateTime::parse_from_rfc3339(value)?.with_timezone(&Utc))
}

pub(crate) fn decision_policy(
    resource: &DatabaseAutoscaler,
    last_request: Option<&str>,
    now: DateTime<Utc>,
) -> Result<DecisionPolicy> {
    let spec = &resource.spec;
    let cpu = &spec.metrics.cpu;
    let last = last_request.map(instant).transpose()?;
    let deadline = |seconds: u32| {
        last.and_then(|t| t.checked_add_signed(Duration::seconds(seconds.into())))
            .map(|t| t.to_rfc3339())
    };
    Ok(DecisionPolicy {
        target_millicores: cpu.target_millicores,
        scale_up_threshold_millicores: cpu.target_millicores
            * f64::from(cpu.scale_up_threshold_percent)
            / 100.,
        scale_down_threshold_millicores: cpu.target_millicores
            * f64::from(cpu.scale_down_threshold_percent)
            / 100.,
        min_replicas: spec.min_replicas.into(),
        max_replicas: spec.max_replicas.into(),
        scheduled_floor: spec.active_scheduled_replicas(now)?.map(i64::from),
        scale_down_enabled: spec.scale_down.enabled,
        scale_up_max_step: spec.scale_up.max_step.map(i64::from),
        scale_down_max_step: 1,
        scale_up_cooldown_seconds: spec.scale_up.cooldown_seconds.into(),
        scale_down_cooldown_seconds: spec.scale_down.cooldown_seconds.into(),
        scale_up_cooldown_until: deadline(spec.scale_up.cooldown_seconds),
        scale_down_cooldown_until: deadline(spec.scale_down.cooldown_seconds),
        scale_up_stabilization_seconds: spec.scale_up.stabilization_window_seconds.into(),
        scale_down_stabilization_seconds: spec.scale_down.stabilization_window_seconds.into(),
        workload_enforced: spec.workload_analysis.mode == AnalysisMode::Enforce,
        max_metric_age_seconds: cpu.max_age_seconds.into(),
    })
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
    let settings = decision_policy(
        resource,
        resource
            .status
            .as_ref()
            .and_then(|s| s.last_scaling_request_time.as_deref()),
        now,
    )?;
    let floor = settings
        .scheduled_floor
        .map_or(spec.min_replicas, |n| n as u32);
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
    if sample.replicas.len() != sample.sampled_units as usize
        || sample.replicas.len() != observation.metric_target.pods.len()
    {
        return Err(MetricFailure::Incomplete).context("incomplete pod metrics");
    }
    for r in &sample.replicas {
        ensure!(
            observation.metric_target.pods.contains_key(&r.pod)
                && observation.shards.contains_key(&r.shard)
                && pods.insert(&r.pod)
                && identities.insert((&r.shard, &r.replica)),
            "unexpected or duplicate replica {}",
            r.pod
        );
        if now - r.observed_at > Duration::seconds(cpu.max_age_seconds.into()) {
            return Err(MetricFailure::Stale)
                .with_context(|| format!("stale replica CPU for {}", r.pod));
        }
        if !r.cpu_millis.is_finite()
            || r.cpu_millis < 0.
            || r.observed_at > now + Duration::seconds(1)
        {
            return Err(MetricFailure::Invalid)
                .with_context(|| format!("invalid replica CPU for {}", r.pod));
        }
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
        let raw = policy.raw_units(total)?;
        let recommended = raw.clamp(spec.min_replicas, spec.max_replicas).max(floor);
        let mut blockers = Vec::<&str>::new();
        let mut until = None;
        let mut elapsed = None;
        let mut remaining = None;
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
            reason = if raw > current && current == spec.max_replicas {
                "MaxReplicasReached"
            } else if raw < current && current == spec.min_replicas {
                "MinReplicasReached"
            } else if raw < current && current == floor {
                "ScheduledCapacityRequired"
            } else {
                "AtTarget"
            };
            if reason != "AtTarget" {
                blockers.push(reason);
            }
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
            // Collect all applicable gates in their existing order of precedence.
            if !up && !spec.scale_down.enabled {
                blockers.push("ScaleDownDisabled");
            }
            if !up && replication_issue.is_some() {
                blockers.push("ReplicationUnhealthy");
            }
            if (up && mean < settings.scale_up_threshold_millicores)
                || (!up && mean > settings.scale_down_threshold_millicores)
            {
                blockers.push("CpuWithinTolerance");
            }
            if up
                && settings.workload_enforced
                && !analysis
                    .as_ref()
                    .is_some_and(|a| a.eligibility == Eligibility::Eligible)
            {
                blockers.push("WorkloadNotEligible");
            }
            if last_request.is_some_and(|t| now - t < Duration::seconds(cooldown.into())) {
                blockers.push("Cooldown");
            }
            if let Some(&block) = blockers.first() {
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
                let deadline = start + Duration::seconds(stabilization.into());
                until = Some(deadline.to_rfc3339());
                elapsed = Some((measured - start).num_seconds());
                remaining = Some(
                    (deadline - measured)
                        .num_milliseconds()
                        .max(0)
                        .saturating_add(999)
                        / 1000,
                );
                if measured - start < Duration::seconds(stabilization.into()) {
                    planned = current;
                    reason = if up {
                        "ScaleUpStabilizing"
                    } else {
                        "ScaleDownStabilizing"
                    };
                    blockers.push(reason);
                }
            }
        }
        // A capacity floor bypasses demand gates only up to the floor itself.
        if floor > current && planned <= floor {
            planned = floor;
            reason = "CapacityFloor";
            if recommended == floor {
                blockers.clear();
            }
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
            blockers.push(reason);
            current
        } else {
            bounded
        };
        let trigger = if bounded > current && floor > current && bounded <= floor {
            if floor > spec.min_replicas {
                "ScheduledCapacityRequired"
            } else {
                "BelowMinimumReplicas"
            }
        } else if bounded > current {
            "CpuThresholdExceeded"
        } else if bounded < current {
            if current > spec.max_replicas {
                "AboveMaximumReplicas"
            } else {
                "SustainedLowCpu"
            }
        } else {
            reason
        };
        let evidence = ShardEvidence {
            shard_id: id.clone(),
            observed_at: measured.to_rfc3339(),
            total_cpu_millicores: total,
            average_cpu_millicores: mean,
            utilization_percent: mean / cpu.target_millicores * 100.,
            raw_cpu_replicas: raw.into(),
            recommended_replicas: recommended.into(),
            local_planned_replicas: bounded.into(),
            trigger: trigger.into(),
            blockers: blockers.into_iter().map(String::from).collect(),
            eligibility: analysis.as_ref().map(|a| a.eligibility),
            demand_since: since.clone(),
            stabilization_until: until,
            stabilization_elapsed_seconds: elapsed,
            stabilization_remaining_seconds: remaining,
        };
        rows.push(ShardStatus {
            evidence: Some(evidence),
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
