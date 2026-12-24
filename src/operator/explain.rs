//! Project decisions and operation milestones into status without re-running scaling logic.
use super::*;
use crate::crd::{DecisionAction, DecisionSnapshot, ScalingDecision, ShardEvidence, ShardStatus};
use crate::policy::shards::decision_policy;

fn drivers(rows: &[ShardStatus]) -> impl Iterator<Item = &ShardEvidence> {
    rows.iter().filter_map(|row| {
        let e = row.evidence.as_ref()?;
        (row.configured_replicas != row.planned_replicas
            && e.local_planned_replicas == i64::from(row.planned_replicas))
        .then_some(e)
    })
}

pub(super) fn plan_message(rows: &[ShardStatus], from: u32, to: u32) -> String {
    let triggers = drivers(rows)
        .map(|e| {
            format!(
                "shard {} {} (mean {:.1}m, raw CPU demand {}, recommendation {})",
                e.shard_id,
                e.trigger,
                e.average_cpu_millicores,
                e.raw_cpu_replicas,
                e.recommended_replicas
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!("{from} to {to} replicas per shard driven by {triggers}")
}

pub(super) fn failure(
    resource: &DatabaseAutoscaler,
    reason: &str,
    message: &str,
    status: &DatabaseAutoscalerStatus,
    now: DateTime<Utc>,
) -> ScalingDecision {
    ScalingDecision {
        action: DecisionAction::Error,
        reason: reason.into(),
        message: message.into(),
        blockers: vec![reason.into()],
        operation_id: status
            .operation_journal
            .iter()
            .rev()
            .find(|op| !op.phase.is_terminal())
            .map(|op| op.id.clone()),
        triggering_shards: Vec::new(),
        // Thresholds and cooldowns still hold when metrics are missing, but an
        // invalid policy has no effective settings to report.
        policy: resource.spec.validate().ok().and_then(|()| {
            decision_policy(resource, status.last_scaling_request_time.as_deref(), now).ok()
        }),
    }
}

pub(super) fn finish(
    resource: &DatabaseAutoscaler,
    observation: &Observation,
    status: &mut DatabaseAutoscalerStatus,
    now: DateTime<Utc>,
) -> Result<()> {
    let condition = status
        .conditions
        .first()
        .context("missing reconciliation outcome")?;
    let policy = decision_policy(resource, status.last_scaling_request_time.as_deref(), now)?;
    let rows = &status.shards;
    let mut decision = ScalingDecision {
        action: DecisionAction::Hold,
        reason: condition.reason.clone(),
        message: condition.message.clone(),
        operation_id: None,
        triggering_shards: drivers(rows).map(|e| e.shard_id.clone()).collect(),
        blockers: Vec::new(),
        policy: Some(policy.clone()),
    };

    let previous = resource.status.as_ref().and_then(|s| {
        s.operation_journal
            .iter()
            .rev()
            .find(|op| !op.phase.is_terminal())
    });
    let operation = status
        .operation_journal
        .iter_mut()
        .rev()
        .find(|op| !op.phase.is_terminal() || previous.is_some_and(|p| p.id == op.id));
    if let Some(op) = operation {
        decision.operation_id = Some(op.id.clone());
        if condition.reason == "OperationPlanned" {
            op.snapshot = Some(DecisionSnapshot {
                policy,
                triggering_shards: decision.triggering_shards.clone(),
                shards: rows.iter().filter_map(|s| s.evidence.clone()).collect(),
            });
        }
        if let Some(snapshot) = &op.snapshot {
            decision
                .triggering_shards
                .clone_from(&snapshot.triggering_shards);
        }
        if op.phase.is_terminal() {
            let timeline = op.timeline.get_or_insert_default();
            timeline.finished_at = Some(now.to_rfc3339());
            timeline.outcome_reason = Some(condition.reason.clone());
            timeline.outcome_message = Some(condition.message.clone());
            if condition.reason == "OperationSucceeded" {
                timeline.converged_at = Some(now.to_rfc3339());
            }
        }
        if matches!(
            condition.reason.as_str(),
            "OperationPlanned" | "ScaleRequestAccepted"
        ) {
            decision.action = match op.direction {
                ScalingDirection::ScaleUp => DecisionAction::ScaleUp,
                ScalingDirection::ScaleDown => DecisionAction::ScaleDown,
            };
            if let Some(snapshot) = &op.snapshot
                && let Some(trigger) = snapshot
                    .shards
                    .iter()
                    .find(|e| snapshot.triggering_shards.contains(&e.shard_id))
            {
                decision.reason.clone_from(&trigger.trigger);
            }
        }
    }

    match condition.reason.as_str() {
        "TargetConverging" | "AwaitingTargetObservation" => {
            decision.action = DecisionAction::Wait;
            decision
                .blockers
                .clone_from(&observation.convergence_blockers);
            let mut details = Vec::new();
            for row in rows {
                if let Some(issue) = &row.replication_issue {
                    details.push(format!("shard {} ({issue})", row.id));
                }
            }
            if !details.is_empty() {
                decision.blockers.push("ReplicationUnhealthy".into());
            }
            if decision.blockers.is_empty() {
                decision.blockers.push(condition.reason.clone());
            }
            decision.message = format!("Waiting for {}", decision.blockers.join(", "));
            if !details.is_empty() {
                decision
                    .message
                    .push_str(&format!(" on {}", details.join(", ")));
            }
            // The previous operation can still be converging while a directional
            // cooldown prevents the next request. It does not delay convergence.
            if let Some(policy) = &decision.policy {
                for (gate, deadline) in [
                    ("ScaleUpCooldown", policy.scale_up_cooldown_until.as_deref()),
                    (
                        "ScaleDownCooldown",
                        policy
                            .scale_down_cooldown_until
                            .as_deref()
                            .filter(|_| policy.scale_down_enabled),
                    ),
                ] {
                    if let Some(end) = deadline
                        && DateTime::parse_from_rfc3339(end)? > now
                    {
                        decision.blockers.push(gate.into());
                    }
                }
            }
        }
        "ShardPlanHeld" => {
            let mut details = Vec::new();
            for row in rows {
                let Some(e) = &row.evidence else { continue };
                for gate in &e.blockers {
                    if !decision.blockers.contains(gate) {
                        decision.blockers.push(gate.clone());
                    }
                }
                let gates = if e.blockers.is_empty() {
                    row.reason.clone()
                } else {
                    e.blockers.join(", ")
                };
                details.push(format!(
                    "shard {} {:.1}m/replica, recommends {}, holds at {} ({gates})",
                    row.id,
                    e.average_cpu_millicores,
                    row.recommended_replicas,
                    row.planned_replicas
                ));
            }
            // A quiet shard sitting at its minimum must not hide a hot shard's timer.
            let primary = rows
                .iter()
                .filter(|s| s.recommended_replicas != s.configured_replicas)
                .filter_map(|s| {
                    s.evidence
                        .as_ref()?
                        .blockers
                        .first()
                        .map(|b| (s.recommended_replicas, b))
                })
                .max_by_key(|(n, _)| *n)
                .map(|(_, gate)| gate)
                .or_else(|| decision.blockers.first());
            if let Some(gate) = primary {
                decision.reason.clone_from(gate);
            }
            decision.message = details.join(" / ");
        }
        "DrainingReplicas" => {
            decision.action = DecisionAction::Wait;
            decision.blockers.push(condition.reason.clone());
        }
        "Blocked" | "OperationTopologyConflict" | "OperationStateConflict" => {
            decision.action = DecisionAction::Error;
            decision.blockers.push(condition.reason.clone());
        }
        "DesiredCapacityReached"
        | "NoChange"
        | "OperationSucceeded"
        | "ScaleRequestAccepted"
        | "OperationPlanned"
        | "OperationCancelled" => {}
        _ => decision.blockers.push(condition.reason.clone()),
    }
    status.decision = Some(decision);
    Ok(())
}
