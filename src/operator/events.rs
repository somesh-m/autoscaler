//! Log records that outlive the resource status and its bounded journal.
use super::*;
use crate::{
    crd::DecisionAction,
    logging::{self, Level},
};
use serde_json::Value;

pub(super) fn log(resource: &DatabaseAutoscaler, level: Level, event: &str, mut fields: Value) {
    fields["namespace"] = resource.namespace().into();
    fields["autoscaler"] = resource.name_any().into();
    fields["target"] = resource.spec.target_ref.name.as_str().into();
    fields["generation"] = resource.metadata.generation.into();
    logging::emit(level, event, fields);
}

/// Operations added or changed since the stored status, in journal order.
fn changed<'a>(
    before: Option<&DatabaseAutoscalerStatus>,
    after: &'a DatabaseAutoscalerStatus,
) -> impl Iterator<Item = &'a ScalingOperation> {
    let before = before.map_or(&[][..], |status| &status.operation_journal);
    after
        .operation_journal
        .iter()
        .filter(move |op| before.iter().rfind(|old| old.id == op.id) != Some(op))
}

/// Record one evaluation. `persisted` is false when the status write failed, in
/// which case the decision and any planned operation are not durable.
pub(super) fn evaluated(
    resource: &DatabaseAutoscaler,
    status: &DatabaseAutoscalerStatus,
    persisted: bool,
) {
    let failed = status
        .decision
        .as_ref()
        .is_some_and(|d| d.action == DecisionAction::Error);
    log(
        resource,
        if failed { Level::Error } else { Level::Info },
        "decision",
        json!({
            "mode": resource.spec.mode,
            "persisted": persisted,
            "decision": status.decision,
            "traffic": status.traffic,
            "configuredReplicas": status.current_configured_replicas,
            "recommendedReplicas": status.recommended_replicas,
            "metricsObservedAt": status.last_metric_observation_time,
            "shards": status.shards.iter().map(|s| json!({
                "id": s.id,
                "configured": s.configured_replicas,
                "healthy": s.healthy_replicas,
                "recommended": s.recommended_replicas,
                "planned": s.planned_replicas,
                "decision": s.decision,
                "reason": s.reason,
                "diagnostics": s.diagnostics,
                "replicationIssue": s.replication_issue,
                "evidence": s.evidence,
            })).collect::<Vec<_>>(),
        }),
    );
    for operation in changed(resource.status.as_ref(), status) {
        log(
            resource,
            if operation.phase == ScalingOperationPhase::Failed {
                Level::Error
            } else {
                Level::Info
            },
            "operation",
            json!({
                "operationId": operation.id,
                "phase": operation.phase,
                "persisted": persisted,
                "operation": operation,
            }),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_new_or_changed_operations_are_recorded() {
        let op = |id: &str, phase: &str| {
            json!({"id": id, "direction": "ScaleUp", "fromReplicas": 2, "desiredReplicas": 3,
                "reason": "load", "phase": phase, "createdAt": "t", "updatedAt": "t"})
        };
        let status = |ops: Value| -> DatabaseAutoscalerStatus {
            serde_json::from_value(json!({ "operationJournal": ops })).unwrap()
        };
        let ids = |before: Option<&DatabaseAutoscalerStatus>, after: &DatabaseAutoscalerStatus| {
            changed(before, after)
                .map(|op| op.id.clone())
                .collect::<Vec<_>>()
        };
        let old = status(json!([op("a", "Succeeded"), op("b", "Planned")]));
        assert!(ids(Some(&old), &old).is_empty());
        assert_eq!(ids(None, &old), ["a", "b"]);
        // The oldest entry was evicted, one advanced and one is new.
        let new = status(json!([op("b", "Converging"), op("c", "Planned")]));
        assert_eq!(ids(Some(&old), &new), ["b", "c"]);
    }
}
