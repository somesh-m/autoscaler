mod events;
mod explain;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use futures::StreamExt;
use kube::{
    Api, Client, ResourceExt,
    api::{ListParams, Patch, PatchParams},
    runtime::{
        controller::{Action, Controller as KubeController, Error as ControllerError},
        watcher,
    },
};
use serde_json::json;
use thiserror::Error;

use crate::{
    adapter::{Observation, ScaleRequest, ScaleRequestOutcome, ScalingAdapter, ScalingWarning},
    adapter_factory::create_adapter,
    crd::{
        AutoscalerCondition, AutoscalerWarning, DatabaseAutoscaler, DatabaseAutoscalerStatus,
        OperationMode, ScalingDirection, ScalingOperation, ScalingOperationPhase, ShardChange,
        Strategy, TrafficStatus,
    },
    logging::{self, Level},
    metrics::{MetricFailure, MetricsProvider, WorkloadMetrics},
    policy::ScalingPolicy,
    prometheus::Prometheus,
};

const MAX_OPERATION_JOURNAL_ENTRIES: usize = 20;
const METRIC_FUTURE_TOLERANCE_SECONDS: i64 = 30;

#[derive(Debug, Error)]
pub enum OperatorError {
    #[error("Kubernetes API error: {0}")]
    Kubernetes(#[from] kube::Error),
    #[error("reconciliation failed: {0:#}")]
    Reconcile(#[from] anyhow::Error),
}

pub struct OperatorContext {
    prometheus: Prometheus,
    client: Client,
    namespace: String,
    failures: Mutex<HashMap<String, u32>>,
}

#[derive(Debug)]
struct Evaluation {
    status: DatabaseAutoscalerStatus,
}

pub async fn run(client: Client, namespace: &str, prometheus: Prometheus) {
    let resources = Api::<DatabaseAutoscaler>::namespaced(client.clone(), namespace);
    let context = Arc::new(OperatorContext {
        prometheus,
        client,
        namespace: namespace.to_owned(),
        failures: Mutex::new(HashMap::new()),
    });

    KubeController::new(resources, watcher::Config::default())
        .shutdown_on_signal()
        .run(reconcile, error_policy, context)
        .for_each(|result| async move {
            match result {
                // error_policy already logged the failure with its retry delay.
                Ok(_) | Err(ControllerError::ReconcilerFailed(..)) => {}
                Err(error) => logging::emit(
                    Level::Error,
                    "controller_stream_error",
                    json!({ "error": error.to_string() }),
                ),
            }
        })
        .await;
}

async fn reconcile(
    resource: Arc<DatabaseAutoscaler>,
    context: Arc<OperatorContext>,
) -> Result<Action, OperatorError> {
    let name = resource.name_any();
    let key = format!("{}/{}", context.namespace, name);
    let interval = resource.spec.reconcile_interval();
    let now = Utc::now();

    if let Err(error) = resource.spec.validate() {
        let status = failure_status(&resource, "InvalidConfiguration", &error.to_string(), now);
        patch_status(&context, &resource, &status).await?;
        reset_failures(&context, &key);
        return Ok(Action::await_change());
    }

    if let Some(conflict) = conflicting_policy(&resource, &context).await? {
        let status = failure_status(
            &resource,
            "ConflictingPolicy",
            &format!("another DatabaseAutoscaler targets the same cluster: {conflict}"),
            now,
        );
        patch_status(&context, &resource, &status).await?;
        reset_failures(&context, &key);
        return Ok(Action::requeue(interval));
    }

    let (adapter, metrics) = create_adapter(
        context.client.clone(),
        &context.namespace,
        &resource.spec,
        context.prometheus.clone(),
    )?;
    let evaluation =
        match evaluate_resource(&resource, adapter.as_ref(), metrics.as_ref(), now).await {
            Ok(evaluation) => evaluation,
            Err(error) => {
                let status = failure_status(
                    &resource,
                    failure_reason(&error),
                    &format!("{error:#}"),
                    now,
                );
                patch_status(&context, &resource, &status).await?;
                return Err(OperatorError::Reconcile(error));
            }
        };

    patch_status(&context, &resource, &evaluation.status).await?;
    reset_failures(&context, &key);
    Ok(Action::requeue(interval))
}

fn error_policy(
    resource: Arc<DatabaseAutoscaler>,
    error: &OperatorError,
    context: Arc<OperatorContext>,
) -> Action {
    let key = format!("{}/{}", context.namespace, resource.name_any());
    let failures = {
        let mut state = context
            .failures
            .lock()
            .expect("failure state mutex poisoned");
        let failures = state.entry(key).or_insert(0);
        *failures = failures.saturating_add(1);
        *failures
    };
    let exponent = failures.saturating_sub(1).min(4);
    let seconds = 5_u64.saturating_mul(1_u64 << exponent).min(60);
    events::log(
        &resource,
        Level::Error,
        "reconcile_error",
        json!({"attempt": failures, "retrySeconds": seconds, "error": error.to_string()}),
    );
    Action::requeue(Duration::from_secs(seconds))
}

async fn conflicting_policy(
    resource: &DatabaseAutoscaler,
    context: &OperatorContext,
) -> Result<Option<String>, kube::Error> {
    let api = Api::<DatabaseAutoscaler>::namespaced(context.client.clone(), &context.namespace);
    let policies = api.list(&ListParams::default()).await?;
    Ok(find_conflicting_policy(resource, &policies.items))
}

fn find_conflicting_policy(
    resource: &DatabaseAutoscaler,
    policies: &[DatabaseAutoscaler],
) -> Option<String> {
    policies
        .iter()
        .filter(|candidate| candidate.metadata.deletion_timestamp.is_none())
        .filter(|candidate| candidate.name_any() != resource.name_any())
        .find(|candidate| candidate.spec.target_ref == resource.spec.target_ref)
        .map(ResourceExt::name_any)
}

async fn patch_status(
    context: &OperatorContext,
    resource: &DatabaseAutoscaler,
    status: &DatabaseAutoscalerStatus,
) -> Result<(), kube::Error> {
    if resource.status.as_ref() == Some(status) {
        return Ok(());
    }
    let api = Api::<DatabaseAutoscaler>::namespaced(context.client.clone(), &context.namespace);
    let resource_version = resource.resource_version().unwrap_or_default();
    let written = api
        .patch_status(
            &resource.name_any(),
            &PatchParams::default(),
            &Patch::Merge(json!({
                "metadata": {"resourceVersion": resource_version},
                "status": status
            })),
        )
        .await;
    events::evaluated(resource, status, written.is_ok());
    written.map(drop)
}

fn reset_failures(context: &OperatorContext, key: &str) {
    context
        .failures
        .lock()
        .expect("failure state mutex poisoned")
        .remove(key);
}

/// Compute exactly what reconciliation would report without a CRD, status writes
/// or replay of an operation stored in an input manifest.
pub async fn preview(
    mut resource: DatabaseAutoscaler,
    client: Client,
    prometheus: Prometheus,
) -> Result<DatabaseAutoscalerStatus> {
    resource.spec.validate()?;
    resource.spec.mode = OperationMode::Observe;
    resource.status = None;
    let namespace = resource
        .namespace()
        .context("preview requires metadata.namespace")?;
    let (adapter, metrics) = create_adapter(client, &namespace, &resource.spec, prometheus)?;
    Ok(
        evaluate_resource(&resource, adapter.as_ref(), metrics.as_ref(), Utc::now())
            .await?
            .status,
    )
}

fn clear_plan(status: &mut DatabaseAutoscalerStatus) {
    status.shards.clear();
    status.total_recommended_replicas = None;
    status.total_planned_replicas = None;
    status.recommended_replicas = None;
}

fn measured_capacity(
    resource: &DatabaseAutoscaler,
    observation: &Observation,
    metrics: &WorkloadMetrics,
    status: &mut DatabaseAutoscalerStatus,
    now: DateTime<Utc>,
) -> Result<CapacityRecommendation> {
    if observation.shards.is_empty() {
        return recommend_capacity(
            resource,
            observation.configured_units,
            metrics.total_cpu_millis,
            now,
        );
    }
    let rows = crate::policy::shards::plan(resource, observation, metrics, now)?;
    let recommended = rows
        .iter()
        .map(|s| s.recommended_replicas)
        .max()
        .context("no shard recommendation")?;
    let desired = rows
        .iter()
        .map(|s| s.planned_replicas)
        .max()
        .context("no shard plan")?;
    status.total_recommended_replicas =
        Some(rows.iter().map(|s| i64::from(s.recommended_replicas)).sum());
    status.total_planned_replicas = Some(rows.iter().map(|s| i64::from(s.planned_replicas)).sum());
    status.shards = rows;
    Ok(CapacityRecommendation {
        recommended,
        desired,
        source: "per-shard demand and scheduled capacity",
    })
}

fn unsupported(
    resource: &DatabaseAutoscaler,
    observation: &Observation,
) -> Option<(&'static str, &'static str)> {
    if resource.spec.strategy() == Strategy::Asymmetric {
        Some((
            "UnsupportedScalingStrategy",
            "independent shard plans are previews only on this backend",
        ))
    } else if observation.shards.len() > 1 && resource.spec.replica_scaling.is_none() {
        Some((
            "MultiShardPreview",
            "set replicaScaling.strategy to Symmetric to opt in to uniform multi-shard writes",
        ))
    } else {
        None
    }
}

struct CapacityRecommendation {
    recommended: u32,
    desired: u32,
    source: &'static str,
}

fn recommend_capacity(
    resource: &DatabaseAutoscaler,
    current: u32,
    cpu_millicores: f64,
    now: DateTime<Utc>,
) -> Result<CapacityRecommendation> {
    let policy = ScalingPolicy {
        min_units: resource.spec.min_replicas,
        max_units: resource.spec.max_replicas,
        target_cpu_millis_per_unit: resource.spec.metrics.cpu.target_millicores,
        max_scale_down_step: 1,
    };
    let (cpu, bounded_cpu) = policy.bounded_desired_units(current, cpu_millicores)?;
    let floor = resource
        .spec
        .active_scheduled_replicas(now)?
        .unwrap_or_default();
    Ok(CapacityRecommendation {
        recommended: cpu.max(floor),
        desired: bounded_cpu.max(floor),
        source: if floor >= cpu {
            "an active UTC scheduledScaling window"
        } else {
            "observed CPU"
        },
    })
}

async fn evaluate_resource<A, M>(
    resource: &DatabaseAutoscaler,
    adapter: &A,
    metrics_provider: &M,
    now: DateTime<Utc>,
) -> Result<Evaluation>
where
    A: ScalingAdapter + ?Sized,
    M: MetricsProvider + ?Sized,
{
    resource.spec.validate()?;
    let generation = resource.metadata.generation.unwrap_or_default();
    let observation = adapter.observe().await?;
    let finish = |mut status: DatabaseAutoscalerStatus| {
        explain::finish(resource, &observation, &mut status, now)?;
        Ok(Evaluation { status })
    };
    let mut status = resource.status.clone().unwrap_or_default();
    if status
        .current_configured_replicas
        .is_some_and(|previous| previous != observation.configured_units)
        || status
            .observed_generation
            .is_some_and(|previous| previous != generation)
    {
        status.low_load_since = None;
    }
    status.scaling_strategy = Some(resource.spec.strategy());
    status.target_uid = observation.target_uid.clone();
    status.total_configured_replicas = Some(if observation.shards.is_empty() {
        i64::from(observation.configured_units)
    } else {
        observation
            .shards
            .values()
            .map(|s| i64::from(s.configured))
            .sum()
    });
    status.total_healthy_replicas = observation.healthy_units.map(i64::from);
    status.current_configured_replicas = Some(observation.configured_units);
    status.observed_replicas = observation.observed_units;
    status.healthy_replicas = observation.healthy_units;
    status.observed_generation = Some(generation);
    status.warnings.clear();
    status.traffic = None;
    if resource.spec.traffic_management.enabled
        && resource.spec.mode == OperationMode::Apply
        && observation.observation_only_reason.is_none()
    {
        status.traffic = admit_traffic(resource, adapter, &observation, &status).await;
    }

    // A topology can be measurable without supporting the policy's unit
    // semantics. This also takes precedence over replaying a journaled plan.
    if let Some(reason) = &observation.observation_only_reason {
        status.low_load_since = None;
        clear_plan(&mut status);
        if !observation.operation_in_progress {
            let metrics = metrics_provider.collect(&observation.metric_target).await?;
            validate_metric_freshness(&metrics, now, resource.spec.metrics.cpu.max_age_seconds)?;
            status.observed_cpu_millicores = Some(metrics.total_cpu_millis);
            status.last_metric_observation_time = Some(metrics.observed_at);
        }
        set_conditions(
            &mut status,
            vec![
                condition(
                    "Scaling",
                    "False",
                    "ObservationOnly",
                    reason,
                    generation,
                    now,
                ),
                condition(
                    "Ready",
                    "False",
                    "UnsupportedScalingTopology",
                    reason,
                    generation,
                    now,
                ),
            ],
        );
        return finish(status);
    }

    if let Some(active_index) = status
        .operation_journal
        .iter()
        .rposition(|operation| !operation.phase.is_terminal())
    {
        status.low_load_since = None;
        reconcile_active_operation(
            resource,
            adapter,
            metrics_provider,
            &observation,
            &mut status,
            active_index,
            now,
        )
        .await?;
        let operation = &status.operation_journal[active_index];
        // On error the stored operation stays active, so the next cycle retries.
        if matches!(
            operation.phase,
            ScalingOperationPhase::Cancelled | ScalingOperationPhase::Failed
        ) && operation
            .timeline
            .as_ref()
            .is_some_and(|t| t.drain_started_at.is_some())
        {
            adapter
                .undrain_traffic(&observation.metric_target)
                .await
                .context("failed to return drained replicas to service")?;
        }
        if (operation.direction == ScalingDirection::ScaleUp
            && operation.phase != ScalingOperationPhase::Cancelled)
            || (operation.phase == ScalingOperationPhase::Converging
                && resource.spec.mode == OperationMode::Apply
                && resource.spec.scale_down.enabled)
        {
            status.warnings = operation.warnings.clone();
        }
        return finish(status);
    }

    if observation.operation_in_progress {
        clear_plan(&mut status);
        status.low_load_since = None;
        set_conditions(
            &mut status,
            vec![
                condition(
                    "Scaling",
                    "True",
                    "TargetConverging",
                    "the target database has not converged to its configured capacity",
                    generation,
                    now,
                ),
                condition(
                    "Ready",
                    "False",
                    "TargetConverging",
                    "waiting for the database operator and replicas to become ready",
                    generation,
                    now,
                ),
            ],
        );
        return finish(status);
    }

    let previous_metric_observation_time = status.last_metric_observation_time.clone();
    let metrics = metrics_provider.collect(&observation.metric_target).await?;
    validate_metric_freshness(&metrics, now, resource.spec.metrics.cpu.max_age_seconds)?;
    let CapacityRecommendation {
        recommended,
        desired,
        source,
    } = measured_capacity(resource, &observation, &metrics, &mut status, now)?;
    status.recommended_replicas = Some(recommended);
    status.observed_cpu_millicores = Some(metrics.total_cpu_millis);
    status.last_metric_observation_time = Some(metrics.observed_at.clone());

    if let Some((reason, message)) = unsupported(resource, &observation) {
        if resource.spec.strategy() == Strategy::Asymmetric {
            status.recommended_replicas = None;
        }
        set_conditions(
            &mut status,
            vec![
                condition("Scaling", "False", reason, message, generation, now),
                condition(
                    "Ready",
                    if resource.spec.mode == OperationMode::Observe {
                        "True"
                    } else {
                        "False"
                    },
                    reason,
                    message,
                    generation,
                    now,
                ),
            ],
        );
        return finish(status);
    }
    let healthy = observation.healthy_units.map(i64::from) == status.total_configured_replicas;
    let ready_condition = condition(
        "Ready",
        if healthy { "True" } else { "False" },
        if healthy {
            "TargetHealthy"
        } else {
            "TargetUnhealthy"
        },
        if healthy {
            "all configured database replicas are healthy"
        } else {
            "the target does not report all configured replicas as healthy"
        },
        generation,
        now,
    );

    if !status.shards.is_empty()
        && desired == observation.configured_units
        && status.shards.iter().any(|s| s.reason != "AtTarget")
    {
        let holds = status
            .shards
            .iter()
            .map(|s| format!("{}: {}", s.id, s.reason))
            .collect::<Vec<_>>()
            .join(", ");
        set_conditions(
            &mut status,
            vec![
                condition("Scaling", "False", "ShardPlanHeld", &holds, generation, now),
                ready_condition,
            ],
        );
        return finish(status);
    }
    if recommended == observation.configured_units {
        status.low_load_since = None;
        set_conditions(
            &mut status,
            vec![
                condition(
                    "Scaling",
                    "False",
                    "DesiredCapacityReached",
                    "configured capacity already matches the recommendation",
                    generation,
                    now,
                ),
                ready_condition,
            ],
        );
        return finish(status);
    }

    let direction = if recommended > observation.configured_units {
        ScalingDirection::ScaleUp
    } else {
        ScalingDirection::ScaleDown
    };
    let reason = if status.shards.is_empty() {
        format!(
            "{source} recommends scaling from {} to {desired} replicas (raw recommendation {recommended})",
            observation.configured_units
        )
    } else {
        explain::plan_message(&status.shards, observation.configured_units, desired)
    };
    // Keep scale-up previews. A lower recommendation alone doesn't retire a replica.
    if direction == ScalingDirection::ScaleUp {
        let request = scale_request(
            resource,
            &observation,
            desired,
            metrics.total_cpu_millis,
            reason.clone(),
        );
        status.warnings = assess_warnings(adapter, &request, &observation.metric_target).await?;
        log_warnings(resource, &status.warnings);
    }

    if resource.spec.mode == OperationMode::Observe {
        status.low_load_since = None;
        set_conditions(
            &mut status,
            vec![
                condition(
                    "Scaling",
                    "False",
                    "ObserveMode",
                    &format!("{reason}; no mutation was requested"),
                    generation,
                    now,
                ),
                ready_condition,
            ],
        );
        return finish(status);
    }

    if direction == ScalingDirection::ScaleDown && status.shards.is_empty() {
        if !resource.spec.scale_down.enabled {
            status.low_load_since = None;
            set_conditions(
                &mut status,
                vec![
                    condition(
                        "Scaling",
                        "False",
                        "ScaleDownDisabled",
                        "the recommendation is lower than current capacity, but spec.scaleDown.enabled is false",
                        generation,
                        now,
                    ),
                    ready_condition,
                ],
            );
            return finish(status);
        }

        if !healthy {
            status.low_load_since = None;
            set_conditions(
                &mut status,
                vec![
                    condition(
                        "Scaling",
                        "False",
                        "ScaleDownTargetUnhealthy",
                        "scale-down requires every configured database replica to be healthy",
                        generation,
                        now,
                    ),
                    ready_condition,
                ],
            );
            return finish(status);
        }

        if let Some(last_request) = status.last_scaling_request_time.as_deref() {
            let requested_at = parse_status_time(last_request, "lastScalingRequestTime")?;
            let cooldown =
                chrono::Duration::seconds(i64::from(resource.spec.scale_down.cooldown_seconds));
            if now.signed_duration_since(requested_at) < cooldown {
                status.low_load_since = None;
                set_conditions(
                    &mut status,
                    vec![
                        condition(
                            "Scaling",
                            "False",
                            "ScaleDownCooldown",
                            "waiting for the scale-down cooldown after the previous scaling request",
                            generation,
                            now,
                        ),
                        ready_condition,
                    ],
                );
                return finish(status);
            }
            // Older controllers omitted cleared timestamps from status merge patches.
            if let Some(since) = status.low_load_since.as_deref()
                && parse_status_time(since, "lowLoadSince")?.signed_duration_since(requested_at)
                    < cooldown
            {
                status.low_load_since = None;
            }
        }

        if let Some(previous) = previous_metric_observation_time.as_deref() {
            let previous = parse_status_time(previous, "lastMetricObservationTime")?;
            let current = parse_status_time(&metrics.observed_at, "metric timestamp")?;
            let maximum_gap = i64::from(resource.spec.metrics.cpu.max_age_seconds)
                .max(i64::from(resource.spec.reconcile_interval_seconds).saturating_mul(2));
            if current.signed_duration_since(previous) > chrono::Duration::seconds(maximum_gap) {
                status.low_load_since = None;
            }
        }

        let low_load_since = match status.low_load_since.as_deref() {
            Some(value) => parse_status_time(value, "lowLoadSince")?,
            None => {
                status.low_load_since = Some(now.to_rfc3339());
                set_conditions(
                    &mut status,
                    vec![
                        condition(
                            "Scaling",
                            "False",
                            "ScaleDownStabilizing",
                            "low load was observed; waiting for the configured stabilization window",
                            generation,
                            now,
                        ),
                        ready_condition,
                    ],
                );
                return finish(status);
            }
        };
        let stabilization = chrono::Duration::seconds(i64::from(
            resource.spec.scale_down.stabilization_window_seconds,
        ));
        if now.signed_duration_since(low_load_since) < stabilization {
            set_conditions(
                &mut status,
                vec![
                    condition(
                        "Scaling",
                        "False",
                        "ScaleDownStabilizing",
                        "low load remains below target; stabilization window has not elapsed",
                        generation,
                        now,
                    ),
                    ready_condition,
                ],
            );
            return finish(status);
        }
    } else {
        status.low_load_since = None;
    }

    let operation_warnings = status.warnings.clone();

    plan_operation(
        resource,
        &mut status,
        direction,
        observation.configured_units,
        desired,
        reason.clone(),
        metrics.total_cpu_millis,
        operation_warnings,
        now,
    );
    status.low_load_since = None;
    set_conditions(
        &mut status,
        vec![
            condition(
                "Scaling",
                "True",
                "OperationPlanned",
                &format!("{reason}; the durable plan will be applied on the next reconciliation"),
                generation,
                now,
            ),
            ready_condition,
        ],
    );
    finish(status)
}

/// Failure here must not stop scaling, so it is reported instead of returned.
async fn admit_traffic<A: ScalingAdapter + ?Sized>(
    resource: &DatabaseAutoscaler,
    adapter: &A,
    observation: &Observation,
    status: &DatabaseAutoscalerStatus,
) -> Option<TrafficStatus> {
    let retiring_from = status
        .operation_journal
        .iter()
        .rfind(|op| !op.phase.is_terminal() && op.direction == ScalingDirection::ScaleDown)
        .map(|op| op.desired_replicas);
    match adapter
        .admit_traffic(&observation.metric_target, retiring_from)
        .await
    {
        Ok(traffic) => Some(traffic),
        Err(error) => {
            events::log(
                resource,
                Level::Error,
                "traffic_error",
                json!({"error": format!("{error:#}")}),
            );
            None
        }
    }
}

/// Returns true once the retiring replicas are idle and may be removed.
async fn drain_before_removal<A: ScalingAdapter + ?Sized>(
    resource: &DatabaseAutoscaler,
    adapter: &A,
    observation: &Observation,
    request: &ScaleRequest,
    status: &mut DatabaseAutoscalerStatus,
    operation_index: usize,
    now: DateTime<Utc>,
) -> Result<bool> {
    let entry = &mut status.operation_journal[operation_index];
    let timeline = entry.timeline.get_or_insert_default();
    let since = timeline
        .drain_started_at
        .as_deref()
        .map(|value| parse_status_time(value, "drainStartedAt"))
        .transpose()?;
    let progress = adapter
        .drain_traffic(request, &observation.metric_target, since)
        .await?;
    if progress.started {
        timeline
            .drain_started_at
            .get_or_insert_with(|| now.to_rfc3339());
    }
    if progress.started && progress.blockers.is_empty() {
        timeline.drained_at = Some(now.to_rfc3339());
        return Ok(true);
    }
    let timeout = resource.spec.traffic_management.drain_timeout_seconds;
    let blockers = progress.blockers.join(", ");
    let timed_out = since.is_some_and(|t| now - t >= chrono::Duration::seconds(timeout.into()));
    let (state, reason, message) = if timed_out {
        entry.phase = ScalingOperationPhase::Cancelled;
        entry.updated_at = now.to_rfc3339();
        (
            "False",
            "DrainTimedOut",
            format!("still busy after {timeout}s, returning replicas to service: {blockers}"),
        )
    } else {
        ("True", "DrainingReplicas", blockers)
    };
    set_conditions(
        status,
        vec![condition(
            "Scaling",
            state,
            reason,
            &message,
            resource.metadata.generation.unwrap_or_default(),
            now,
        )],
    );
    Ok(false)
}

async fn reconcile_active_operation<A: ScalingAdapter + ?Sized, M: MetricsProvider + ?Sized>(
    resource: &DatabaseAutoscaler,
    adapter: &A,
    metrics_provider: &M,
    observation: &Observation,
    status: &mut DatabaseAutoscalerStatus,
    operation_index: usize,
    now: DateTime<Utc>,
) -> Result<()> {
    let generation = resource.metadata.generation.unwrap_or_default();
    let operation = status.operation_journal[operation_index].clone();

    let layout_matches = if operation.changes.is_empty() {
        observation.shards.len() <= 1
    } else {
        operation.changes.len() == observation.shards.len()
            && operation
                .changes
                .iter()
                .zip(observation.shards.keys())
                .all(|(change, id)| {
                    &change.shard_id == id
                        && change.from_replicas == operation.from_replicas
                        && change.desired_replicas == operation.desired_replicas
                })
    };
    if !layout_matches
        || operation
            .target_uid
            .as_ref()
            .is_some_and(|uid| Some(uid) != observation.target_uid.as_ref())
    {
        clear_plan(status);
        set_conditions(
            status,
            vec![condition(
                "Ready",
                "False",
                "OperationTopologyConflict",
                "target identity or shard set changed; inspect pending operation",
                generation,
                now,
            )],
        );
        return Ok(());
    }
    if observation.configured_units == operation.desired_replicas {
        let expected = status.total_configured_replicas;
        let timeline = status.operation_journal[operation_index]
            .timeline
            .get_or_insert_default();
        timeline
            .configuration_observed_at
            .get_or_insert_with(|| now.to_rfc3339());
        if observation.observed_units.map(i64::from) == expected
            && (if observation.shards.is_empty() {
                observation.healthy_units.map(i64::from) == expected
            } else {
                observation
                    .shards
                    .values()
                    .all(|s| s.observed == s.configured && s.healthy == s.configured)
            })
        {
            timeline
                .pods_ready_at
                .get_or_insert_with(|| now.to_rfc3339());
        }
        let mut converged = !observation.operation_in_progress
            && observation.observed_units.map(i64::from) == expected
            && observation.healthy_units.map(i64::from) == expected;
        if converged
            && (observation.shards.len() > 1
                || (!observation.shards.is_empty() && resource.spec.replica_scaling.is_some()))
        {
            let sample = metrics_provider.collect(&observation.metric_target).await?;
            validate_metric_freshness(&sample, now, resource.spec.metrics.cpu.max_age_seconds)?;
            measured_capacity(resource, observation, &sample, status, now)?;
            status.observed_cpu_millicores = Some(sample.total_cpu_millis);
            status.last_metric_observation_time = Some(sample.observed_at);
            converged = sample.replication_issues.is_empty();
        } else {
            clear_plan(status);
        }
        let phase = if converged {
            ScalingOperationPhase::Succeeded
        } else {
            ScalingOperationPhase::Converging
        };
        if operation.phase != phase {
            status.operation_journal[operation_index].phase = phase;
            status.operation_journal[operation_index].updated_at = now.to_rfc3339();
        }
        set_conditions(
            status,
            vec![
                condition(
                    "Scaling",
                    if converged { "False" } else { "True" },
                    if converged {
                        "OperationSucceeded"
                    } else {
                        "TargetConverging"
                    },
                    if converged {
                        "the target database converged to the journaled desired capacity"
                    } else {
                        "waiting for replica cleanup, database health and operator synchronization"
                    },
                    generation,
                    now,
                ),
                condition(
                    "Ready",
                    if converged { "True" } else { "False" },
                    if converged {
                        "TargetHealthy"
                    } else {
                        "AwaitingConvergence"
                    },
                    if converged {
                        "all configured database replicas are healthy"
                    } else {
                        "a successful patch is not successful database convergence"
                    },
                    generation,
                    now,
                ),
            ],
        );
        return Ok(());
    }

    if observation.configured_units != operation.from_replicas {
        status.operation_journal[operation_index].phase = ScalingOperationPhase::Failed;
        status.operation_journal[operation_index].updated_at = now.to_rfc3339();
        set_conditions(
            status,
            vec![
                condition(
                    "Error",
                    "True",
                    "OperationStateConflict",
                    "target capacity matches neither the journaled source nor desired capacity",
                    generation,
                    now,
                ),
                condition(
                    "Ready",
                    "False",
                    "OperationStateConflict",
                    "manual inspection is required before another scaling operation",
                    generation,
                    now,
                ),
            ],
        );
        return Ok(());
    }

    let down_disabled =
        operation.direction == ScalingDirection::ScaleDown && !resource.spec.scale_down.enabled;
    let policy_changed = resource
        .status
        .as_ref()
        .and_then(|previous| previous.observed_generation)
        .is_some_and(|previous| previous != generation);
    // A window may open, expire or be disabled between journaling and application.
    let plan_changed =
        if operation.changes.is_empty() && operation.phase == ScalingOperationPhase::Planned {
            let recommendation = recommend_capacity(
                resource,
                operation.from_replicas,
                operation
                    .observed_cpu_millicores
                    .context("planned operation missing CPU observation")?,
                now,
            )?;
            recommendation.desired != operation.desired_replicas
        } else {
            false
        };
    if operation.phase == ScalingOperationPhase::Planned
        && (resource.spec.mode == OperationMode::Observe
            || down_disabled
            || policy_changed
            || operation.policy_generation.is_some_and(|g| g != generation)
            || operation.strategy != resource.spec.strategy()
            || unsupported(resource, observation).is_some()
            || plan_changed)
    {
        status.operation_journal[operation_index].phase = ScalingOperationPhase::Cancelled;
        status.operation_journal[operation_index].updated_at = now.to_rfc3339();
        set_conditions(
            status,
            vec![condition(
                "Scaling",
                "False",
                "OperationCancelled",
                if down_disabled {
                    "scale-down was disabled before the journaled request was applied"
                } else if resource.spec.mode == OperationMode::Observe {
                    "operation mode changed to Observe before the journaled request was applied"
                } else {
                    "policy or scheduled capacity changed before application, re-evaluating capacity"
                },
                generation,
                now,
            )],
        );
        return Ok(());
    }

    if operation.phase == ScalingOperationPhase::Converging {
        set_conditions(
            status,
            vec![
                condition(
                    "Scaling",
                    "True",
                    "AwaitingTargetObservation",
                    "the scale request was accepted; waiting for configured capacity to reflect it",
                    generation,
                    now,
                ),
                condition(
                    "Ready",
                    "False",
                    "AwaitingConvergence",
                    "the journal prevents a redundant patch while the accepted request converges",
                    generation,
                    now,
                ),
            ],
        );
        return Ok(());
    }

    if observation.operation_in_progress {
        clear_plan(status);
        set_conditions(
            status,
            vec![
                condition(
                    "Scaling",
                    "True",
                    "TargetConverging",
                    "waiting for the target to become stable before applying the journaled operation",
                    generation,
                    now,
                ),
                condition(
                    "Ready",
                    "False",
                    "TargetConverging",
                    "the target database is not ready for another topology change",
                    generation,
                    now,
                ),
            ],
        );
        return Ok(());
    }

    // A persisted plan can outlive its scrape or the pods that produced it.
    // Only re-read before submitting a request, never while tracking convergence.
    let current = metrics_provider.collect(&observation.metric_target).await?;
    validate_metric_freshness(&current, now, resource.spec.metrics.cpu.max_age_seconds)?;
    let recommendation = measured_capacity(resource, observation, &current, status, now)?;
    status.observed_cpu_millicores = Some(current.total_cpu_millis);
    status.last_metric_observation_time = Some(current.observed_at);
    status.recommended_replicas = Some(recommendation.recommended);
    if recommendation.desired != operation.desired_replicas {
        let entry = &mut status.operation_journal[operation_index];
        entry.phase = ScalingOperationPhase::Cancelled;
        entry.updated_at = now.to_rfc3339();
        set_conditions(
            status,
            vec![condition(
                "Scaling",
                "False",
                "OperationCancelled",
                "current CPU no longer supports the journaled request",
                generation,
                now,
            )],
        );
        return Ok(());
    }

    let request = ScaleRequest {
        current_units: operation.from_replicas,
        desired_units: operation.desired_replicas,
        min_units: resource.spec.min_replicas,
        max_units: resource.spec.max_replicas,
        total_cpu_millis: current.total_cpu_millis,
        resource_version: observation.resource_version.clone(),
        reason: operation.reason.clone(),
    };
    if operation.direction == ScalingDirection::ScaleDown
        && resource.spec.traffic_management.enabled
        && !drain_before_removal(
            resource,
            adapter,
            observation,
            &request,
            status,
            operation_index,
            now,
        )
        .await?
    {
        return Ok(());
    }
    // Inspect before mutation so an inventory error still prevents a patch.
    let warnings = assess_warnings(adapter, &request, &observation.metric_target).await?;
    let outcome = adapter.request_scale(&request).await?;

    let journal_entry = &mut status.operation_journal[operation_index];
    if operation.direction == ScalingDirection::ScaleUp
        || matches!(outcome, ScaleRequestOutcome::Applied { .. })
    {
        log_warnings(resource, &warnings);
        journal_entry.warnings = warnings;
    }
    journal_entry.updated_at = now.to_rfc3339();
    match outcome {
        ScaleRequestOutcome::Applied { resource_version } => {
            journal_entry.phase = ScalingOperationPhase::Converging;
            journal_entry.accepted_resource_version = Some(resource_version.clone());
            journal_entry.timeline.get_or_insert_default().requested_at = Some(now.to_rfc3339());
            status.last_scaling_request_time = Some(now.to_rfc3339());
            // Logged here because the patch stands even if the status write then fails.
            events::log(
                resource,
                Level::Info,
                "scale_request_accepted",
                json!({
                    "operationId": operation.id,
                    "direction": operation.direction,
                    "fromReplicas": operation.from_replicas,
                    "desiredReplicas": operation.desired_replicas,
                    "reason": operation.reason,
                    "patchResourceVersion": resource_version,
                }),
            );
            set_conditions(
                status,
                vec![
                    condition(
                        "Scaling",
                        "True",
                        "ScaleRequestAccepted",
                        &format!(
                            "{}; Kubernetes accepted the patch at resourceVersion {resource_version}",
                            operation.reason
                        ),
                        generation,
                        now,
                    ),
                    condition(
                        "Ready",
                        "False",
                        "AwaitingConvergence",
                        "a successful patch is not successful database convergence",
                        generation,
                        now,
                    ),
                ],
            );
        }
        ScaleRequestOutcome::NoChange => {
            journal_entry.phase = ScalingOperationPhase::Succeeded;
            set_conditions(
                status,
                vec![condition(
                    "Scaling",
                    "False",
                    "NoChange",
                    "adapter confirmed that no patch was required",
                    generation,
                    now,
                )],
            );
        }
        ScaleRequestOutcome::DryRun => {
            journal_entry.phase = ScalingOperationPhase::Cancelled;
            set_conditions(
                status,
                vec![condition(
                    "Scaling",
                    "False",
                    "DryRun",
                    "adapter refused mutation because it is configured for dry-run",
                    generation,
                    now,
                )],
            );
        }
        ScaleRequestOutcome::Blocked { reason } => {
            journal_entry.phase = ScalingOperationPhase::Failed;
            set_conditions(
                status,
                vec![condition(
                    "Scaling", "False", "Blocked", &reason, generation, now,
                )],
            );
        }
    }
    Ok(())
}

fn failure_reason(error: &anyhow::Error) -> &'static str {
    match error.downcast_ref::<MetricFailure>() {
        Some(MetricFailure::Stale) => "MetricsStale",
        Some(MetricFailure::Incomplete) => "MetricsIncomplete",
        Some(MetricFailure::Unavailable) => "MetricsUnavailable",
        Some(MetricFailure::Invalid) => "MetricsInvalid",
        None => "ReconcileError",
    }
}

fn validate_metric_freshness(
    metrics: &WorkloadMetrics,
    now: DateTime<Utc>,
    max_age_seconds: u32,
) -> Result<()> {
    let observed_at = parse_status_time(&metrics.observed_at, "metric timestamp")?;
    let age = now.signed_duration_since(observed_at);
    if age > chrono::Duration::seconds(i64::from(max_age_seconds)) {
        return Err(MetricFailure::Stale).with_context(|| {
            format!(
                "metric sample is stale: observed at {}, maximum age is {max_age_seconds} seconds",
                metrics.observed_at
            )
        });
    }
    if age < chrono::Duration::seconds(-METRIC_FUTURE_TOLERANCE_SECONDS) {
        return Err(MetricFailure::Invalid).with_context(|| format!("metric sample timestamp {} is more than {METRIC_FUTURE_TOLERANCE_SECONDS} seconds in the future",metrics.observed_at));
    }
    Ok(())
}

fn parse_status_time(value: &str, field: &str) -> Result<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(value)
        .map(|time| time.with_timezone(&Utc))
        .map_err(anyhow::Error::from)
        .with_context(|| format!("invalid RFC3339 {field}: {value}"))
}

fn scale_request(
    resource: &DatabaseAutoscaler,
    observation: &Observation,
    desired_units: u32,
    total_cpu_millis: f64,
    reason: String,
) -> ScaleRequest {
    ScaleRequest {
        current_units: observation.configured_units,
        desired_units,
        min_units: resource.spec.min_replicas,
        max_units: resource.spec.max_replicas,
        total_cpu_millis,
        resource_version: observation.resource_version.clone(),
        reason,
    }
}

async fn assess_warnings<A: ScalingAdapter + ?Sized>(
    adapter: &A,
    request: &ScaleRequest,
    target: &crate::adapter::MetricTarget,
) -> Result<Vec<AutoscalerWarning>> {
    let warnings = adapter.scaling_warnings(request, target).await?;
    Ok(warnings.into_iter().map(autoscaler_warning).collect())
}

fn log_warnings(resource: &DatabaseAutoscaler, warnings: &[AutoscalerWarning]) {
    for warning in warnings {
        events::log(resource, Level::Warn, "scaling_warning", json!(warning));
    }
}

fn autoscaler_warning(warning: ScalingWarning) -> AutoscalerWarning {
    AutoscalerWarning {
        code: warning.code,
        message: warning.message,
        affected_resources: warning.affected_resources,
    }
}

#[allow(clippy::too_many_arguments)]
fn plan_operation(
    resource: &DatabaseAutoscaler,
    status: &mut DatabaseAutoscalerStatus,
    direction: ScalingDirection,
    from_replicas: u32,
    desired_replicas: u32,
    reason: String,
    observed_cpu_millicores: f64,
    warnings: Vec<AutoscalerWarning>,
    now: DateTime<Utc>,
) {
    let excess = status
        .operation_journal
        .len()
        .saturating_add(1)
        .saturating_sub(MAX_OPERATION_JOURNAL_ENTRIES);
    if excess > 0 {
        status.operation_journal.drain(0..excess);
    }
    let identity = resource
        .metadata
        .uid
        .clone()
        .unwrap_or_else(|| resource.name_any());
    let timestamp = now.to_rfc3339();
    let changes = status
        .shards
        .iter()
        .map(|s| ShardChange {
            shard_id: s.id.clone(),
            from_replicas: s.configured_replicas,
            desired_replicas: s.planned_replicas,
        })
        .collect();
    status.operation_journal.push(ScalingOperation {
        snapshot: None,
        timeline: Some(Default::default()),
        changes,
        strategy: resource.spec.strategy(),
        target_uid: status.target_uid.clone(),
        policy_generation: resource.metadata.generation,
        id: format!(
            "{identity}-{}-{from_replicas}-{desired_replicas}",
            now.timestamp_micros()
        ),
        direction,
        from_replicas,
        desired_replicas,
        reason,
        phase: ScalingOperationPhase::Planned,
        created_at: timestamp.clone(),
        updated_at: timestamp,
        accepted_resource_version: None,
        observed_cpu_millicores: Some(observed_cpu_millicores),
        warnings,
    });
}

fn failure_status(
    resource: &DatabaseAutoscaler,
    reason: &str,
    message: &str,
    now: DateTime<Utc>,
) -> DatabaseAutoscalerStatus {
    let generation = resource.metadata.generation.unwrap_or_default();
    let mut status = resource.status.clone().unwrap_or_default();
    status.low_load_since = None;
    status.observed_generation = Some(generation);
    clear_plan(&mut status);
    status.warnings.clear();
    status.decision = Some(explain::failure(resource, reason, message, &status, now));
    set_conditions(
        &mut status,
        vec![
            condition("Error", "True", reason, message, generation, now),
            condition(
                "Ready",
                "False",
                reason,
                "reconciliation could not complete",
                generation,
                now,
            ),
        ],
    );
    status
}

fn set_conditions(status: &mut DatabaseAutoscalerStatus, mut conditions: Vec<AutoscalerCondition>) {
    for new_condition in &mut conditions {
        if let Some(previous) = status.conditions.iter().find(|existing| {
            existing.condition_type == new_condition.condition_type
                && existing.status == new_condition.status
                && existing.reason == new_condition.reason
                && existing.message == new_condition.message
                && existing.observed_generation == new_condition.observed_generation
        }) {
            new_condition.last_transition_time = previous.last_transition_time.clone();
        }
    }
    status.conditions = conditions;
}

fn condition(
    condition_type: &str,
    status: &str,
    reason: &str,
    message: &str,
    generation: i64,
    now: DateTime<Utc>,
) -> AutoscalerCondition {
    AutoscalerCondition {
        condition_type: condition_type.into(),
        status: status.into(),
        reason: reason.into(),
        message: message.into(),
        observed_generation: generation,
        last_transition_time: now.to_rfc3339(),
    }
}

#[cfg(test)]
mod tests {
    mod shards;
    mod traffic;
    use std::sync::atomic::{AtomicU32, Ordering};

    use async_trait::async_trait;
    use chrono::TimeZone;

    use super::*;
    use crate::{
        adapter::{MetricTarget, Observation},
        crd::{
            CpuMetricSpec, DatabaseAutoscalerSpec, MetricsSpec, OperationMode, ScaleDownSpec,
            ScalingOperationPhase, ScalingWindow, TargetReference,
        },
        metrics::WorkloadMetrics,
    };

    struct FakeAdapter {
        observation: Observation,
        outcome: Result<ScaleRequestOutcome, &'static str>,
        requests: AtomicU32,
    }

    struct WarningAdapter(FakeAdapter);
    struct WarningFailureAdapter(FakeAdapter);

    #[async_trait]
    impl ScalingAdapter for WarningAdapter {
        fn name(&self) -> &'static str {
            "warning-fake"
        }

        async fn observe(&self) -> Result<Observation> {
            self.0.observe().await
        }

        async fn scaling_warnings(
            &self,
            request: &ScaleRequest,
            _target: &MetricTarget,
        ) -> Result<Vec<ScalingWarning>> {
            if request.desired_units < request.current_units {
                return Ok(vec![ScalingWarning {
                    code: "NonReplicatedTableDataLossOnScaleDown".into(),
                    message: "local data will be lost".into(),
                    affected_resources: vec!["default.orders [MergeTree]".into()],
                }]);
            }
            Ok(vec![ScalingWarning {
                code: "NonReplicatedTablesNotCopiedOnScaleUp".into(),
                message: "table data will not be copied".into(),
                affected_resources: vec!["default.orders [MergeTree] on replica(s) 0-0".into()],
            }])
        }

        async fn request_scale(&self, request: &ScaleRequest) -> Result<ScaleRequestOutcome> {
            self.0.request_scale(request).await
        }
    }

    #[async_trait]
    impl ScalingAdapter for WarningFailureAdapter {
        fn name(&self) -> &'static str {
            "warning-failure-fake"
        }

        async fn observe(&self) -> Result<Observation> {
            self.0.observe().await
        }

        async fn scaling_warnings(
            &self,
            _request: &ScaleRequest,
            _target: &MetricTarget,
        ) -> Result<Vec<ScalingWarning>> {
            anyhow::bail!("table inventory unavailable")
        }

        async fn request_scale(&self, request: &ScaleRequest) -> Result<ScaleRequestOutcome> {
            self.0.request_scale(request).await
        }
    }

    #[async_trait]
    impl ScalingAdapter for FakeAdapter {
        fn name(&self) -> &'static str {
            "fake"
        }

        async fn observe(&self) -> Result<Observation> {
            Ok(self.observation.clone())
        }

        async fn request_scale(&self, _request: &ScaleRequest) -> Result<ScaleRequestOutcome> {
            self.requests.fetch_add(1, Ordering::SeqCst);
            self.outcome.clone().map_err(anyhow::Error::msg)
        }
    }

    struct FakeMetrics(Result<WorkloadMetrics, &'static str>);

    #[async_trait]
    impl MetricsProvider for FakeMetrics {
        async fn collect(&self, _target: &crate::adapter::MetricTarget) -> Result<WorkloadMetrics> {
            self.0.clone().map_err(anyhow::Error::msg)
        }
    }

    fn resource(mode: OperationMode) -> DatabaseAutoscaler {
        let mut resource = DatabaseAutoscaler::new(
            "analytics-autoscaler",
            DatabaseAutoscalerSpec {
                target_ref: TargetReference {
                    api_version: "clickhouse.com/v1alpha1".into(),
                    kind: "ClickHouseCluster".into(),
                    name: "analytics".into(),
                },
                min_replicas: 2,
                max_replicas: 6,
                replica_scaling: None,
                scale_up: Default::default(),
                workload_analysis: Default::default(),
                metrics: MetricsSpec {
                    memory: Default::default(),
                    concurrency: Default::default(),
                    table_inventory: Default::default(),
                    replication: Default::default(),
                    workload: Default::default(),
                    latency: Default::default(),
                    cpu: CpuMetricSpec {
                        scale_up_threshold_percent: 100,
                        scale_down_threshold_percent: 100,
                        max_skew_ratio: 2.,
                        target_millicores: 700.0,
                        max_age_seconds: 60,
                    },
                },
                reconcile_interval_seconds: 15,
                mode,
                scale_down: Default::default(),
                traffic_management: Default::default(),
                scheduled_scaling: Default::default(),
            },
        );
        resource.metadata.namespace = Some("clickhouse-lab".into());
        resource.metadata.generation = Some(7);
        resource
    }

    fn observation(current: u32, progressing: bool) -> Observation {
        Observation {
            configured_units: current,
            observed_units: Some(current),
            healthy_units: Some(current),
            shards: Default::default(),
            target_uid: None,
            observation_only_reason: None,
            convergence_blockers: Vec::new(),
            operation_in_progress: progressing,
            resource_version: "123".into(),
            metric_target: MetricTarget {
                namespace: "clickhouse-lab".into(),
                pods: Default::default(),
            },
        }
    }

    fn metrics(cpu: f64) -> FakeMetrics {
        metrics_at(cpu, now())
    }

    fn metrics_at(cpu: f64, observed_at: DateTime<Utc>) -> FakeMetrics {
        FakeMetrics(Ok(WorkloadMetrics {
            replicas: vec![],
            analysis: Default::default(),
            replication_issues: Default::default(),
            sampled_units: 3,
            total_cpu_millis: cpu,
            observed_at: observed_at.to_rfc3339(),
        }))
    }

    fn now() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 22, 8, 0, 0).unwrap()
    }

    #[tokio::test]
    async fn observe_mode_never_mutates_the_database() {
        let adapter = FakeAdapter {
            observation: observation(3, false),
            outcome: Ok(ScaleRequestOutcome::Applied {
                resource_version: "124".into(),
            }),
            requests: AtomicU32::new(0),
        };
        let evaluation = evaluate_resource(
            &resource(OperationMode::Observe),
            &adapter,
            &metrics(2998.58),
            now(),
        )
        .await
        .unwrap();
        assert_eq!(evaluation.status.recommended_replicas, Some(5));
        assert_eq!(adapter.requests.load(Ordering::SeqCst), 0);
        assert_eq!(evaluation.status.conditions[0].reason, "ObserveMode");
    }

    #[tokio::test]
    async fn apply_mode_persists_scale_up_before_requesting_it() {
        let adapter = FakeAdapter {
            observation: observation(3, false),
            outcome: Ok(ScaleRequestOutcome::Applied {
                resource_version: "124".into(),
            }),
            requests: AtomicU32::new(0),
        };
        let mut configured = resource(OperationMode::Apply);
        let planned = evaluate_resource(&configured, &adapter, &metrics(2998.58), now())
            .await
            .unwrap();
        assert_eq!(adapter.requests.load(Ordering::SeqCst), 0);
        assert_eq!(planned.status.conditions[0].reason, "OperationPlanned");
        assert_eq!(planned.status.operation_journal.len(), 1);
        assert_eq!(
            planned.status.operation_journal[0].phase,
            ScalingOperationPhase::Planned
        );

        configured.status = Some(planned.status);
        let requested = evaluate_resource(&configured, &adapter, &metrics(2998.58), now())
            .await
            .unwrap();
        assert_eq!(adapter.requests.load(Ordering::SeqCst), 1);
        assert_eq!(
            requested.status.conditions[0].reason,
            "ScaleRequestAccepted"
        );
        assert_eq!(requested.status.conditions[1].reason, "AwaitingConvergence");
        assert!(requested.status.last_scaling_request_time.is_some());
    }

    #[tokio::test]
    async fn journal_replay_requires_fresh_matching_metrics_and_scalable_topology() {
        let mut adapter = FakeAdapter {
            observation: observation(3, false),
            outcome: Err("unexpected request"),
            requests: AtomicU32::new(0),
        };
        let mut configured = resource(OperationMode::Apply);
        configured.status = Some(
            evaluate_resource(&configured, &adapter, &metrics(3000.), now())
                .await
                .unwrap()
                .status,
        );
        for unavailable in [
            FakeMetrics(Err("Prometheus down")),
            metrics_at(3000., now() - chrono::Duration::seconds(61)),
        ] {
            assert!(
                evaluate_resource(&configured, &adapter, &unavailable, now())
                    .await
                    .is_err()
            );
        }
        let changed = evaluate_resource(&configured, &adapter, &metrics(100.), now())
            .await
            .unwrap();
        assert_eq!(
            changed.status.operation_journal[0].phase,
            ScalingOperationPhase::Cancelled
        );
        adapter.observation.observation_only_reason = Some("unsupported layout".into());
        let blocked = evaluate_resource(&configured, &adapter, &metrics(3200.), now())
            .await
            .unwrap();
        assert_eq!(blocked.status.observed_cpu_millicores, Some(3200.));
        assert_eq!(blocked.status.recommended_replicas, None);
        assert_eq!(blocked.status.conditions[0].reason, "ObservationOnly");
        assert_eq!(adapter.requests.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn adapter_warnings_are_persisted_in_status_and_operation_journal() {
        let adapter = WarningAdapter(FakeAdapter {
            observation: observation(3, false),
            outcome: Ok(ScaleRequestOutcome::Applied {
                resource_version: "124".into(),
            }),
            requests: AtomicU32::new(0),
        });
        let evaluation = evaluate_resource(
            &resource(OperationMode::Apply),
            &adapter,
            &metrics(2998.58),
            now(),
        )
        .await
        .unwrap();

        assert_eq!(evaluation.status.warnings.len(), 1);
        assert_eq!(
            evaluation.status.warnings[0].code,
            "NonReplicatedTablesNotCopiedOnScaleUp"
        );
        assert_eq!(
            evaluation.status.operation_journal[0].warnings,
            evaluation.status.warnings
        );
        assert_eq!(adapter.0.requests.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn unavailable_table_inventory_prevents_scale_request() {
        let adapter = WarningFailureAdapter(FakeAdapter {
            observation: observation(3, false),
            outcome: Ok(ScaleRequestOutcome::Applied {
                resource_version: "124".into(),
            }),
            requests: AtomicU32::new(0),
        });
        let result = evaluate_resource(
            &resource(OperationMode::Apply),
            &adapter,
            &metrics(2998.58),
            now(),
        )
        .await;

        assert!(result.unwrap_err().to_string().contains("table inventory"));
        assert_eq!(adapter.0.requests.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn inventory_failure_after_planning_prevents_any_patch() {
        let adapter = FakeAdapter {
            observation: observation(3, false),
            outcome: Err("unexpected scale request"),
            requests: AtomicU32::new(0),
        };
        let mut policy = resource(OperationMode::Apply);
        let cpu = metrics(2998.58);
        policy.status = Some(
            evaluate_resource(&policy, &adapter, &cpu, now())
                .await
                .unwrap()
                .status,
        );
        let failing = WarningFailureAdapter(adapter);
        let error = evaluate_resource(&policy, &failing, &cpu, now())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("table inventory unavailable"));
        assert_eq!(failing.0.requests.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn equal_capacity_is_a_no_op() {
        let adapter = FakeAdapter {
            observation: observation(3, false),
            outcome: Ok(ScaleRequestOutcome::NoChange),
            requests: AtomicU32::new(0),
        };
        let evaluation = evaluate_resource(
            &resource(OperationMode::Apply),
            &adapter,
            &metrics(2100.0),
            now(),
        )
        .await
        .unwrap();
        assert_eq!(adapter.requests.load(Ordering::SeqCst), 0);
        assert_eq!(
            evaluation.status.conditions[0].reason,
            "DesiredCapacityReached"
        );
    }

    #[tokio::test]
    async fn unchanged_reconciliation_preserves_condition_transitions_and_status() {
        let adapter = FakeAdapter {
            observation: observation(3, false),
            outcome: Ok(ScaleRequestOutcome::NoChange),
            requests: AtomicU32::new(0),
        };
        let mut configured = resource(OperationMode::Apply);
        let first = evaluate_resource(&configured, &adapter, &metrics(2100.0), now())
            .await
            .unwrap();
        configured.status = Some(first.status.clone());
        let later = now() + chrono::Duration::seconds(30);
        let second = evaluate_resource(&configured, &adapter, &metrics(2100.0), later)
            .await
            .unwrap();

        assert_eq!(first.status, second.status);
        assert_eq!(adapter.requests.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn unavailable_metrics_fail_without_a_mutation() {
        let adapter = FakeAdapter {
            observation: observation(3, false),
            outcome: Ok(ScaleRequestOutcome::NoChange),
            requests: AtomicU32::new(0),
        };
        let unavailable = FakeMetrics(Err("metrics unavailable"));
        assert!(
            evaluate_resource(
                &resource(OperationMode::Apply),
                &adapter,
                &unavailable,
                now()
            )
            .await
            .is_err()
        );
        assert_eq!(adapter.requests.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn adapter_api_failure_is_returned() {
        let adapter = FakeAdapter {
            observation: observation(3, false),
            outcome: Err("Kubernetes API rejected patch"),
            requests: AtomicU32::new(0),
        };
        let mut configured = resource(OperationMode::Apply);
        let planned = evaluate_resource(&configured, &adapter, &metrics(2998.58), now())
            .await
            .unwrap();
        configured.status = Some(planned.status);
        assert!(
            evaluate_resource(&configured, &adapter, &metrics(2998.58), now())
                .await
                .is_err()
        );
        assert_eq!(adapter.requests.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn repeated_reconciliation_does_not_patch_while_target_is_progressing() {
        let adapter = FakeAdapter {
            observation: observation(5, true),
            outcome: Ok(ScaleRequestOutcome::Applied {
                resource_version: "125".into(),
            }),
            requests: AtomicU32::new(0),
        };
        let unavailable = FakeMetrics(Err("metrics should not be read while scaling"));
        let evaluation = evaluate_resource(
            &resource(OperationMode::Apply),
            &adapter,
            &unavailable,
            now(),
        )
        .await
        .unwrap();
        assert_eq!(adapter.requests.load(Ordering::SeqCst), 0);
        assert_eq!(evaluation.status.conditions[0].reason, "TargetConverging");
    }

    #[tokio::test]
    async fn scheduled_scaling_can_be_disabled_before_a_plan_is_applied() {
        let adapter = FakeAdapter {
            observation: observation(3, false),
            outcome: Ok(ScaleRequestOutcome::Applied {
                resource_version: "124".into(),
            }),
            requests: AtomicU32::new(0),
        };
        let mut configured = resource(OperationMode::Apply);
        configured
            .spec
            .scheduled_scaling
            .windows
            .push(ScalingWindow {
                schedule: "0 8 * * 1-5".into(),
                replicas: 5,
                duration_seconds: 3600,
            });

        let disabled = evaluate_resource(&configured, &adapter, &metrics(100.0), now())
            .await
            .unwrap();
        assert_eq!(disabled.status.recommended_replicas, Some(2));
        assert!(disabled.status.operation_journal.is_empty());
        configured.spec.scheduled_scaling.enabled = true;
        let evaluation = evaluate_resource(&configured, &adapter, &metrics(100.0), now())
            .await
            .unwrap();
        assert_eq!(evaluation.status.recommended_replicas, Some(5));
        assert_eq!(adapter.requests.load(Ordering::SeqCst), 0);
        assert_eq!(evaluation.status.operation_journal[0].desired_replicas, 5);
        assert!(
            evaluation.status.conditions[0]
                .message
                .contains("scheduledScaling")
        );
        configured.status = Some(evaluation.status);
        let expired = evaluate_resource(
            &configured,
            &adapter,
            &metrics(100.0),
            now() + chrono::Duration::hours(1),
        )
        .await
        .unwrap();
        assert_eq!(
            expired.status.operation_journal[0].phase,
            ScalingOperationPhase::Cancelled
        );
        configured.metadata.generation = Some(8);
        configured.spec.scheduled_scaling.enabled = false;
        let result = evaluate_resource(&configured, &adapter, &metrics(100.0), now())
            .await
            .unwrap();
        assert_eq!(
            result.status.operation_journal[0].phase,
            ScalingOperationPhase::Cancelled
        );
        assert_eq!(adapter.requests.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn stale_and_future_metrics_are_rejected_without_mutation() {
        let adapter = FakeAdapter {
            observation: observation(3, false),
            outcome: Ok(ScaleRequestOutcome::NoChange),
            requests: AtomicU32::new(0),
        };
        let stale = metrics_at(100.0, now() - chrono::Duration::seconds(61));
        let future = metrics_at(100.0, now() + chrono::Duration::seconds(31));

        assert!(
            evaluate_resource(&resource(OperationMode::Apply), &adapter, &stale, now())
                .await
                .unwrap_err()
                .to_string()
                .contains("stale")
        );
        assert!(
            evaluate_resource(&resource(OperationMode::Apply), &adapter, &future, now())
                .await
                .unwrap_err()
                .to_string()
                .contains("future")
        );
        assert_eq!(adapter.requests.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn deferred_scale_down_skips_inventory_and_clears_stale_warnings() {
        for (mode, enabled, expected) in [
            (OperationMode::Observe, true, "ObserveMode"),
            (OperationMode::Apply, false, "ScaleDownDisabled"),
            (OperationMode::Apply, true, "ScaleDownStabilizing"),
            (OperationMode::Apply, true, "ScaleDownCooldown"),
            (OperationMode::Apply, true, "ScaleDownTargetUnhealthy"),
        ] {
            let mut configured = resource(mode);
            configured.spec.scale_down.enabled = enabled;
            let previous = configured.status.get_or_insert_default();
            previous.warnings.push(AutoscalerWarning {
                code: "NonReplicatedTableDataLossOnScaleDown".into(),
                message: "stale warning".into(),
                affected_resources: vec![],
            });
            if expected == "ScaleDownCooldown" {
                previous.last_scaling_request_time = Some(now().to_rfc3339());
            }
            let mut target = observation(3, false);
            if expected == "ScaleDownTargetUnhealthy" {
                target.healthy_units = Some(2);
            }
            let adapter = WarningFailureAdapter(FakeAdapter {
                observation: target,
                outcome: Err("unexpected request"),
                requests: AtomicU32::new(0),
            });
            let result = evaluate_resource(&configured, &adapter, &metrics(100.0), now())
                .await
                .unwrap();
            assert_eq!(result.status.conditions[0].reason, expected);
            assert!(result.status.warnings.is_empty());
            assert_eq!(json!(result.status)["warnings"], json!([]));
            assert_eq!(adapter.0.requests.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn scale_down_warning_is_live_only_during_an_enabled_accepted_change() {
        let mut adapter = WarningAdapter(FakeAdapter {
            observation: observation(3, false),
            outcome: Ok(ScaleRequestOutcome::Applied {
                resource_version: "124".into(),
            }),
            requests: AtomicU32::new(0),
        });
        let mut configured = resource(OperationMode::Apply);
        configured.spec.scale_down.enabled = true;
        configured.spec.scale_down.stabilization_window_seconds = 30;
        configured.status = Some(DatabaseAutoscalerStatus {
            low_load_since: Some((now() - chrono::Duration::seconds(31)).to_rfc3339()),
            ..Default::default()
        });
        let planned = evaluate_resource(&configured, &adapter, &metrics(100.0), now())
            .await
            .unwrap()
            .status;
        assert!(planned.warnings.is_empty());
        assert!(planned.operation_journal[0].warnings.is_empty());
        assert_eq!(adapter.0.requests.load(Ordering::SeqCst), 0);
        configured.status = Some(planned);

        let accepted = evaluate_resource(&configured, &adapter, &metrics(100.0), now())
            .await
            .unwrap()
            .status;
        let warnings = accepted.warnings.clone();
        assert_eq!(warnings[0].code, "NonReplicatedTableDataLossOnScaleDown");
        assert_eq!(accepted.operation_journal[0].warnings, warnings);
        configured.status = Some(accepted);

        adapter.0.observation = observation(2, true);
        let waiting = evaluate_resource(&configured, &adapter, &metrics(100.0), now())
            .await
            .unwrap()
            .status;
        assert_eq!(waiting.warnings, warnings);
        configured.status = Some(waiting);
        configured.spec.scale_down.enabled = false;
        let disabled = evaluate_resource(&configured, &adapter, &metrics(100.0), now())
            .await
            .unwrap()
            .status;
        assert!(disabled.warnings.is_empty());
        assert_eq!(
            disabled.operation_journal[0].phase,
            ScalingOperationPhase::Converging
        );
        configured.status = Some(disabled);

        configured.spec.scale_down.enabled = true;
        adapter.0.observation = observation(2, false);
        let complete = evaluate_resource(&configured, &adapter, &metrics(100.0), now())
            .await
            .unwrap()
            .status;
        assert!(complete.warnings.is_empty());
        assert_eq!(complete.operation_journal[0].warnings, warnings);
        assert_eq!(
            complete.operation_journal[0].phase,
            ScalingOperationPhase::Succeeded
        );
        assert_eq!(adapter.0.requests.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn unaccepted_scale_down_does_not_publish_inventory_warnings() {
        let mut configured = resource(OperationMode::Apply);
        configured.spec.scale_down.enabled = true;
        let mut status = DatabaseAutoscalerStatus::default();
        plan_operation(
            &configured,
            &mut status,
            ScalingDirection::ScaleDown,
            3,
            2,
            "low load".into(),
            100.0,
            vec![],
            now(),
        );
        configured.status = Some(status);
        for outcome in [
            ScaleRequestOutcome::Blocked {
                reason: "unsafe".into(),
            },
            ScaleRequestOutcome::DryRun,
            ScaleRequestOutcome::NoChange,
        ] {
            let adapter = WarningAdapter(FakeAdapter {
                observation: observation(3, false),
                outcome: Ok(outcome),
                requests: AtomicU32::new(0),
            });
            let result = evaluate_resource(&configured, &adapter, &metrics(100.0), now())
                .await
                .unwrap();
            assert_eq!(adapter.0.requests.load(Ordering::SeqCst), 1);
            assert!(result.status.warnings.is_empty());
            assert!(result.status.operation_journal[0].warnings.is_empty());
        }
    }

    #[tokio::test]
    async fn disabling_a_planned_scale_down_cancels_before_inventory_or_patch() {
        let adapter = WarningFailureAdapter(FakeAdapter {
            observation: observation(3, false),
            outcome: Err("unexpected request"),
            requests: AtomicU32::new(0),
        });
        let mut configured = resource(OperationMode::Apply);
        let mut status = DatabaseAutoscalerStatus::default();
        plan_operation(
            &configured,
            &mut status,
            ScalingDirection::ScaleDown,
            3,
            2,
            "low load".into(),
            100.0,
            vec![],
            now(),
        );
        configured.status = Some(status);
        let cancelled = evaluate_resource(&configured, &adapter, &metrics(100.0), now())
            .await
            .unwrap()
            .status;
        assert_eq!(
            cancelled.operation_journal[0].phase,
            ScalingOperationPhase::Cancelled
        );
        assert!(cancelled.warnings.is_empty());
        assert_eq!(adapter.0.requests.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn scale_down_is_disabled_by_default() {
        let adapter = FakeAdapter {
            observation: observation(5, false),
            outcome: Ok(ScaleRequestOutcome::Applied {
                resource_version: "124".into(),
            }),
            requests: AtomicU32::new(0),
        };
        let evaluation = evaluate_resource(
            &resource(OperationMode::Apply),
            &adapter,
            &metrics(100.0),
            now(),
        )
        .await
        .unwrap();
        assert_eq!(evaluation.status.conditions[0].reason, "ScaleDownDisabled");
        assert!(evaluation.status.operation_journal.is_empty());
        assert_eq!(adapter.requests.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn sustained_low_load_plans_and_requests_one_step_scale_down() {
        let adapter = FakeAdapter {
            observation: observation(5, false),
            outcome: Ok(ScaleRequestOutcome::Applied {
                resource_version: "124".into(),
            }),
            requests: AtomicU32::new(0),
        };
        let mut configured = resource(OperationMode::Apply);
        configured.spec.scale_down = ScaleDownSpec {
            enabled: true,
            stabilization_window_seconds: 30,
            cooldown_seconds: 30,
        };

        let stabilizing = evaluate_resource(&configured, &adapter, &metrics(100.0), now())
            .await
            .unwrap();
        assert_eq!(
            stabilizing.status.conditions[0].reason,
            "ScaleDownStabilizing"
        );
        assert!(stabilizing.status.operation_journal.is_empty());

        configured.status = Some(stabilizing.status);
        let later = now() + chrono::Duration::seconds(31);
        let planned = evaluate_resource(&configured, &adapter, &metrics_at(100.0, later), later)
            .await
            .unwrap();
        assert_eq!(planned.status.operation_journal[0].desired_replicas, 4);
        assert_eq!(
            planned.status.operation_journal[0].direction,
            ScalingDirection::ScaleDown
        );
        assert_eq!(adapter.requests.load(Ordering::SeqCst), 0);

        configured.status = Some(planned.status);
        let requested = evaluate_resource(&configured, &adapter, &metrics_at(100.0, later), later)
            .await
            .unwrap();
        assert_eq!(adapter.requests.load(Ordering::SeqCst), 1);
        assert_eq!(
            requested.status.operation_journal[0].phase,
            ScalingOperationPhase::Converging
        );
    }

    #[tokio::test]
    async fn cooldown_clears_persisted_low_load_and_requires_a_new_window_after_restart() {
        let adapter = FakeAdapter {
            observation: observation(5, false),
            outcome: Err("unexpected patch"),
            requests: AtomicU32::new(0),
        };
        let mut configured = resource(OperationMode::Apply);
        configured.spec.scale_down = ScaleDownSpec {
            enabled: true,
            stabilization_window_seconds: 30,
            cooldown_seconds: 30,
        };
        configured.status = Some(DatabaseAutoscalerStatus {
            last_scaling_request_time: Some(now().to_rfc3339()),
            low_load_since: Some((now() - chrono::Duration::seconds(300)).to_rfc3339()),
            ..Default::default()
        });
        let cooldown = evaluate_resource(&configured, &adapter, &metrics(100.0), now())
            .await
            .unwrap()
            .status;
        assert_eq!(cooldown.conditions[0].reason, "ScaleDownCooldown");
        assert_eq!(
            json!(cooldown).get("lowLoadSince"),
            Some(&serde_json::Value::Null)
        );
        let failed = failure_status(&configured, "ReconcileError", "missing metrics", now());
        assert_eq!(failed.low_load_since, None);

        // Simulate restarting with an old persisted marker that survived a merge patch.
        let later = now() + chrono::Duration::seconds(31);
        let reset = evaluate_resource(&configured, &adapter, &metrics_at(100.0, later), later)
            .await
            .unwrap()
            .status;
        assert_eq!(reset.low_load_since, Some(later.to_rfc3339()));
        assert_eq!(reset.conditions[0].reason, "ScaleDownStabilizing");
        assert!(reset.operation_journal.is_empty());
        configured.status = Some(reset);
        let elapsed = later + chrono::Duration::seconds(30);
        let planned =
            evaluate_resource(&configured, &adapter, &metrics_at(100.0, elapsed), elapsed)
                .await
                .unwrap()
                .status;
        assert_eq!(planned.operation_journal[0].desired_replicas, 4);
        assert_eq!(planned.low_load_since, None);
    }

    #[tokio::test]
    async fn journal_waits_for_cleanup_and_sync_without_rewriting_unchanged_status() {
        let mut adapter = FakeAdapter {
            observation: observation(4, false),
            outcome: Err("unexpected patch"),
            requests: AtomicU32::new(0),
        };
        let mut configured = resource(OperationMode::Apply);
        configured.spec.scale_down.enabled = true;
        let mut journal = DatabaseAutoscalerStatus::default();
        plan_operation(
            &configured,
            &mut journal,
            ScalingDirection::ScaleDown,
            5,
            4,
            "low load".into(),
            100.0,
            vec![],
            now(),
        );
        journal.operation_journal[0].phase = ScalingOperationPhase::Converging;
        journal.low_load_since = Some(now().to_rfc3339());
        configured.status = Some(journal);
        let unavailable = FakeMetrics(Err("metrics should not be read during convergence"));
        adapter.observation.observed_units = Some(5);
        let pending = evaluate_resource(&configured, &adapter, &unavailable, now())
            .await
            .unwrap()
            .status;
        assert_eq!(
            pending.operation_journal[0].phase,
            ScalingOperationPhase::Converging
        );
        assert_eq!(pending.low_load_since, None);
        configured.status = Some(pending.clone());
        let later = now() + chrono::Duration::seconds(15);
        let repeated = evaluate_resource(&configured, &adapter, &unavailable, later)
            .await
            .unwrap()
            .status;
        assert_eq!(repeated, pending);
        adapter.observation = observation(4, true);
        let syncing = evaluate_resource(&configured, &adapter, &unavailable, later)
            .await
            .unwrap()
            .status;
        assert_eq!(
            syncing.operation_journal[0].phase,
            ScalingOperationPhase::Converging
        );
        configured.status = Some(syncing);
        adapter.observation = observation(4, false);
        let done = evaluate_resource(&configured, &adapter, &unavailable, later)
            .await
            .unwrap()
            .status;
        assert_eq!(
            done.operation_journal[0].phase,
            ScalingOperationPhase::Succeeded
        );
        assert_eq!(adapter.requests.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn metric_gap_restarts_the_scale_down_stabilization_window() {
        let adapter = FakeAdapter {
            observation: observation(5, false),
            outcome: Ok(ScaleRequestOutcome::NoChange),
            requests: AtomicU32::new(0),
        };
        let mut configured = resource(OperationMode::Apply);
        configured.spec.scale_down = ScaleDownSpec {
            enabled: true,
            stabilization_window_seconds: 30,
            cooldown_seconds: 30,
        };
        let first = evaluate_resource(&configured, &adapter, &metrics(100.0), now())
            .await
            .unwrap();
        configured.status = Some(first.status);

        let after_gap = now() + chrono::Duration::seconds(61);
        let reset = evaluate_resource(
            &configured,
            &adapter,
            &metrics_at(100.0, after_gap),
            after_gap,
        )
        .await
        .unwrap();
        assert_eq!(reset.status.conditions[0].reason, "ScaleDownStabilizing");
        assert_eq!(reset.status.low_load_since, Some(after_gap.to_rfc3339()));
        assert!(reset.status.operation_journal.is_empty());
        assert_eq!(adapter.requests.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn restart_recovers_journal_when_target_already_has_desired_capacity() {
        let adapter = FakeAdapter {
            observation: observation(4, false),
            outcome: Ok(ScaleRequestOutcome::Applied {
                resource_version: "125".into(),
            }),
            requests: AtomicU32::new(0),
        };
        let mut configured = resource(OperationMode::Apply);
        let mut journal_status = DatabaseAutoscalerStatus::default();
        plan_operation(
            &configured,
            &mut journal_status,
            ScalingDirection::ScaleDown,
            5,
            4,
            "sustained low CPU".into(),
            100.0,
            vec![],
            now(),
        );
        configured.status = Some(journal_status);

        let recovered = evaluate_resource(&configured, &adapter, &metrics(100.0), now())
            .await
            .unwrap();
        assert_eq!(adapter.requests.load(Ordering::SeqCst), 0);
        assert_eq!(
            recovered.status.operation_journal[0].phase,
            ScalingOperationPhase::Succeeded
        );
        assert_eq!(recovered.status.conditions[0].reason, "OperationSucceeded");
    }

    #[tokio::test]
    async fn accepted_operation_is_not_patched_again_before_target_observation() {
        let adapter = FakeAdapter {
            observation: observation(5, false),
            outcome: Ok(ScaleRequestOutcome::Applied {
                resource_version: "126".into(),
            }),
            requests: AtomicU32::new(0),
        };
        let mut configured = resource(OperationMode::Apply);
        let mut journal_status = DatabaseAutoscalerStatus::default();
        plan_operation(
            &configured,
            &mut journal_status,
            ScalingDirection::ScaleDown,
            5,
            4,
            "sustained low CPU".into(),
            100.0,
            vec![],
            now(),
        );
        journal_status.operation_journal[0].phase = ScalingOperationPhase::Converging;
        journal_status.operation_journal[0].accepted_resource_version = Some("125".into());
        configured.status = Some(journal_status);

        let waiting = evaluate_resource(&configured, &adapter, &metrics(100.0), now())
            .await
            .unwrap();
        assert_eq!(adapter.requests.load(Ordering::SeqCst), 0);
        assert_eq!(
            waiting.status.conditions[0].reason,
            "AwaitingTargetObservation"
        );
    }

    #[test]
    fn detects_another_policy_targeting_the_same_database() {
        let current = resource(OperationMode::Observe);
        let mut conflict = resource(OperationMode::Apply);
        conflict.metadata.name = Some("other-autoscaler".into());
        let mut unrelated = resource(OperationMode::Observe);
        unrelated.metadata.name = Some("unrelated-autoscaler".into());
        unrelated.spec.target_ref.name = "other-cluster".into();

        assert_eq!(
            find_conflicting_policy(&current, &[unrelated, conflict]),
            Some("other-autoscaler".into())
        );
        assert_eq!(
            find_conflicting_policy(&current, std::slice::from_ref(&current)),
            None
        );
    }
}
