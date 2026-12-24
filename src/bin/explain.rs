//! Read-only formatter for a DatabaseAutoscaler JSON resource or preview-plan output.
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use clickhouse_autoscaler::crd::DatabaseAutoscalerStatus;

fn remaining(deadline: Option<&str>, now: DateTime<Utc>) -> Result<i64> {
    let Some(value) = deadline else { return Ok(0) };
    let ms = (DateTime::parse_from_rfc3339(value)?.with_timezone(&Utc) - now).num_milliseconds();
    Ok((ms.max(0) + 999) / 1000)
}

fn main() -> Result<()> {
    let mut input: serde_json::Value = serde_json::from_reader(std::io::stdin().lock()).context(
        "pipe kubectl get databaseautoscaler -o json or preview-plan output into explain",
    )?;
    if input.get("spec").is_some() {
        println!(
            "{}   mode {}   generation {}   observed {}",
            input["metadata"]["name"].as_str().unwrap_or("?"),
            input["spec"]["mode"].as_str().unwrap_or("Observe"),
            input["metadata"]["generation"],
            input["status"]["observedGeneration"]
        );
        input = input["status"].take();
    }
    anyhow::ensure!(
        input.get("conditions").is_some(),
        "no reconciled status available"
    );
    let status: DatabaseAutoscalerStatus = serde_json::from_value(input)?;
    if let Some(d) = &status.decision {
        println!("{:?}  {}   {}", d.action, d.reason, d.message);
        if !d.triggering_shards.is_empty() {
            println!("Driving shards   {}", d.triggering_shards.join(", "));
        }
        if let Some(p) = &d.policy {
            let now = Utc::now();
            println!(
                "CPU per replica   target {:.1}m   up >= {:.1}m   down <= {:.1}m   scale-down enabled {}",
                p.target_millicores,
                p.scale_up_threshold_millicores,
                p.scale_down_threshold_millicores,
                p.scale_down_enabled
            );
            println!(
                "Cooldown remaining   up {}s / {}s   down {}s / {}s",
                remaining(p.scale_up_cooldown_until.as_deref(), now)?,
                p.scale_up_cooldown_seconds,
                remaining(p.scale_down_cooldown_until.as_deref(), now)?,
                p.scale_down_cooldown_seconds
            );
            println!(
                "Stabilization required   up {}s   down {}s",
                p.scale_up_stabilization_seconds, p.scale_down_stabilization_seconds
            );
        }
    } else {
        println!("Legacy status without decision evidence");
        for c in &status.conditions {
            println!("{}   {}", c.reason, c.message);
        }
    }
    if let Some(t) = &status.last_metric_observation_time {
        println!("Last CPU sample   {t}");
    }
    for s in &status.shards {
        println!(
            "Shard {}   configured {}   recommended {}   planned {}   {} ({})",
            s.id,
            s.configured_replicas,
            s.recommended_replicas,
            s.planned_replicas,
            s.decision,
            s.reason
        );
        if let Some(e) = &s.evidence {
            println!(
                "  CPU {:.1}m total   {:.1}m mean   {:.1}% of target   raw {}   local plan {}   {}",
                e.total_cpu_millicores,
                e.average_cpu_millicores,
                e.utilization_percent,
                e.raw_cpu_replicas,
                e.local_planned_replicas,
                e.trigger
            );
            if !e.blockers.is_empty() {
                println!("  Local blockers   {}", e.blockers.join(", "));
            }
            if let (Some(elapsed), Some(left)) = (
                e.stabilization_elapsed_seconds,
                e.stabilization_remaining_seconds,
            ) {
                println!(
                    "  Stabilization   {elapsed}s observed   {left}s of fresh observations still needed"
                );
            }
        }
        if let Some(issue) = &s.replication_issue {
            println!("  Replication   {issue}");
        }
    }
    if let Some(t) = &status.traffic {
        println!(
            "Service traffic   {} enabled   {} draining   {} waiting",
            t.enabled.len(),
            t.draining.len(),
            t.waiting.len()
        );
        for w in &t.waiting {
            println!("  {}   {}", w.pod, w.reason);
        }
    }
    for op in status.operation_journal.iter().rev() {
        println!(
            "{}   {:?} {} -> {}   {:?}   {}",
            op.created_at, op.direction, op.from_replicas, op.desired_replicas, op.phase, op.reason
        );
        if let Some(snapshot) = &op.snapshot {
            let p = &snapshot.policy;
            println!(
                "  At planning   target {:.1}m   up >= {:.1}m   down <= {:.1}m   bounds {}..{}   scheduled floor {}",
                p.target_millicores,
                p.scale_up_threshold_millicores,
                p.scale_down_threshold_millicores,
                p.min_replicas,
                p.max_replicas,
                p.scheduled_floor
                    .map_or_else(|| "none".into(), |n| n.to_string())
            );
            for e in &snapshot.shards {
                if let Some(start) = &e.demand_since {
                    println!(
                        "  Shard {}   demand since {}   observed through {}",
                        e.shard_id, start, e.observed_at
                    );
                }
            }
        } else {
            println!("  Historical thresholds unavailable");
        }
        if let Some(t) = &op.timeline {
            for (label, value) in [
                ("drain started", &t.drain_started_at),
                ("drained", &t.drained_at),
                ("accepted", &t.requested_at),
                ("configured", &t.configuration_observed_at),
                ("pods ready", &t.pods_ready_at),
                ("converged", &t.converged_at),
                ("finished", &t.finished_at),
            ] {
                if let Some(value) = value {
                    println!("  {label}   {value}");
                }
            }
            if let Some(message) = &t.outcome_message {
                println!("  {message}");
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn countdown_rounds_up_and_never_goes_negative() {
        let now = "2026-12-23T03:00:00Z".parse().unwrap();
        assert_eq!(remaining(Some("2026-12-23T03:00:01.1Z"), now).unwrap(), 2);
        assert_eq!(remaining(Some("2026-12-23T02:59:59Z"), now).unwrap(), 0);
        assert_eq!(remaining(None, now).unwrap(), 0);
    }
}
