# Stateful database autoscaler engineering contract

Applies to all roles. Discover the actual repository layout, language, build commands, manifests, CRDs and existing changes before acting. Treat this file as requirements, not evidence that features exist. Preserve unrelated and uncommitted user changes. Never commit, push, deploy to cloud, expose secrets or change production without explicit approval. If an existing AGENTS.md exists, merge these guidelines rather than replacing it.

## Domain context
The project targets Kubernetes autoscaling of stateful databases, initially ClickHouse, with future CockroachDB and Dragonfly adapters. Current development context includes kind, ClickHouse operator, Prometheus metrics and sidecar collectors, Loki/Grafana, replica scaling and vertical scaling. Verify actual implementation and metric labels rather than assuming these are present. Keep database-specific logic behind adapters where practical.

## Safety invariants
- Separate observation, decision, actuation and reconciliation. Make reconciliation idempotent and restart-safe; distinguish desired, observed and ready capacity.
- Respect min/max bounds, cooldown, hysteresis, stabilization, resource quotas and schedulability. Missing, stale, partial or invalid metrics must not be treated as zero demand; block unsafe actions and report degraded state.
- Distinguish CPU usage relative to requests, limits and capacity; distinguish concurrency, latency, memory pressure, storage and replication lag. Avoid treating every CPU bottleneck as replica demand.
- Scale-down requires explicit readiness, replication and data durability checks appropriate to the engine. External traffic draining alone does not establish that internal distributed queries have stopped. Never assume non-replicated tables are safe to remove. Preserve quorum and minimum redundancy.
- Vertical scaling may require restart or rescheduling; verify operator support, resource feasibility and readiness. Node provisioning is a separate concern. Avoid simultaneous conflicting actions and account for pending changes.
- Validate Prometheus labels, units, freshness, cardinality, scrape/query failures and query-log delays. Never log credentials or sensitive query contents.
- Use bounded retries, timeouts, cancellation, conflict handling and least privilege. Prefer deterministic tests and observable decisions with reasons.

## Handoff contract
Each role reports scope, inspected files, assumptions, evidence, commands and outcomes, unresolved risks and next actions. Distinguish verified facts from proposals. Never claim tests ran if they did not. Use task IDs and record the reviewed diff or commit; rerun affected gates after changes. Do not assume roles run automatically: invoke separately, ideally in fresh sessions. Human approves merge and deployment.
