# Prometheus observations

Run a read-only sample against the current Kubernetes context. This command only
gets the ClickHouseCluster, lists its Pods and queries Prometheus. It does not
need a DatabaseAutoscaler resource, change status or submit scaling requests.

```sh
kubectl config current-context  # expected lab context is kind-clickhouse-lab
WATCH_NAMESPACE=clickhouse-lab cargo run --locked --quiet --bin observe-clickhouse -- analytics | jq .
```

The controller and both read-only commands use `PROMETHEUS_URL`, defaulting to `http://localhost:9090`.
Set it to the reachable Prometheus base URL in other environments. A controller
running inside a Pod needs an address reachable from that Pod. The client uses
a three-second connect timeout and an eight-second overall timeout per request.
To exercise both HTTP endpoints against the configured Prometheus, run

```sh
cargo test --locked --lib live_prometheus_query_endpoints -- --ignored
```

The controller uses the same provider for policies in Observe and Apply.
Use `spec.mode: Observe` for integration tests. The controller watches every
policy in `WATCH_NAMESPACE`, including policies already in Apply. The sample
above is independent of those policies.

## Preview per-shard replica scaling

Run from the repository root with the intended kubeconfig context. If the
local Prometheus endpoint is unavailable, run this in a separate terminal
and stop it with Ctrl-C after testing.

```sh
kubectl --context kind-clickhouse-lab -n monitoring port-forward svc/monitoring-kube-prometheus-prometheus 9090:9090
```

The lab example uses **Apply** with symmetric scale-up enabled and scale-down
disabled. Applying the manifest allows real replica changes. The preview
forces Observe and ignores input status. It requires no installed
DatabaseAutoscaler CRD. Each invocation starts a fresh stabilization window.
Only continuous reconciliation persists observations and the operation journal.

```sh
kubectl config current-context
policy=manifests/example-clickhouse-autoscaler.yaml
cargo run --locked --quiet --bin preview-plan -- "$policy" | jq '.shards'
sed 's/strategy: Symmetric/strategy: Asymmetric/' "$policy" |
  cargo run --locked --quiet --bin preview-plan -- /dev/stdin |
  jq '{scalingStrategy,shards,totalPlannedReplicas,conditions}'
```

Each shard starts with `ceil(sum(server CPU millicores) / targetMillicores)`.
The replica bounds and any active UTC scheduled floor apply **per shard**.
In `status.shards[]`, `recommendedReplicas` shows this bounded demand.
`plannedReplicas` includes safety checks, timing, step limits and strategy.
`totalRecommendedReplicas` and `totalPlannedReplicas` sum those columns.
For symmetric plans the top-level recommendation is the largest shard
recommendation. The asymmetric preview omits that scalar.

| spec.replicaScaling.strategy | Demand of 4 and 2 after checks | Behavior on clickhouse.com/v1alpha1 |
| --- | --- | --- |
| Symmetric | 4 and 4 | One patch to `spec.replicas` in Apply |
| Asymmetric | 4 and 2 | Preview only, even in Apply |
| Block omitted | 4 and 4 | Multi-shard preview only, existing single-shard behavior preserved |

The operator exposes one shared replica count. No strategy changes shard count.
For multi-shard writes, explicitly select Symmetric and set `spec.mode` to
Apply. Install the updated CRD before starting the new controller. Regenerate
it with `cargo run --locked --quiet --bin crdgen > manifests/databaseautoscaler-crd.yaml`.

### Tune the example policy

- `metrics.cpu` controls freshness and the per-replica CPU target. The example
  requires mean CPU at least 120% of target for growth or at most 70% for
  reduction. Both thresholds default to 100%. `maxSkewRatio` compares the
  busiest replica to the shard mean. Skew, memory and concurrency thresholds
  produce diagnostics only.
- `scaleUp` controls stabilization, cooldown and maximum growth per shard.
  Omitted settings allow immediate growth within bounds. The minimum replica
  count takes priority over the growth step. Repeated scrapes with the same
  timestamp do not advance stabilization.
- `workloadAnalysis.enabled` enables table ranking by query CPU, with
  latency estimated from pooled 60-second histogram buckets. Adjust
  `metrics.latency`, `metrics.workload` and `workloadAnalysis` for the
  percentile, alert threshold, sample count, coverage, dominance and list size.
  CPU shares refer to query CPU within each origin, separate from server CPU.
  Initial and child populations remain separate. Overlapping credits can
  distort shares, so detected overlap yields Unknown. Attribution is an estimate.
- Advisory reports evidence without vetoing growth. Enforce requires an
  eligible dominant replicated SELECT workload on the shard requesting CPU
  growth. Missing evidence, ambiguous mappings and non-replicated workloads
  cannot trigger that growth. A minimum or scheduled floor still applies.
  In symmetric mode another eligible shard can raise the count for all shards.
  Distributed mappings must resolve to the target cluster and match inventory.
- `scaleDown.enabled` defaults to false. Symmetric reduction requires every
  shard to permit it. A single step retires **one replica in each shard**.
  Multi-shard policies and policies with an explicit strategy check replication
  health, active counts, queue and delay limits under `metrics.replication`.
  Missing evidence blocks reduction and successful convergence. ClickHouse
  database synchronization must be enabled for reduction. The controller
  does not drain connections or migrate local table data.
- Each journal entry records the shard changes. A pending request is checked
  against current target identity, layout, policy and fresh measurements.
  A successful patch enters convergence. Inspect `conditions` and each
  shard's `replicationIssue` if readiness stalls.

## Inspect the table inventory

Use the following read-only command to inspect the latest inventory on all
ready replicas, including multiple shards.

```sh
WATCH_NAMESPACE=clickhouse-lab cargo run --locked --quiet --bin observe-clickhouse -- analytics --tables | jq .
```

The sidecar supplies `ch_sidecar_table_info` through Prometheus. The autoscaler
no longer sends SQL to ClickHouse. Its Role only needs to list Pods, read
and patch the target cluster, watch and list policies and patch their status.
Existing installations should update the Role from `rbac.yaml` to remove
the old Secret and Service proxy grants.

Scale-up previews on supported targets check all current replicas.
The controller checks again before applying a request. Scale-down checks only
the retiring replica in each shard immediately before a permitted request.
Replication checks and workload analysis separately use full inventory.

For each required Pod the adapter checks the latest successful scrape, the
`tables` collector health, last success and reported row count. The controller uses
`spec.metrics.tableInventory.maxAgeSeconds` (default 60 seconds).
All inventory rows must come from the same scrape as that Pod's health
metrics. An explicit zero row count with a healthy collector is valid.
Missing, stale, duplicate or incomplete inventories stop the request.

Only tables with `has_own_data="1"` and an engine whose name does not start
with `Replicated` trigger warnings. A Distributed table can meet this condition.
Warnings identify possible local data or queued writes. They do not prove
that unique data exists or block a request by themselves. Completeness is
relative to the tables visible to the exporter account. Tables created
after collection may appear only on the next scrape.

## Reading the JSON

- Each entry in `pods` identifies one replica by namespace, cluster, shard,
  replica and Pod name. Replica numbers repeat across shards. `shards` and
  `totals` summarize the physical servers. Configured replicas are per shard.
  See the strategy and opt-in rules below for multi-shard writes.
- `resources.server_cpu_millicores` is 1000 times the sum of the native
  ClickHouse CGroupUserTime and CGroupSystemTime core-ratio gauges. These
  sample the server cgroup, so sidecar CPU and the old Metrics Server averaging
  window are excluded. Check the target against observed load before enabling
  Apply. The policy sums millicores independently within each shard.
  Resident memory is in bytes. Executing queries are concurrent server queries.
- `initial_workload_60s` reports completed and failed client queries, QPS
  (completed divided by 60), and read and written bytes. Workload counts are
  rolling gauges. Only workload-wide initial queries of type ALL contribute.
  Table, child and operation breakdowns would double-count work. Each group
  uses its latest common fresh window end, so individual Pod windows can
  be newer than a shard or cluster total.
- A failed collector, a missing value or a missing shared window produces
  `null` for affected workloads. Check `workload_error` and
  `workload_complete`. A healthy collector may report a real zero.
  Native CPU drives demand. Optional workload enforcement can veto growth.

## Source validation

The ClickHouse provider expects the lab labels `namespace`, `pod`, `shard`,
`replica`, `job`, `instance` (Pod IP and port), and `container`
(`clickhouse-server` or `exporter`). It checks identities against the current
ready Pod set and rejects duplicate series. It requests range selectors via
`/api/v1/query` to retain original scrape timestamps. The timestamps from
`/api/v1/query_range` are evaluation steps and cannot establish freshness.

A native sample must have a successful scrape and a complete set of gauges
from that scrape for every expected Pod. Missing, stale, non-finite or
mismatched native observations prevent scaling. The oldest native scrape
sets the policy observation time. The age bound is `spec.metrics.cpu.maxAgeSeconds`
(default 60 seconds in the standalone sample). Workload collection also
requires a successful workload collector and a fresh 60-second window end.
The controller uses `spec.metrics.workload.maxAgeSeconds` for the window search.

To distinguish a healthy scrape from a failing collector, compare these in
the Prometheus query UI.

```promql
up{namespace="clickhouse-lab",container="exporter"}
ch_sidecar_collector_up{namespace="clickhouse-lab",collector="workload"}
```

# Scheduled scaling and upgrades

`spec.scheduledScaling.enabled` defaults to `false`. Set it to `true` with at least
one window to enforce a minimum replica count during scheduled periods. Set it
back to `false` to keep the windows and use CPU alone. Windows remain subject to
validation even when disabled.

```yaml
spec:
  scheduledScaling:
    enabled: true
    windows:
      - schedule: "0 8 * * 1-5"
        replicas: 5
        durationSeconds: 3600
```

The controller evaluates five-field cron expressions in UTC. The highest active
floor wins. CPU demand can raise capacity above that floor. When a window ends,
normal scale-down safeguards still apply, including cooldown followed by a
fresh stabilization window.

## Migrate the kind lab from preScale

The new v1alpha1 schema replaces `spec.preScale`. **Save existing schedules
before updating the CRD.** The API server can prune the old field. The CRD is
cluster-wide, so migrate every affected policy and pause all old controllers
during the upgrade. Keep the existing resources to preserve their journals.

1. Stop the old autoscaler process. Export the policy and prepare a copy in
   Observe mode. Run these commands from the repository root.

   ```sh
   kubectl --context kind-clickhouse-lab -n clickhouse-lab get databaseautoscaler analytics-autoscaler -o json > analytics-before.json
   jq '{apiVersion,kind,metadata:(.metadata | {name,namespace}),spec}
     | .spec.mode = "Observe"
     | .spec.scheduledScaling //= {enabled: ((.spec.preScale // []) | length > 0), windows: (.spec.preScale // [])}
     | del(.spec.preScale)' analytics-before.json > analytics-observe.json
   ```

2. Review the saved windows. Install the CRD and the Role with read-only Pod
   listing. Validate the migrated policy before applying it.

   ```sh
   kubectl --context kind-clickhouse-lab apply -f manifests/databaseautoscaler-crd.yaml -f manifests/rbac.yaml
   kubectl --context kind-clickhouse-lab apply --dry-run=server -f analytics-observe.json
   kubectl --context kind-clickhouse-lab apply -f analytics-observe.json
   kubectl --context kind-clickhouse-lab -n clickhouse-lab get databaseautoscaler analytics-autoscaler -o json | jq '.spec | {mode,scheduledScaling}'
   ```

3. Confirm Observe mode and the expected windows. With the current kubeconfig
   context set to `kind-clickhouse-lab`, start the updated controller.

   ```sh
   WATCH_NAMESPACE=clickhouse-lab cargo run --locked --bin clickhouse-autoscaler
   ```

4. In another terminal, inspect replica counts, conditions and recent operations.

   ```sh
   kubectl --context kind-clickhouse-lab -n clickhouse-lab get databaseautoscaler analytics-autoscaler -o json | jq '.status | .operationJournal = .operationJournal[-2:]'
   ```

   Return to Apply only after reviewing recommendations and protecting any
   data unique to retiring replicas. The checked-in example uses Apply
   with scale-down disabled.
