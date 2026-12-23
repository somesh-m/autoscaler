# Prometheus observations

Run a read-only sample against the current Kubernetes context. This command only
gets the ClickHouseCluster, lists its Pods and queries Prometheus. It does not
need a DatabaseAutoscaler resource, change status or submit scaling requests.

```sh
kubectl config current-context  # expected lab context is kind-clickhouse-lab
WATCH_NAMESPACE=clickhouse-lab cargo run --locked --quiet --bin observe-clickhouse -- analytics | jq .
```

Both binaries use `PROMETHEUS_URL`, defaulting to `http://localhost:9090`.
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

On a supported single-shard target, scale-up previews check all current replicas.
The controller checks again before applying a request. Scale-down checks only
the retiring replica immediately before a permitted request. Routine CPU
observations and unchanged capacity do not require inventory queries.

For each required Pod the adapter checks the latest successful scrape, the
`tables` collector health, last success and reported row count. The allowed
age is the smaller of `spec.metrics.cpu.maxAgeSeconds` and 60 seconds.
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
  Multiple shards support observation only, even in Apply mode.
- `resources.server_cpu_millicores` is 1000 times the sum of the native
  ClickHouse CGroupUserTime and CGroupSystemTime core-ratio gauges. These
  sample the server cgroup, so sidecar CPU and the old Metrics Server averaging
  window are excluded. Check the target against observed load before enabling
  Apply. The policy still uses total millicores and the existing replica bounds.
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
  Sidecar workload is diagnostic. Only native CPU drives the scaling formula.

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
The search for aligned workload windows looks back at most 120 seconds.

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
   data unique to retiring replicas. The checked-in lab example uses Apply.
   Check the scale-down setting separately before using it.
