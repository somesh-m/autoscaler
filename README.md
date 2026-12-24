# ClickHouse Autoscaler

A Kubernetes operator, written in Rust, that adds and removes ClickHouse replicas based on CPU demand, after checking that the change is safe. It waits for new replicas to catch up before sending them traffic, and drains old ones before removing them.

> [!WARNING]
> **This project is under active development and is not ready for production.**
> There is no release yet. The API is `v1alpha1` and can change without notice. It has only been run on a local [kind](https://kind.sigs.k8s.io/) cluster.
> In `Apply` mode it changes real replica counts. Start with `Observe`, which only makes recommendations.

It works with `ClickHouseCluster` resources (`clickhouse.com/v1alpha1`) from the official [ClickHouse Kubernetes operator](https://github.com/ClickHouse/clickhouse-operator).

## How a scaling decision is made

The autoscaler looks at several metrics, in two steps:

1. **How many replicas are needed?** This comes from ClickHouse CPU use, plus any minimum you set.
2. **Is it safe and useful to change now?** Replication, table, workload and cluster health checks can block or delay the change.

Memory, latency and concurrency are measured and reported, but do not change the replica count yet.

### Step 1: how many replicas

For each shard:

```text
wanted replicas = ceil(total ClickHouse CPU of the shard / target CPU per replica)
```

The result is kept between `minReplicas` and `maxReplicas`. A change goes ahead only if CPU is past the threshold, the cooldown is over and the demand has lasted for the stabilization window.

For example, take a shard with 2 replicas using 1500m of CPU in total and a target of 600m. It wants `ceil(1500 / 600) = 3` replicas. The average is 750m, above the 720m scale-up threshold (120% of target), so it scales up once the demand has lasted long enough.

All shards share one replica count, so the shard that needs the most replicas decides. Scale-down removes one replica per shard at a time, and only when every shard can spare one.

`minReplicas` and scheduled windows can also add replicas, whatever the CPU use.

### Step 2: is it safe and useful

| What we check | Scale-up | Scale-down |
| --- | --- | --- |
| **Cluster health**: all replicas ready and the ClickHouse operator in sync | Blocks | Blocks |
| **Fresh metrics**: CPU, resident memory and running queries reported by every replica | Blocks if missing or stale | Blocks if missing or stale |
| **Table inventory**: finds tables whose data is not replicated | Blocks if missing or stale. Warns about local tables | Blocks if missing or stale. Warns about local tables |
| **Replication health**: delay, queue size, queued inserts, read-only state, expired sessions, active replicas | Does not block the request. New replicas get no traffic until they catch up, and the operation is not complete until all replicas are healthy | Blocks |
| **Workload type**: which tables and queries use the most CPU | Blocks in `Enforce` mode, unless reads from replicated tables clearly dominate. Reported only in the default `Advisory` mode | Not used |
| **Running queries and unsent `Distributed` inserts** on retiring replicas | Not used | Delays removal until idle. Cancels the change on timeout |

Replication checks run when the cluster has more than one shard or `replicaScaling` is set. Holding back traffic and waiting for idle replicas need `trafficManagement`.

### Reported, but not used to scale

| Metric | What is reported |
| --- | --- |
| **Memory use** | `HighMemoryUtilization` when a replica passes the threshold |
| **Concurrent queries** | `HighConcurrency` when a replica passes the threshold |
| **CPU skew** | `WorkloadImbalanceDetected` when one replica is much busier than its shard average |
| **Query latency** | Latency for each of the busiest tables, and whether it is above the threshold |

High memory, latency or concurrency will **not** add replicas if CPU use is low.

<details>
<summary>Prometheus metric names</summary>

| Purpose | Metrics |
| --- | --- |
| CPU | `ClickHouseAsyncMetrics_CGroupUserTime`, `ClickHouseAsyncMetrics_CGroupSystemTime` |
| Memory | `ClickHouseAsyncMetrics_CGroupMemoryUsed`, `ClickHouseAsyncMetrics_CGroupMemoryTotal`, `ClickHouseAsyncMetrics_MemoryResident` |
| Concurrency and draining | `ClickHouseMetrics_Query`, `ClickHouseMetrics_DistributedFilesToInsert` |
| Replication | `ch_sidecar_replica_delay_seconds`, `ch_sidecar_replica_queue_size`, `ch_sidecar_replica_inserts_in_queue`, `ch_sidecar_replica_readonly`, `ch_sidecar_replica_session_expired`, `ch_sidecar_replica_active_replicas`, `ch_sidecar_replica_total_replicas` |
| Table inventory | `ch_sidecar_table_info` |
| Workload type | `ch_sidecar_query_cpu_seconds_window`, `ch_sidecar_cpu_metric_samples_window`, `ch_sidecar_completed_queries_window`, `ch_sidecar_distributed_mapping_info`, `ch_sidecar_distributed_mapping_resolved` |
| Latency | `ch_sidecar_query_duration_seconds_window_bucket` |
| Freshness | `up`, `ch_sidecar_collector_up`, `ch_sidecar_collector_last_success_timestamp_seconds`, `ch_sidecar_collector_result_rows`, `ch_sidecar_workload_window_end_timestamp_seconds`, `ch_sidecar_workload_window_seconds` |

`ClickHouse*` metrics come from ClickHouse itself. `ch_sidecar_*` metrics come from an exporter sidecar that is not part of this repository yet.

</details>

## Project status

### Done

**Scaling**
- [x] CPU-based scale-up and scale-down, planned per shard
- [x] Replica limits, thresholds, cooldowns, stabilization windows and a scale-up step limit
- [x] Scheduled minimum replica counts, using cron windows in UTC
- [x] `Observe` mode for recommendations and `Apply` mode for real changes
- [x] Operations saved in the resource status, so they survive a controller restart

**Safety**
- [x] Cluster health, metric freshness and replication checks
- [x] Optional check that more replicas would help the current workload
- [x] Warnings for tables with data that is not replicated
- [x] Client traffic starts only when a new replica has caught up
- [x] Replicas are drained before removal, with a timeout that cancels the scale-down

**Visibility**
- [x] Every decision records its calculation, thresholds, timers and blocking reasons
- [x] History of the last 20 operations, with a timeline for each
- [x] Structured JSON logs, with optional delivery to Grafana Loki
- [x] Workload analysis by table

**Deployment**
- [x] Container image build and a Kubernetes Deployment with limited permissions

### Targeted for the first release (v0.1.0)

- [ ] Health endpoint, so Kubernetes can restart a controller that hangs
- [ ] Leader election, so two controllers can never act at once
- [ ] Metrics about the autoscaler itself, with a Grafana dashboard
- [ ] Published exporter sidecar with setup instructions
- [ ] Published container image and an install that does not depend on the lab
- [ ] CI for tests, linting and CRD checks
- [ ] End-to-end tests for scaling under load, new empty replicas and drain timeouts
- [ ] Guidance for spreading replicas across nodes
- [ ] License

### Being considered for later

- Scaling on memory, latency or concurrency
- Different replica counts per shard. This is preview only today, because `ClickHouseCluster` has one shared count
- Keeping `Distributed` queries away from draining replicas

## Known limits

- **Replicas only.** It does not change the number of shards or the size of a pod.
- **Run one controller only.** There is no leader election yet.
- **Local data is not moved.** Data in tables that are not replicated is not copied to new replicas or saved from retiring ones. The autoscaler warns you but does not stop.
- **`Distributed` queries bypass traffic management.** They can still reach a replica that is catching up or draining.
- **Open connections are not moved.** Clients should reconnect and retry when a replica is removed.

## Try it in a lab

You need:

- A kind cluster with the ClickHouse operator and a `ClickHouseCluster`
- Prometheus collecting the metrics above, including those from the exporter sidecar
- Docker and `kubectl`

The manifests assume the kind cluster and namespace are both named `clickhouse-lab`, the `ClickHouseCluster` is named `analytics`, and one node is labelled `workload=monitoring`. Change them to match your setup, including `PROMETHEUS_URL` and `LOKI_URL` in [manifests/deployment.yaml](manifests/deployment.yaml).

```sh
# Build the image and load it into kind
docker build -t clickhouse-autoscaler:0.1.0 .
kind load docker-image clickhouse-autoscaler:0.1.0 --name clickhouse-lab

# Install the CRD, permissions and controller
kubectl apply -f manifests/databaseautoscaler-crd.yaml -f manifests/rbac.yaml
kubectl apply -f manifests/deployment.yaml

# Create the example policy in Observe mode. The file itself uses Apply
sed 's/^  mode: Apply/  mode: Observe/' manifests/example-clickhouse-autoscaler.yaml | kubectl apply -f -
```

See what it recommends and why:

```sh
kubectl -n clickhouse-lab get databaseautoscaler analytics-autoscaler -o json | cargo run --quiet --bin explain
```

A minimal policy looks like this:

```yaml
apiVersion: autoscaling.example.io/v1alpha1
kind: DatabaseAutoscaler
metadata:
  name: analytics-autoscaler
  namespace: clickhouse-lab
spec:
  targetRef:
    apiVersion: clickhouse.com/v1alpha1
    kind: ClickHouseCluster
    name: analytics
  mode: Observe
  minReplicas: 2
  maxReplicas: 6
  replicaScaling:
    strategy: Symmetric
  metrics:
    cpu:
      targetMillicores: 600
      scaleUpThresholdPercent: 120
      scaleDownThresholdPercent: 70
```

Scale-down is off unless you set `scaleDown.enabled: true`. See the [full example](manifests/example-clickhouse-autoscaler.yaml) for every setting and the [operations guide](manifests/README.md) for traffic management, Loki queries and upgrades.

## Development

```sh
cargo test --locked
cargo clippy --all-targets
make check-crd      # the CRD manifest matches the Rust types
make generate-crd   # update it after changing the types
```
