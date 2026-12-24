//! Prometheus interpretation is local to ClickHouse. Only server CPU feeds policy.
mod evidence;
mod inventory;
mod readiness;
pub use inventory::{Table, TableInventory};

use std::{
    collections::BTreeMap,
    io::{self, Write},
    net::{IpAddr, SocketAddr},
};

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::json;

use crate::{
    adapter::{MetricTarget, PodIdentity},
    metrics::{MetricFailure, MetricsProvider, WorkloadMetrics},
    prometheus::{Prometheus, Sample, Series},
};

const USER: &str = "ClickHouseAsyncMetrics_CGroupUserTime";
const SYSTEM: &str = "ClickHouseAsyncMetrics_CGroupSystemTime";
const MEMORY: &str = "ClickHouseAsyncMetrics_MemoryResident";
const MEMORY_LIMIT: &str = "ClickHouseAsyncMetrics_CGroupMemoryTotal";
const MEMORY_USED: &str = "ClickHouseAsyncMetrics_CGroupMemoryUsed";
const ACTIVE: &str = "ClickHouseMetrics_Query";
const COLLECTOR: &str = "ch_sidecar_collector_up";
const SUCCESS: &str = "ch_sidecar_collector_last_success_timestamp_seconds";
const END: &str = "ch_sidecar_workload_window_end_timestamp_seconds";
const WIDTH: &str = "ch_sidecar_workload_window_seconds";
const COMPLETED: &str = "ch_sidecar_completed_queries_window";
const FAILED: &str = "ch_sidecar_failed_queries_window";
const READ: &str = "ch_sidecar_read_bytes_window";
const WRITTEN: &str = "ch_sidecar_written_bytes_window";
const NATIVE: &[&str] = &[
    "up",
    USER,
    SYSTEM,
    MEMORY,
    ACTIVE,
    MEMORY_LIMIT,
    MEMORY_USED,
];
const SIDECAR: &[&str] = &[
    "up", COLLECTOR, SUCCESS, END, WIDTH, COMPLETED, FAILED, READ, WRITTEN,
];

#[derive(Clone)]
pub struct ClickHouseMetrics {
    prometheus: Prometheus,
    max_age: u32,
    inventory_age: u32,
    config: Option<crate::crd::DatabaseAutoscalerSpec>,
}

#[derive(Debug, Serialize)]
struct Resources {
    server_cpu_millicores: f64,
    resident_bytes: f64,
    memory_percent: Option<f64>,
    executing_queries: f64,
}

#[derive(Debug, Serialize)]
struct Workload {
    window_end_seconds: i64,
    completed: f64,
    failed: f64,
    queries_per_second: f64,
    read_bytes: f64,
    written_bytes: f64,
}

#[derive(Debug)]
struct Replica {
    pod: String,
    shard: u32,
    replica: u32,
    scrape: f64,
    resources: Resources,
    windows: Result<BTreeMap<i64, Workload>>,
}

struct Snapshot {
    namespace: String,
    cluster: String,
    replicas: Vec<Replica>,
}

impl Snapshot {
    fn totals(rows: &[&Replica]) -> serde_json::Value {
        let resources = Resources {
            server_cpu_millicores: rows.iter().map(|r| r.resources.server_cpu_millicores).sum(),
            memory_percent: None,
            resident_bytes: rows.iter().map(|r| r.resources.resident_bytes).sum(),
            executing_queries: rows.iter().map(|r| r.resources.executing_queries).sum(),
        };
        // Never add overlapping windows, different epochs or incomplete populations.
        let common = rows[0].windows.as_ref().ok().and_then(|first| {
            first.keys().rev().find_map(|epoch| {
                rows.iter()
                    .map(|r| r.windows.as_ref().ok()?.get(epoch))
                    .collect::<Option<Vec<_>>>()
            })
        });
        let workload = common.map(|windows| Workload {
            window_end_seconds: windows[0].window_end_seconds,
            completed: windows.iter().map(|w| w.completed).sum(),
            failed: windows.iter().map(|w| w.failed).sum(),
            queries_per_second: windows.iter().map(|w| w.queries_per_second).sum(),
            read_bytes: windows.iter().map(|w| w.read_bytes).sum(),
            written_bytes: windows.iter().map(|w| w.written_bytes).sum(),
        });
        json!({"replicas":rows.len(), "resources":resources, "initial_workload_60s":workload,
            "workload_complete":workload.is_some()})
    }

    fn report(&self) -> serde_json::Value {
        let mut shards: BTreeMap<u32, Vec<&Replica>> = BTreeMap::new();
        let mut pods = Vec::new();
        for r in &self.replicas {
            shards.entry(r.shard).or_default().push(r);
            pods.push(json!({
                "pod":r.pod,"shard":r.shard,"replica":r.replica,"native_scrape_seconds":r.scrape,
                "resources":r.resources,
                "initial_workload_60s":r.windows.as_ref().ok().and_then(|w| w.values().next_back()),
                "workload_error":r.windows.as_ref().err().map(|e|format!("{e:#}"))
            }));
        }
        let shards = shards
            .into_iter()
            .map(|(id, rows)| (id, Self::totals(&rows)))
            .collect::<BTreeMap<_, _>>();
        json!({"source":"prometheus", "namespace":self.namespace, "cluster":self.cluster,
            "pods":pods, "shards":shards, "totals":Self::totals(&self.replicas.iter().collect::<Vec<_>>())})
    }
}

type Scrapes = BTreeMap<String, Vec<Sample>>;
type Targets = BTreeMap<String, Scrapes>;

fn selector(
    target: &MetricTarget,
    container: &str,
    names: &[&str],
    seconds: u32,
    extra: &str,
) -> Result<String> {
    ensure!(!target.pods.is_empty(), "no ready pods to sample");
    let valid = |s: &str| {
        !s.is_empty()
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-.".contains(&b))
    };
    ensure!(
        valid(&target.namespace) && target.pods.keys().all(|p| valid(p)),
        "invalid Kubernetes metric target"
    );
    let pods = target
        .pods
        .keys()
        .map(|p| p.replace('.', "[.]"))
        .collect::<Vec<_>>()
        .join("|");
    Ok(format!(
        r#"{{__name__=~"{}",namespace="{}",pod=~"{pods}",container="{container}"{extra}}}[{seconds}s]"#,
        names.join("|"),
        target.namespace
    ))
}

fn validate_sources(
    target: &MetricTarget,
    container: &str,
    names: &[&str],
    series: &[Series],
) -> Result<()> {
    let mut sources = BTreeMap::new();
    for row in series {
        let get = |key: &str| {
            row.metric
                .get(key)
                .map(String::as_str)
                .with_context(|| format!("missing {key} label"))
        };
        let pod = get("pod")?;
        let identity = target
            .pods
            .get(pod)
            .context("unexpected pod in Prometheus response")?;
        let name = get("__name__")?;
        ensure!(
            names.contains(&name)
                && get("namespace")? == target.namespace
                && get("container")? == container,
            "unexpected series for {pod}"
        );
        for (label, key) in [
            ("shard", "clickhouse.com/shard-id"),
            ("replica", "clickhouse.com/replica-id"),
        ] {
            ensure!(
                Some(get(label)?) == identity.labels.get(key).map(String::as_str),
                "wrong {label} for {pod}"
            );
        }
        let instance = get("instance")?.parse::<SocketAddr>()?;
        ensure!(
            instance.ip() == identity.ip.parse::<IpAddr>()?,
            "wrong scrape IP for {pod}"
        );
        let source = (get("job")?.to_owned(), instance);
        ensure!(
            sources
                .entry(pod.to_owned())
                .or_insert_with(|| source.clone())
                == &source,
            "mixed scrape sources for {pod}"
        );
    }
    Ok(())
}

fn index(
    target: &MetricTarget,
    container: &str,
    names: &[&str],
    series: Vec<Series>,
) -> Result<Targets> {
    let mut result = Targets::new();
    validate_sources(target, container, names, &series)?;
    for row in series {
        let name = row.metric["__name__"].as_str();
        let pod = row.metric["pod"].as_str();
        let get = |key: &str| {
            row.metric
                .get(key)
                .map(String::as_str)
                .with_context(|| format!("missing {key} label"))
        };
        if [COMPLETED, FAILED, READ, WRITTEN].contains(&name) {
            ensure!(
                get("scope")? == "workload"
                    && get("query_type")? == "ALL"
                    && get("query_origin")? == "initial"
                    && row.metric.get("table").is_none_or(String::is_empty),
                "wrong workload population for {pod}"
            );
        }
        if [COLLECTOR, SUCCESS].contains(&name) {
            ensure!(get("collector")? == "workload", "wrong collector for {pod}");
        }
        ensure!(
            result
                .entry(pod.to_owned())
                .or_default()
                .insert(name.to_owned(), row.values)
                .is_none(),
            "duplicate {name} series for {pod}"
        );
    }
    Ok(result)
}

fn value(rows: &Scrapes, name: &str, timestamp: f64) -> Result<f64> {
    let point = rows
        .get(name)
        .and_then(|v| v.iter().rev().find(|s| s.timestamp == timestamp))
        .context(MetricFailure::Incomplete)
        .with_context(|| format!("missing {name} at scrape {timestamp}"))?;
    ensure!(
        point.value.is_finite() && point.value >= 0.0,
        "invalid {name}"
    );
    Ok(point.value)
}

fn fresh(timestamp: f64, now: f64, max_age: u32, identity: &PodIdentity) -> bool {
    timestamp >= identity.started_at as f64
        && timestamp <= now
        && now - timestamp <= f64::from(max_age)
}

fn latest(rows: &Scrapes, now: f64, max_age: u32, identity: &PodIdentity) -> Result<f64> {
    let up = rows
        .get("up")
        .and_then(|v| v.last())
        .context(MetricFailure::Incomplete)
        .context("missing scrape health")?;
    if !fresh(up.timestamp, now, max_age, identity) {
        let issue = if up.timestamp > now {
            MetricFailure::Invalid
        } else {
            MetricFailure::Stale
        };
        return Err(issue).context("stale or future scrape");
    }
    if up.value != 1.0 {
        return Err(MetricFailure::Unavailable).context("scrape target down");
    }
    Ok(up.timestamp)
}

fn workload(
    rows: &Scrapes,
    identity: &PodIdentity,
    now: f64,
    age: u32,
) -> Result<BTreeMap<i64, Workload>> {
    let latest = latest(rows, now, age, identity)?;
    let mut windows = BTreeMap::new();
    for scrape in rows["up"].iter().rev() {
        let t = scrape.timestamp;
        if !fresh(t, now, age, identity) || scrape.value != 1.0 {
            break;
        }
        let read = || -> Result<Workload> {
            let gauge = |name| value(rows, name, t);
            ensure!(gauge(COLLECTOR)? == 1.0, "workload collector down");
            let success = gauge(SUCCESS)?;
            let end = gauge(END)?;
            ensure!(
                gauge(WIDTH)? == 60.0
                    && end.fract() == 0.0
                    && end <= success
                    && success <= t
                    && fresh(end, now, age, identity),
                "invalid or stale workload window"
            );
            let completed = gauge(COMPLETED)?;
            let failed = gauge(FAILED)?;
            ensure!(failed <= completed, "invalid terminal query counts");
            Ok(Workload {
                window_end_seconds: end as i64,
                completed,
                failed,
                queries_per_second: completed / 60.0,
                read_bytes: gauge(READ)?,
                written_bytes: gauge(WRITTEN)?,
            })
        };
        match read() {
            Ok(w) => {
                windows.entry(w.window_end_seconds).or_insert(w);
            }
            Err(e) if t == latest => return Err(e),
            Err(_) => break,
        }
    }
    Ok(windows)
}

impl ClickHouseMetrics {
    pub fn new(prometheus: Prometheus, max_age: u32) -> Self {
        Self {
            prometheus,
            max_age,
            inventory_age: max_age.min(60),
            config: None,
        }
    }

    pub fn for_spec(prometheus: Prometheus, spec: &crate::crd::DatabaseAutoscalerSpec) -> Self {
        Self {
            prometheus,
            max_age: spec.metrics.cpu.max_age_seconds,
            inventory_age: spec.metrics.table_inventory.max_age_seconds,
            config: Some(spec.clone()),
        }
    }
    fn workload_age(&self) -> u32 {
        self.config
            .as_ref()
            .map_or(self.max_age, |s| s.metrics.workload.max_age_seconds)
    }

    async fn snapshot(&self, target: &MetricTarget) -> Result<Snapshot> {
        // Use raw scrape times, not PromQL evaluation timestamps. Bound history
        // for the common window search independently of long freshness settings.
        let native = selector(target, "clickhouse-server", NATIVE, self.max_age, "")?;
        // Empty alternatives include the unlabelled collector and scrape health series.
        let exporter = selector(
            target,
            "exporter",
            SIDECAR,
            self.workload_age(),
            r#",collector=~"workload|",scope=~"workload|",query_origin=~"initial|",query_type=~"ALL|",table="""#,
        )?;
        let (native, exporter) = tokio::join!(
            self.prometheus.query_samples(&native),
            self.prometheus.query_samples(&exporter)
        );
        let native = index(
            target,
            "clickhouse-server",
            NATIVE,
            native
                .context(MetricFailure::Unavailable)
                .context("native ClickHouse metrics unavailable")?,
        )?;
        let exporter = exporter.and_then(|s| index(target, "exporter", SIDECAR, s));
        let now = Utc::now().timestamp_millis() as f64 / 1000.0;
        assemble(
            target,
            native,
            exporter,
            now,
            self.max_age,
            self.workload_age(),
        )
    }
}

fn assemble(
    target: &MetricTarget,
    native: Targets,
    exporter: Result<Targets>,
    now: f64,
    age: u32,
    workload_age: u32,
) -> Result<Snapshot> {
    let mut replicas = Vec::new();
    let mut cluster = None;
    for (pod, identity) in &target.pods {
        let label = |name: &str| {
            identity
                .labels
                .get(name)
                .with_context(|| format!("missing {name} on {pod}"))
        };
        let name = label("clickhouse.com/cluster")?;
        ensure!(cluster.get_or_insert(name) == &name, "mixed clusters");
        let rows = native
            .get(pod)
            .context(MetricFailure::Incomplete)
            .with_context(|| format!("missing native metrics for {pod}"))?;
        let scrape = latest(rows, now, age, identity)
            .with_context(|| format!("invalid native scrape for {pod}"))?;
        let get = |metric| {
            value(rows, metric, scrape).with_context(|| format!("invalid native metrics for {pod}"))
        };
        // Both CGroup times are already non-normalized core ratios (gauges).
        let cpu = (get(USER)? + get(SYSTEM)?) * 1000.0;
        ensure!(cpu.is_finite(), "CPU overflow for {pod}");
        let resources = Resources {
            server_cpu_millicores: cpu,
            resident_bytes: get(MEMORY)?,
            memory_percent: get(MEMORY_LIMIT)
                .ok()
                .filter(|v| *v > 0.)
                .and_then(|limit| get(MEMORY_USED).ok().map(|used| used / limit * 100.)),
            executing_queries: get(ACTIVE)?,
        };
        let windows = exporter
            .as_ref()
            .map_err(|err| anyhow::anyhow!("{err:#}"))
            .and_then(|targets| targets.get(pod).context("missing sidecar metrics"))
            .and_then(|rows| workload(rows, identity, now, workload_age));
        replicas.push(Replica {
            pod: pod.clone(),
            shard: label("clickhouse.com/shard-id")?.parse()?,
            replica: label("clickhouse.com/replica-id")?.parse()?,
            scrape,
            resources,
            windows,
        });
    }
    Ok(Snapshot {
        namespace: target.namespace.clone(),
        cluster: cluster.context("empty target")?.clone(),
        replicas,
    })
}

#[async_trait]
impl MetricsProvider for ClickHouseMetrics {
    async fn collect(&self, target: &MetricTarget) -> Result<WorkloadMetrics> {
        let snapshot = self.snapshot(target).await?;
        let oldest = snapshot
            .replicas
            .iter()
            .map(|r| r.scrape)
            .reduce(f64::min)
            .context("missing native timestamps")?;
        let observed_at = DateTime::<Utc>::from_timestamp_millis((oldest * 1000.0).round() as i64)
            .context("invalid scrape timestamp")?;
        let replicas = snapshot
            .replicas
            .iter()
            .map(|r| {
                Ok(crate::metrics::ReplicaMetrics {
                    pod: r.pod.clone(),
                    shard: r.shard.to_string(),
                    replica: r.replica.to_string(),
                    cpu_millis: r.resources.server_cpu_millicores,
                    memory_bytes: r.resources.resident_bytes,
                    memory_percent: r.resources.memory_percent,
                    executing_queries: r.resources.executing_queries,
                    observed_at: DateTime::from_timestamp_millis((r.scrape * 1000.).round() as i64)
                        .context("invalid timestamp")?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let (analysis, replication_issues) = self.evidence(target, &snapshot).await;
        if self.config.is_none() {
            writeln!(io::stdout().lock(), "{}", snapshot.report())
                .context("writing ClickHouse observations")?;
        }
        Ok(WorkloadMetrics {
            replicas,
            analysis,
            replication_issues,
            sampled_units: u32::try_from(snapshot.replicas.len())?,
            total_cpu_millis: snapshot
                .replicas
                .iter()
                .map(|r| r.resources.server_cpu_millicores)
                .sum(),
            observed_at: observed_at.to_rfc3339(),
        })
    }
}

#[cfg(test)]
mod tests;
