//! Table-level evidence is advisory by default. Native CPU remains the demand signal.
use super::*;
use crate::crd::{
    DatabaseAutoscalerSpec, Eligibility, ReplicationSpec, TableEvidence, WorkloadAnalysis,
};
use std::collections::BTreeSet;

const CPU: &str = "ch_sidecar_query_cpu_seconds_window";
const COVERAGE: &str = "ch_sidecar_cpu_metric_samples_window";
const BUCKET: &str = "ch_sidecar_query_duration_seconds_window_bucket";
const MAPPING: &str = "ch_sidecar_distributed_mapping_info";
const RESOLVED: &str = "ch_sidecar_distributed_mapping_resolved";
const ROWS: &str = "ch_sidecar_collector_result_rows";
const ACTIVE_REPLICAS: &str = "ch_sidecar_replica_active_replicas";
const TOTAL: &str = "ch_sidecar_replica_total_replicas";
const READONLY: &str = "ch_sidecar_replica_readonly";
const EXPIRED: &str = "ch_sidecar_replica_session_expired";
const DELAY: &str = "ch_sidecar_replica_delay_seconds";
const QUEUE: &str = "ch_sidecar_replica_queue_size";
const INSERTS: &str = "ch_sidecar_replica_inserts_in_queue";
const HEALTH: &[&str] = &[
    "up",
    COLLECTOR,
    SUCCESS,
    ROWS,
    ACTIVE_REPLICAS,
    TOTAL,
    READONLY,
    EXPIRED,
    DELAY,
    QUEUE,
    INSERTS,
];
const WORK: &[&str] = &[
    "up", COLLECTOR, SUCCESS, END, WIDTH, CPU, COVERAGE, COMPLETED, BUCKET, MAPPING, RESOLVED,
];

pub(super) type Inventory = BTreeMap<String, TableInventory>;
pub(super) type Sources = BTreeMap<String, Vec<Series>>;

impl ClickHouseMetrics {
    async fn sources(
        &self,
        target: &MetricTarget,
        names: &[&str],
        age: u32,
        extra: &str,
    ) -> Result<Sources> {
        let query = selector(target, "exporter", names, age, extra)?;
        let series = self.prometheus.query_samples(&query).await?;
        validate_sources(target, "exporter", names, &series)?;
        let mut sources = Sources::new();
        for row in series {
            sources
                .entry(row.metric["pod"].clone())
                .or_default()
                .push(row);
        }
        Ok(sources)
    }

    pub(super) async fn replica_sources(&self, target: &MetricTarget, age: u32) -> Result<Sources> {
        self.sources(target, HEALTH, age, r#",collector=~"replicas|""#)
            .await
    }

    pub(super) async fn evidence(
        &self,
        target: &MetricTarget,
        snapshot: &Snapshot,
    ) -> (BTreeMap<String, WorkloadAnalysis>, BTreeMap<String, String>) {
        let mut analysis = BTreeMap::new();
        let mut issues = BTreeMap::new();
        let Some(spec) = &self.config else {
            return (analysis, issues);
        };
        let mut shards = BTreeMap::<String, Vec<&str>>::new();
        for r in &snapshot.replicas {
            shards.entry(r.shard.to_string()).or_default().push(&r.pod);
        }
        let assess = spec.workload_analysis.enabled;
        let check = shards.len() > 1 || spec.replica_scaling.is_some();
        if !assess && !check {
            return (analysis, issues);
        }
        let (inventory, replication, work) = tokio::join!(
            self.table_inventory(target),
            async {
                if check {
                    self.replica_sources(target, spec.metrics.replication.max_age_seconds)
                        .await
                } else {
                    Ok(Sources::new())
                }
            },
            async {
                if assess {
                    self.sources(
                        target,
                        WORK,
                        self.workload_age(),
                        r#",collector=~"workload|distributed|""#,
                    )
                    .await
                } else {
                    Ok(Sources::new())
                }
            }
        );
        let now = Utc::now().timestamp_millis() as f64 / 1000.;
        for (id, pods) in shards {
            if check {
                let health = inventory
                    .as_ref()
                    .map_err(|e| anyhow::anyhow!("{e:#}"))
                    .and_then(|inv| {
                        let rows = replication.as_ref().map_err(|e| anyhow::anyhow!("{e:#}"))?;
                        check_replication(target, &pods, inv, rows, &spec.metrics.replication, now)
                    });
                if let Err(error) = health {
                    issues.insert(id.clone(), format!("{error:#}"));
                }
            }
            if assess {
                let result = inventory
                    .as_ref()
                    .map_err(|e| anyhow::anyhow!("{e:#}"))
                    .and_then(|inv| {
                        let rows = work.as_ref().map_err(|e| anyhow::anyhow!("{e:#}"))?;
                        analyze(target, &pods, inv, rows, spec, now)
                    })
                    .unwrap_or_else(|e| WorkloadAnalysis {
                        reason: format!("EvidenceUnavailable: {e:#}"),
                        ..Default::default()
                    });
                analysis.insert(id, result);
            }
        }
        (analysis, issues)
    }
}

fn label<'a>(r: &'a Series, key: &str) -> Result<&'a str> {
    r.metric
        .get(key)
        .map(String::as_str)
        .filter(|s| !s.is_empty())
        .with_context(|| format!("missing {key} label"))
}
fn at(r: &Series, t: f64) -> Option<f64> {
    r.values
        .iter()
        .rev()
        .find(|s| s.timestamp == t)
        .map(|s| s.value)
}
fn one(rows: &[Series], t: f64, name: &str, collector: Option<&str>) -> Result<f64> {
    let mut values = rows
        .iter()
        .filter(|r| {
            r.metric["__name__"] == name
                && r.metric.get("collector").map(String::as_str) == collector
        })
        .filter_map(|r| at(r, t));
    let v = values.next().with_context(|| format!("missing {name}"))?;
    ensure!(
        v >= 0. && values.next().is_none(),
        "invalid or duplicate {name}"
    );
    Ok(v)
}
fn scrapes(rows: &[Series]) -> Result<&[Sample]> {
    let mut health = rows.iter().filter(|r| r.metric["__name__"] == "up");
    let points = &health.next().context("missing target health")?.values;
    ensure!(
        health.next().is_none() && !points.is_empty(),
        "ambiguous target health"
    );
    Ok(points)
}
fn healthy(
    rows: &[Series],
    t: f64,
    collector: &str,
    identity: &PodIdentity,
    now: f64,
    age: u32,
) -> Result<()> {
    let success = one(rows, t, SUCCESS, Some(collector))?;
    ensure!(
        one(rows, t, "up", None)? == 1.
            && one(rows, t, COLLECTOR, Some(collector))? == 1.
            && success <= t
            && fresh(success, now, age, identity)
            && fresh(t, now, age, identity),
        "{collector} collector down or stale"
    );
    Ok(())
}

/// One replica's replication gauges from a single healthy scrape.
pub(super) struct ReplicaValues<'a> {
    pod: &'a str,
    tables: BTreeSet<(&'a str, &'a str)>,
    values: BTreeMap<((&'a str, &'a str), &'a str), f64>,
}

impl ReplicaValues<'_> {
    fn check(&self, limits: &ReplicationSpec, replicas: Option<usize>) -> Result<()> {
        let pod = self.pod;
        for &key in &self.tables {
            let get = |n| {
                self.values
                    .get(&(key, n))
                    .copied()
                    .with_context(|| format!("missing {n} on {pod}"))
            };
            let (active, total) = (get(ACTIVE_REPLICAS)?, get(TOTAL)?);
            ensure!(
                get(READONLY)? == 0.
                    && get(EXPIRED)? == 0.
                    && replicas.is_none_or(|n| active == n as f64 && total == n as f64)
                    && get(DELAY)? <= limits.max_delay_seconds.into()
                    && get(QUEUE)? <= limits.max_queue_size.into()
                    && get(INSERTS)? <= limits.max_inserts_in_queue.into(),
                "replication unhealthy for {}.{} on {pod}",
                key.0,
                key.1
            );
        }
        Ok(())
    }

    /// Peers may be down or joining. A queued insert is data this replica lacks, and
    /// a small table can be entirely missing while still under the policy's limit.
    pub(super) fn check_caught_up(&self, limits: &ReplicationSpec) -> Result<()> {
        self.check(
            &ReplicationSpec {
                max_inserts_in_queue: 0,
                ..limits.clone()
            },
            None,
        )
    }
}

pub(super) fn replica_values<'a>(
    target: &MetricTarget,
    pod: &'a str,
    inventory: &'a Inventory,
    source: &'a Sources,
    max_age: u32,
    now: f64,
) -> Result<ReplicaValues<'a>> {
    let rows = source.get(pod).context("missing replica metrics")?;
    let t = scrapes(rows)?.last().context("missing scrape")?.timestamp;
    healthy(rows, t, "replicas", &target.pods[pod], now, max_age)
        .with_context(|| format!("replication health on {pod}"))?;
    let tables = inventory[pod]
        .tables
        .iter()
        .filter(|tbl| tbl.engine.starts_with("Replicated"))
        .map(|tbl| (tbl.database.as_str(), tbl.table.as_str()))
        .collect::<BTreeSet<_>>();
    ensure!(
        one(rows, t, ROWS, Some("replicas"))? == tables.len() as f64,
        "replica inventory mismatch for {pod}"
    );
    let mut values = BTreeMap::new();
    for r in rows {
        let name = label(r, "__name__")?;
        if [COLLECTOR, SUCCESS, ROWS, "up"].contains(&name) {
            continue;
        }
        let Some(v) = at(r, t) else {
            continue;
        };
        let key = (label(r, "database")?, label(r, "table")?);
        ensure!(
            tables.contains(&key) && v >= 0. && values.insert((key, name), v).is_none(),
            "unexpected or duplicate replication sample"
        );
    }
    Ok(ReplicaValues {
        pod,
        tables,
        values,
    })
}

fn check_replication(
    target: &MetricTarget,
    pods: &[&str],
    inventory: &Inventory,
    source: &Sources,
    limits: &ReplicationSpec,
    now: f64,
) -> Result<()> {
    let mut reference = None;
    for &pod in pods {
        let found = replica_values(target, pod, inventory, source, limits.max_age_seconds, now)?;
        ensure!(
            reference.get_or_insert_with(|| found.tables.clone()) == &found.tables,
            "replicated table sets differ within shard"
        );
        found.check(limits, Some(pods.len()))?;
    }
    Ok(())
}

// Group by table, origin and operation. A query can be attributed to several
// tables, so compare against the independent workload-wide ALL population.
#[derive(Default)]
struct Group {
    cpu: f64,
    completed: f64,
    covered: f64,
    buckets: BTreeMap<String, f64>,
}

fn quantile(group: &Group, percentile: u32) -> Option<f64> {
    let mut buckets = group
        .buckets
        .iter()
        .map(|(le, n)| Some((le.parse::<f64>().ok()?, *n)))
        .collect::<Option<Vec<_>>>()?;
    buckets.sort_by(|a, b| a.0.total_cmp(&b.0));
    let &(last, total) = buckets.last()?;
    if last != f64::INFINITY
        || total <= 0.
        || total > group.completed
        || buckets
            .windows(2)
            .any(|w| w[1].1 < w[0].1 || w[1].0 <= w[0].0)
    {
        return None;
    }
    let rank = total * f64::from(percentile) / 100.;
    let (mut low, mut before) = (0., 0.);
    for (upper, count) in buckets {
        if !upper.is_finite() {
            return None;
        }
        if count >= rank {
            return Some(1000. * (low + (upper - low) * (rank - before) / (count - before)));
        }
        low = upper;
        before = count;
    }
    None
}

fn classify(
    name: &str,
    pods: &[&str],
    inventory: &Inventory,
    source: &Sources,
    target: &MetricTarget,
    spec: &DatabaseAutoscalerSpec,
    now: f64,
) -> Result<(String, Eligibility, &'static str)> {
    let mut resolved = None;
    for &pod in pods {
        let tables = &inventory[pod].tables;
        let mut candidates = tables
            .iter()
            .filter(|tbl| format!("{}.{}", tbl.database, tbl.table) == name);
        let original = candidates.next().context("TableNotInInventory")?;
        ensure!(candidates.next().is_none(), "AmbiguousTable");
        let mut current = original;
        let mut visited = BTreeSet::new();
        while current.engine == "Distributed" {
            ensure!(
                visited.insert((&current.database, &current.table)),
                "DistributedMappingCycle"
            );
            let rows = &source[pod];
            let t = scrapes(rows)?.last().context("missing scrape")?.timestamp;
            healthy(
                rows,
                t,
                "distributed",
                &target.pods[pod],
                now,
                spec.metrics.workload.max_age_seconds,
            )?;
            let mut mapping = None;
            let mut known = None;
            for r in rows {
                if r.metric.get("database") != Some(&current.database)
                    || r.metric.get("table") != Some(&current.table)
                {
                    continue;
                }
                let Some(v) = at(r, t) else {
                    continue;
                };
                match label(r, "__name__")? {
                    RESOLVED => ensure!(known.replace(v).is_none(), "DuplicateMapping"),
                    MAPPING => {
                        ensure!(
                            v == 1. && label(r, "target_cluster")? == spec.target_ref.name,
                            "UnverifiedTargetCluster"
                        );
                        ensure!(
                            mapping
                                .replace((label(r, "target_database")?, label(r, "target_table")?))
                                .is_none(),
                            "DuplicateMapping"
                        );
                    }
                    _ => {}
                }
            }
            ensure!(known == Some(1.), "DistributedMappingUnresolved");
            let (db, table) = mapping.context("DistributedMappingUnresolved")?;
            current = tables
                .iter()
                .find(|tbl| tbl.database == db && tbl.table == table)
                .context("UnknownTargetTable")?;
        }
        let key = (
            &original.engine,
            &current.database,
            &current.table,
            &current.engine,
            current.has_own_data,
        );
        ensure!(
            resolved.get_or_insert(key) == &key,
            "InconsistentTableMetadata"
        );
    }
    let (engine, _, _, local, own) = resolved.context("UnknownTable")?;
    let (eligible, reason) = if local.starts_with("Replicated") && local.ends_with("MergeTree") {
        (Eligibility::Eligible, "ReplicatedReadWorkload")
    } else if own && (local.ends_with("MergeTree") || local == "Memory") {
        (Eligibility::Ineligible, "NonReplicatedReadWorkload")
    } else {
        (Eligibility::Unknown, "UnknownEngine")
    };
    Ok((engine.clone(), eligible, reason))
}

fn analyze(
    target: &MetricTarget,
    pods: &[&str],
    inventory: &Inventory,
    source: &Sources,
    spec: &DatabaseAutoscalerSpec,
    now: f64,
) -> Result<WorkloadAnalysis> {
    let thresholds = &spec.metrics.workload;
    let config = &spec.workload_analysis;
    let mut windows = Vec::new();
    for &pod in pods {
        let rows = source.get(pod).context("MissingWorkload")?;
        let mut available = BTreeMap::new();
        for p in scrapes(rows)?.iter().rev() {
            let t = p.timestamp;
            let valid = healthy(
                rows,
                t,
                "workload",
                &target.pods[pod],
                now,
                thresholds.max_age_seconds,
            );
            if !available.is_empty() && valid.is_err() {
                break;
            }
            valid?;
            let end = one(rows, t, END, None)?;
            if !fresh(end, now, thresholds.max_age_seconds, &target.pods[pod])
                || end > one(rows, t, SUCCESS, Some("workload"))?
                || end.fract() != 0.
                || one(rows, t, WIDTH, None)? != 60.
            {
                break;
            }
            available.entry(end as i64).or_insert(t);
        }
        windows.push(available);
    }
    let epoch = *windows
        .first()
        .context("EmptyShard")?
        .keys()
        .rev()
        .find(|k| windows.iter().all(|w| w.contains_key(k)))
        .context("NoCommonWorkloadWindow")?;
    let mut groups = BTreeMap::<(&str, &str, &str), Group>::new();
    for (&pod, times) in pods.iter().zip(windows) {
        let mut local = BTreeMap::<(&str, &str, &str), BTreeMap<(&str, &str), f64>>::new();
        for r in &source[pod] {
            let metric = label(r, "__name__")?;
            if ![CPU, COVERAGE, COMPLETED, BUCKET].contains(&metric) {
                continue;
            }
            let Some(value) = at(r, times[&epoch]) else {
                continue;
            };
            let op = label(r, "query_type")?;
            let table = match (label(r, "scope")?, op) {
                ("table", "ALL") => continue,
                ("table", _) => label(r, "table")?,
                ("workload", "ALL") => "",
                ("workload", _) => continue,
                _ => anyhow::bail!("UnknownWorkloadScope"),
            };
            let origin = label(r, "query_origin")?;
            let le = if metric == BUCKET {
                label(r, "le")?
            } else {
                ""
            };
            ensure!(
                matches!(origin, "initial" | "child")
                    && value >= 0.
                    && local
                        .entry((origin, table, op))
                        .or_default()
                        .insert((metric, le), value)
                        .is_none(),
                "InvalidWorkloadSample"
            );
        }
        for origin in ["initial", "child"] {
            ensure!(
                local.contains_key(&(origin, "", "ALL")),
                "MissingWorkloadPopulation"
            );
        }
        for (key, values) in local {
            let group = groups.entry(key).or_default();
            let get = |n| {
                values
                    .get(&(n, ""))
                    .copied()
                    .context("PartialWorkloadSample")
            };
            let completed = get(COMPLETED)?;
            let covered = get(COVERAGE)?;
            ensure!(covered <= completed, "InvalidCpuCoverage");
            group.cpu += get(CPU)?;
            group.completed += completed;
            group.covered += covered;
            if spec.metrics.latency.enabled && !key.1.is_empty() {
                let buckets = values
                    .iter()
                    .filter(|((metric, _), _)| *metric == BUCKET)
                    .map(|((_, le), n)| (le.to_string(), *n))
                    .collect::<BTreeMap<_, _>>();
                ensure!(
                    buckets.contains_key("+Inf")
                        && (group.buckets.is_empty() || group.buckets.keys().eq(buckets.keys())),
                    "IncompleteLatencyBuckets"
                );
                for (le, n) in buckets {
                    *group.buckets.entry(le).or_default() += n;
                }
            }
        }
    }
    let mut top = vec![];
    let mut dominant = Vec::new();
    let mut uncertain = false;
    for origin in ["initial", "child"] {
        let population = &groups[&(origin, "", "ALL")];
        if population.completed == 0. {
            continue;
        }
        let entries = groups
            .iter()
            .filter(|((o, t, _), _)| *o == origin && !t.is_empty())
            .collect::<Vec<_>>();
        let attributed = entries.iter().map(|(_, g)| g.completed).sum::<f64>();
        // More table credits than the population proves overlapping attribution.
        let overlap = attributed > population.completed
            || entries.iter().map(|(_, g)| g.cpu).sum::<f64>() > population.cpu + 1e-6;
        let significant = population.cpu > 0.
            && !overlap
            && attributed * 100.
                >= population.completed * f64::from(config.min_attribution_coverage_percent)
            && population.covered * 100.
                >= population.completed * f64::from(thresholds.min_cpu_coverage_percent);
        let mut leader = None;
        for ((_, name, op), g) in entries {
            if g.completed == 0. {
                continue;
            }
            let coverage = g.covered / g.completed * 100.;
            let (engine, mut eligibility, mut reason) =
                match classify(name, pods, inventory, source, target, spec, now) {
                    Ok((engine, e, r)) => (Some(engine), e, r.to_owned()),
                    Err(e) => (None, Eligibility::Unknown, e.to_string()),
                };
            if *op != "SELECT" {
                eligibility = Eligibility::Unknown;
                reason = "NonReadWorkload".into();
            }
            if overlap {
                eligibility = Eligibility::Unknown;
                reason = "OverlappingAttribution".into();
            } else if g.completed < thresholds.min_query_samples.into()
                || coverage < thresholds.min_cpu_coverage_percent.into()
                || !significant
            {
                eligibility = Eligibility::Unknown;
                reason = "InsufficientAttribution".into();
            }
            let latency = &spec.metrics.latency;
            let ms = if latency.enabled {
                quantile(g, latency.percentile)
            } else {
                None
            };
            if significant
                && g.cpu * 100.
                    >= population.cpu * f64::from(config.dominant_workload_threshold_percent)
            {
                leader = Some(if leader.is_some() {
                    Eligibility::Unknown
                } else {
                    eligibility
                });
            }
            top.push(TableEvidence {
                table: name.to_string(),
                engine,
                origin: origin.to_string(),
                query_type: op.to_string(),
                cpu_seconds: g.cpu,
                cpu_share_percent: significant.then(|| (100. * g.cpu / population.cpu).min(100.)),
                samples: g.completed,
                cpu_coverage_percent: coverage,
                latency_ms: ms,
                latency_high: ms.map(|x| x >= latency.threshold_milliseconds.into()),
                eligibility,
                reason,
            });
        }
        if let Some(e) = leader {
            dominant.push(e);
        } else {
            uncertain = true;
        }
    }
    top.sort_by(|a, b| {
        b.cpu_seconds.total_cmp(&a.cpu_seconds).then_with(|| {
            b.latency_ms
                .partial_cmp(&a.latency_ms)
                .unwrap_or(std::cmp::Ordering::Equal)
        })
    });
    top.truncate(config.top_tables as usize);
    let eligibility =
        if uncertain || dominant.is_empty() || dominant.iter().any(|d| *d != dominant[0]) {
            Eligibility::Unknown
        } else {
            dominant[0]
        };
    let reason = match eligibility {
        Eligibility::Eligible => "ReplicatedReadWorkload",
        Eligibility::Ineligible => "NonReplicatedWorkloadDominant",
        Eligibility::Unknown => "InsufficientOrAmbiguousEvidence",
    };
    Ok(WorkloadAnalysis {
        eligibility,
        reason: reason.into(),
        window_end_seconds: Some(epoch),
        top_tables: top,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> (DatabaseAutoscalerSpec, MetricTarget, Inventory) {
        let policy: crate::crd::DatabaseAutoscaler = serde_yaml::from_str(include_str!(
            "../../../../manifests/example-clickhouse-autoscaler.yaml"
        ))
        .unwrap();
        let target = MetricTarget {
            namespace: "lab".into(),
            pods: BTreeMap::from([(
                "p".into(),
                PodIdentity {
                    uid: None,
                    ip: "10.0.0.1".into(),
                    started_at: 1,
                    labels: Default::default(),
                },
            )]),
        };
        let inventory = BTreeMap::from([(
            "p".into(),
            TableInventory {
                shard: 0,
                replica: 0,
                last_success_seconds: 198.,
                tables: vec![Table {
                    database: "finance".into(),
                    table: "ledger".into(),
                    engine: "ReplicatedReplacingMergeTree".into(),
                    has_own_data: true,
                }],
            },
        )]);
        (policy.spec, target, inventory)
    }

    fn row(name: &str, value: f64, labels: &[(&str, &str)]) -> Series {
        let mut metric = BTreeMap::from([("__name__".into(), name.into())]);
        for &(k, v) in labels {
            metric.insert(k.into(), v.into());
        }
        Series {
            metric,
            values: vec![Sample {
                timestamp: 200.,
                value,
            }],
        }
    }
    fn health(collector: &str) -> Sources {
        let labels = &[("collector", collector)];
        BTreeMap::from([(
            "p".into(),
            vec![
                row("up", 1., &[]),
                row(COLLECTOR, 1., labels),
                row(SUCCESS, 198., labels),
            ],
        )])
    }

    #[test]
    fn table_evidence_distinguishes_replication_and_rejects_overlapping_attribution() {
        let (mut spec, target, mut inventory) = fixture();
        let mut data = health("workload");
        let rows = data.get_mut("p").unwrap();
        rows.extend([row(END, 180., &[]), row(WIDTH, 60., &[])]);
        for (origin, table, n) in [
            ("child", "", 0.),
            ("initial", "", 100.),
            ("initial", "finance.ledger", 100.),
        ] {
            let mut labels = vec![
                ("query_origin", origin),
                (
                    "scope",
                    if table.is_empty() {
                        "workload"
                    } else {
                        "table"
                    },
                ),
                (
                    "query_type",
                    if table.is_empty() { "ALL" } else { "SELECT" },
                ),
                ("table", table),
            ];
            for (name, value) in [(COVERAGE, n), (COMPLETED, n), (CPU, n * 0.05)] {
                rows.push(row(name, value, &labels));
            }
            if !table.is_empty() {
                for bound in ["0.25", "+Inf"] {
                    labels.push(("le", bound));
                    rows.push(row(BUCKET, n, &labels));
                    labels.pop();
                }
            }
        }
        let read = |inventory: &Inventory, data: &Sources, spec: &DatabaseAutoscalerSpec| {
            analyze(&target, &["p"], inventory, data, spec, 205.).unwrap()
        };
        let eligible = read(&inventory, &data, &spec);
        assert_eq!(eligible.eligibility, Eligibility::Eligible);
        let top = &eligible.top_tables[0];
        assert_eq!(top.cpu_share_percent, Some(100.));
        assert_eq!(top.latency_ms, Some(237.5));
        assert_eq!(top.latency_high, Some(false));
        spec.metrics.latency.threshold_milliseconds = 200;
        inventory.get_mut("p").unwrap().tables[0].engine = "MergeTree".into();
        let local = read(&inventory, &data, &spec);
        assert_eq!(local.eligibility, Eligibility::Ineligible);
        assert_eq!(local.top_tables[0].latency_high, Some(true));
        spec.metrics.workload.min_query_samples = 101;
        assert_eq!(
            read(&inventory, &data, &spec).eligibility,
            Eligibility::Unknown
        );
        spec.metrics.workload.min_query_samples = 100;
        let rows = data.get_mut("p").unwrap();
        let mut duplicate = rows
            .iter()
            .filter(|r| r.metric.get("scope").is_some_and(|s| s == "table"))
            .map(|r| Series {
                metric: r.metric.clone(),
                values: r.values.clone(),
            })
            .collect::<Vec<_>>();
        for r in &mut duplicate {
            r.metric.insert("table".into(), "finance.journal".into());
        }
        rows.extend(duplicate);
        let ambiguous = read(&inventory, &data, &spec);
        assert_eq!(ambiguous.eligibility, Eligibility::Unknown);
        assert!(
            ambiguous
                .top_tables
                .iter()
                .all(|t| t.cpu_share_percent.is_none() && t.reason == "OverlappingAttribution")
        );
    }

    #[test]
    fn distributed_mapping_requires_a_verified_cluster_and_target_table() {
        let (spec, target, mut inventory) = fixture();
        inventory.get_mut("p").unwrap().tables.push(Table {
            database: "reporting".into(),
            table: "rollup".into(),
            engine: "Distributed".into(),
            has_own_data: false,
        });
        let mut data = health("distributed");
        let mut labels = vec![("database", "reporting"), ("table", "rollup")];
        let check = |s: &Sources| {
            classify(
                "reporting.rollup",
                &["p"],
                &inventory,
                s,
                &target,
                &spec,
                205.,
            )
        };
        assert!(check(&data).is_err());
        let rows = data.get_mut("p").unwrap();
        rows.push(row(RESOLVED, 1., &labels));
        labels.extend([
            ("target_database", "finance"),
            ("target_table", "ledger"),
            ("target_cluster", spec.target_ref.name.as_str()),
        ]);
        rows.push(row(MAPPING, 1., &labels));
        assert_eq!(check(&data).unwrap().1, Eligibility::Eligible);
        data.get_mut("p")
            .unwrap()
            .last_mut()
            .unwrap()
            .metric
            .insert("target_cluster".into(), "other".into());
        assert!(check(&data).is_err());
    }

    #[test]
    fn replication_evidence_checks_freshness_completeness_and_configured_lag() {
        let (spec, target, inventory) = fixture();
        let mut data = health("replicas");
        let rows = data.get_mut("p").unwrap();
        rows.push(row(ROWS, 1., &[("collector", "replicas")]));
        for (name, v) in [
            (READONLY, 0.),
            (EXPIRED, 0.),
            (ACTIVE_REPLICAS, 1.),
            (TOTAL, 1.),
            (QUEUE, 2.),
            (INSERTS, 1.),
            (DELAY, 10.),
        ] {
            rows.push(row(
                name,
                v,
                &[("database", "finance"), ("table", "ledger")],
            ));
        }
        let check = |s: &Sources, limits: &ReplicationSpec, now| {
            check_replication(&target, &["p"], &inventory, s, limits, now)
        };
        let mut limits = spec.metrics.replication;
        check(&data, &limits, 205.).unwrap();
        assert!(check(&data, &limits, 300.).is_err());
        // Within the policy limits, yet one queued insert is still missing locally.
        let caught_up = |s: &Sources| {
            replica_values(&target, "p", &inventory, s, 60, 205.)
                .and_then(|v| v.check_caught_up(&limits))
        };
        assert!(caught_up(&data).is_err());
        let mut fetched = data.clone();
        for r in fetched.get_mut("p").unwrap() {
            if r.metric["__name__"] == INSERTS {
                r.values[0].value = 0.;
            }
            // Another replica is joining, which must not hold this one back.
            if r.metric["__name__"] == TOTAL {
                r.values[0].value = 2.;
            }
        }
        caught_up(&fetched).unwrap();
        assert!(check(&fetched, &limits, 205.).is_err());
        limits.max_delay_seconds = 9;
        assert!(check(&data, &limits, 205.).is_err());
        limits.max_delay_seconds = 10;
        data.get_mut("p").unwrap().pop();
        assert!(check(&data, &limits, 205.).is_err());
    }
}
