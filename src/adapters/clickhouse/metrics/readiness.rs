//! Per-replica evidence for starting and stopping client traffic.
use super::{evidence::replica_values, *};
use crate::adapters::clickhouse::traffic::serving;
use std::collections::BTreeSet;

const QUEUED_WRITES: &str = "ClickHouseMetrics_DistributedFilesToInsert";
const DRAIN: &[&str] = &["up", ACTIVE, QUEUED_WRITES];
/// Time for the endpoint removal to reach every node before a sample counts.
const SETTLE_SECONDS: f64 = 5.;
/// One idle sample can fall between two queries on a pooled connection.
const IDLE_SAMPLES: usize = 2;

type Tables = BTreeSet<(String, String)>;

/// Engines the ClickHouse operator creates on every replica.
fn synchronized(inventory: &TableInventory, distributed: bool) -> Tables {
    inventory
        .tables
        .iter()
        .filter(|t| {
            t.engine.starts_with("Replicated") || (distributed && t.engine == "Distributed")
        })
        .map(|t| (t.database.clone(), t.table.clone()))
        .collect()
}

/// Tables a replica needs before it can answer for its shard. Serving peers define
/// it. Without any, use every replicated table seen on the shard.
fn required_tables(peers: &[(bool, Option<&TableInventory>)]) -> Result<Tables> {
    if !peers.iter().any(|(serving, _)| *serving) {
        return Ok(peers
            .iter()
            .filter_map(|(_, inventory)| *inventory)
            .flat_map(|inventory| synchronized(inventory, false))
            .collect());
    }
    peers
        .iter()
        .filter(|(serving, _)| *serving)
        .filter_map(|(_, inventory)| *inventory)
        .map(|inventory| synchronized(inventory, true))
        .reduce(|common, tables| common.intersection(&tables).cloned().collect())
        .context("table inventory is unavailable on every serving replica of this shard")
}

fn check_idle(
    rows: &Scrapes,
    identity: &PodIdentity,
    since: f64,
    now: f64,
    age: u32,
) -> Result<()> {
    latest(rows, now, age, identity)?;
    let recent = rows["up"]
        .iter()
        .rev()
        .take_while(|s| s.timestamp >= since + SETTLE_SECONDS)
        .take(IDLE_SAMPLES)
        .collect::<Vec<_>>();
    ensure!(
        recent.len() == IDLE_SAMPLES,
        "waiting for {IDLE_SAMPLES} samples taken after traffic stopped"
    );
    for sample in recent {
        ensure!(sample.value == 1., "scrape target down");
        let queries = value(rows, ACTIVE, sample.timestamp)?;
        ensure!(queries == 0., "{queries} queries running");
        let files = value(rows, QUEUED_WRITES, sample.timestamp)?;
        ensure!(files == 0., "{files} Distributed files not yet sent");
    }
    Ok(())
}

impl ClickHouseMetrics {
    /// Check each candidate alone, so one bad replica cannot hold back the others.
    pub(in crate::adapters::clickhouse) async fn serving_checks(
        &self,
        target: &MetricTarget,
        candidates: &[&str],
    ) -> Vec<(String, Result<()>)> {
        let shard = |pod: &str| target.pods[pod].labels.get("clickhouse.com/shard-id");
        let shards = candidates.iter().map(|p| shard(p)).collect::<BTreeSet<_>>();
        let only = |pod: &str| MetricTarget {
            namespace: target.namespace.clone(),
            pods: BTreeMap::from([(pod.to_owned(), target.pods[pod].clone())]),
        };
        let inventories = futures::future::join_all(
            target
                .pods
                .keys()
                .filter(|pod| shards.contains(&shard(pod)))
                .map(|pod| async move { (pod, self.table_inventory(&only(pod)).await) }),
        )
        .await
        .into_iter()
        .collect::<BTreeMap<_, _>>();

        futures::future::join_all(candidates.iter().map(|&pod| {
            let inventories = &inventories;
            async move {
                let result = async {
                    let inventory = inventories[&pod.to_owned()]
                        .as_ref()
                        .map_err(|e| anyhow::anyhow!("{e:#}"))?;
                    let peers = inventories
                        .iter()
                        .filter(|(name, _)| shard(name) == shard(pod))
                        .map(|(name, found)| {
                            let found = found.as_ref().ok().and_then(|i| i.get(*name));
                            (serving(&target.pods[*name]), found)
                        })
                        .collect::<Vec<_>>();
                    let present = synchronized(&inventory[pod], true);
                    let missing = required_tables(&peers)?
                        .difference(&present)
                        .map(|(database, table)| format!("{database}.{table}"))
                        .collect::<Vec<_>>();
                    ensure!(missing.is_empty(), "missing tables {}", missing.join(", "));
                    self.check_caught_up(&only(pod), pod, inventory).await
                }
                .await;
                (pod.to_owned(), result)
            }
        }))
        .await
    }

    async fn check_caught_up(
        &self,
        target: &MetricTarget,
        pod: &str,
        inventory: &BTreeMap<String, TableInventory>,
    ) -> Result<()> {
        let limits = self
            .config
            .as_ref()
            .map(|spec| spec.metrics.replication.clone())
            .unwrap_or_default();
        let source = self.replica_sources(target, limits.max_age_seconds).await?;
        let now = Utc::now().timestamp_millis() as f64 / 1000.;
        replica_values(target, pod, inventory, &source, limits.max_age_seconds, now)?
            .check_caught_up(&limits)
    }

    /// Reasons the retiring replicas are still busy. Empty means safe to remove.
    pub(in crate::adapters::clickhouse) async fn drain_blockers(
        &self,
        target: &MetricTarget,
        since: DateTime<Utc>,
    ) -> Result<Vec<String>> {
        // Two samples must fit even when the policy accepts only very fresh CPU.
        let window = self.max_age.max(120);
        let query = selector(target, "clickhouse-server", DRAIN, window, "")?;
        let series = self.prometheus.query_samples(&query).await?;
        let rows = index(target, "clickhouse-server", DRAIN, series)?;
        let now = Utc::now().timestamp_millis() as f64 / 1000.;
        let since = since.timestamp_millis() as f64 / 1000.;
        Ok(target
            .pods
            .iter()
            .filter_map(|(pod, identity)| {
                rows.get(pod)
                    .context("missing native metrics")
                    .and_then(|rows| check_idle(rows, identity, since, now, self.max_age))
                    .err()
                    .map(|error| format!("{pod}: {error:#}"))
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn inventory(tables: &[(&str, &str)]) -> TableInventory {
        TableInventory {
            shard: 0,
            replica: 0,
            last_success_seconds: 1.,
            tables: tables
                .iter()
                .map(|(table, engine)| Table {
                    database: "db".into(),
                    table: (*table).into(),
                    engine: (*engine).into(),
                    has_own_data: true,
                })
                .collect(),
        }
    }

    #[test]
    fn serving_peers_define_the_required_schema() {
        let first = inventory(&[
            ("events", "Distributed"),
            ("local", "ReplicatedMergeTree"),
            ("scratch", "Distributed"),
            ("notes", "MergeTree"),
        ]);
        let second = inventory(&[("events", "Distributed"), ("local", "ReplicatedMergeTree")]);
        let empty = inventory(&[]);
        let names = |peers: &[(bool, Option<&TableInventory>)]| {
            required_tables(peers)
                .unwrap()
                .into_iter()
                .map(|(_, table)| table)
                .collect::<Vec<_>>()
        };
        // One-off and unsynchronized tables cannot keep a replica out of service.
        assert_eq!(
            names(&[
                (true, Some(&first)),
                (true, Some(&second)),
                (false, Some(&empty))
            ]),
            ["events", "local"]
        );
        // The first rollout has no serving peers.
        assert_eq!(
            names(&[(false, Some(&first)), (false, Some(&empty))]),
            ["local"]
        );
        assert!(required_tables(&[(true, None), (false, Some(&empty))]).is_err());
    }

    #[test]
    fn a_replica_is_idle_only_after_two_quiet_samples_since_traffic_stopped() {
        let identity = PodIdentity {
            uid: None,
            ip: "10.0.0.1".into(),
            started_at: 1,
            labels: Default::default(),
        };
        let rows = |queries: [f64; 3], files: f64| {
            let series = |values: [f64; 3]| {
                [100., 110., 120.]
                    .into_iter()
                    .zip(values)
                    .map(|(timestamp, value)| Sample { timestamp, value })
                    .collect::<Vec<_>>()
            };
            Scrapes::from([
                ("up".into(), series([1.; 3])),
                (ACTIVE.into(), series(queries)),
                (QUEUED_WRITES.into(), series([files; 3])),
            ])
        };
        let check = |rows: &Scrapes, since, now| check_idle(rows, &identity, since, now, 60);
        check(&rows([5., 0., 0.], 0.), 104., 125.).unwrap();
        // The sample at 110 predates the settle time.
        assert!(check(&rows([0.; 3], 0.), 106., 125.).is_err());
        assert!(check(&rows([0., 1., 0.], 0.), 100., 125.).is_err());
        assert!(check(&rows([0.; 3], 1.), 100., 125.).is_err());
        assert!(check(&rows([0.; 3], 0.), 100., 500.).is_err());
        let mut missing = rows([0.; 3], 0.);
        missing.remove(QUEUED_WRITES);
        assert!(check(&missing, 100., 125.).is_err());
    }
}
