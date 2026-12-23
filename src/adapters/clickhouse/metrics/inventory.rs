//! Read the complete table population before classifying local data risks.
use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result, ensure};
use chrono::Utc;
use serde::Serialize;

use super::{
    COLLECTOR, ClickHouseMetrics, SUCCESS, Scrapes, fresh, latest, selector, validate_sources,
    value,
};
use crate::{adapter::MetricTarget, prometheus::Series};

const TABLE: &str = "ch_sidecar_table_info";
const ROWS: &str = "ch_sidecar_collector_result_rows";
const NAMES: &[&str] = &["up", COLLECTOR, SUCCESS, ROWS, TABLE];

#[derive(Debug, Serialize)]
pub struct Table {
    pub database: String,
    pub table: String,
    pub engine: String,
    pub has_own_data: bool,
}

#[derive(Debug, Serialize)]
pub struct TableInventory {
    pub shard: u32,
    pub replica: u32,
    pub last_success_seconds: f64,
    pub tables: Vec<Table>,
}

impl ClickHouseMetrics {
    pub async fn table_inventory(
        &self,
        target: &MetricTarget,
    ) -> Result<BTreeMap<String, TableInventory>> {
        // No inventory older than a minute can authorize a scale request.
        let age = self.max_age.min(60);
        let query = selector(target, "exporter", NAMES, age, r#",collector=~"tables|""#)?;
        let series = self
            .prometheus
            .query_samples(&query)
            .await
            .context("failed to fetch ClickHouse table inventory")?;
        let now = Utc::now().timestamp_millis() as f64 / 1000.;
        parse(target, series, now, age)
    }
}

fn parse(
    target: &MetricTarget,
    series: Vec<Series>,
    now: f64,
    age: u32,
) -> Result<BTreeMap<String, TableInventory>> {
    ensure!(!target.pods.is_empty(), "empty table inventory target");
    validate_sources(target, "exporter", NAMES, &series)?;
    let mut health = BTreeMap::<String, Scrapes>::new();
    let mut entries = BTreeMap::<String, Vec<Series>>::new();
    for row in series {
        let pod = row.metric["pod"].clone();
        let name = &row.metric["__name__"];
        if name == TABLE {
            entries.entry(pod).or_default().push(row);
        } else {
            if name != "up" {
                ensure!(
                    row.metric.get("collector").map(String::as_str) == Some("tables"),
                    "wrong collector for {pod}"
                );
            }
            ensure!(
                health
                    .entry(pod.clone())
                    .or_default()
                    .insert(name.clone(), row.values)
                    .is_none(),
                "duplicate {name} for {pod}"
            );
        }
    }
    let mut inventories = BTreeMap::new();
    for (pod, identity) in &target.pods {
        let rows = health
            .get(pod)
            .with_context(|| format!("missing tables collector for {pod}"))?;
        let t = latest(rows, now, age, identity)
            .with_context(|| format!("invalid inventory scrape for {pod}"))?;
        let gauge = |name| {
            value(rows, name, t).with_context(|| format!("invalid tables collector for {pod}"))
        };
        ensure!(gauge(COLLECTOR)? == 1., "tables collector down for {pod}");
        let success = gauge(SUCCESS)?;
        ensure!(
            success > 0. && success <= t && fresh(success, now, age, identity),
            "stale or invalid tables collection for {pod}"
        );
        let expected = gauge(ROWS)?;
        let mut seen = BTreeSet::new();
        let mut tables = Vec::new();
        // Older samples can include a table dropped since the last scrape.
        // A healthy, explicitly reported zero is the only valid empty inventory.
        for row in entries.remove(pod).unwrap_or_default() {
            let sample = row.values.last().context("empty table series")?;
            ensure!(
                sample.timestamp <= t,
                "inventory newer than scrape health for {pod}"
            );
            if sample.timestamp < t {
                continue;
            }
            ensure!(sample.value == 1., "invalid table info gauge for {pod}");
            let label = |key: &str| {
                row.metric
                    .get(key)
                    .filter(|s| !s.is_empty())
                    .with_context(|| format!("missing {key} for {pod}"))
            };
            let database = label("database")?.clone();
            let table = label("table")?.clone();
            let engine = label("engine")?.clone();
            ensure!(
                !matches!(
                    database.as_str(),
                    "system" | "information_schema" | "INFORMATION_SCHEMA"
                ) && engine
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'_'),
                "invalid table metadata for {pod}"
            );
            let has_own_data = match label("has_own_data")?.as_str() {
                "1" => true,
                "0" => false,
                _ => anyhow::bail!("invalid has_own_data for {pod}"),
            };
            ensure!(
                seen.insert((database.clone(), table.clone())),
                "duplicate table {database}.{table} for {pod}"
            );
            tables.push(Table {
                database,
                table,
                engine,
                has_own_data,
            });
        }
        ensure!(
            expected == tables.len() as f64,
            "incomplete inventory for {pod}: expected {expected} tables, received {}",
            tables.len()
        );
        tables.sort_by(|a, b| (&a.database, &a.table).cmp(&(&b.database, &b.table)));
        inventories.insert(
            pod.clone(),
            TableInventory {
                shard: identity.labels["clickhouse.com/shard-id"].parse()?,
                replica: identity.labels["clickhouse.com/replica-id"].parse()?,
                last_success_seconds: success,
                tables,
            },
        );
    }
    Ok(inventories)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{adapter::PodIdentity, prometheus::Sample};

    fn target() -> MetricTarget {
        MetricTarget {
            namespace: "lab".into(),
            pods: BTreeMap::from([(
                "p".into(),
                PodIdentity {
                    ip: "10.0.0.1".into(),
                    started_at: 100,
                    labels: BTreeMap::from([
                        ("clickhouse.com/shard-id".into(), "1".into()),
                        ("clickhouse.com/replica-id".into(), "0".into()),
                    ]),
                },
            )]),
        }
    }

    fn point(name: &str, value: f64) -> Series {
        let mut metric = BTreeMap::from([
            ("__name__".into(), name.into()),
            ("namespace".into(), "lab".into()),
            ("pod".into(), "p".into()),
            ("container".into(), "exporter".into()),
            ("job".into(), "lab/clickhouse".into()),
            ("instance".into(), "10.0.0.1:9187".into()),
            ("shard".into(), "1".into()),
            ("replica".into(), "0".into()),
        ]);
        match name {
            TABLE => metric.extend([
                ("database".into(), "db".into()),
                ("table".into(), "events".into()),
                ("engine".into(), "Distributed".into()),
                ("has_own_data".into(), "1".into()),
            ]),
            "up" => {}
            _ => {
                metric.insert("collector".into(), "tables".into());
            }
        }
        Series {
            metric,
            values: vec![Sample {
                timestamp: 200.,
                value,
            }],
        }
    }

    fn snapshot(count: f64) -> Vec<Series> {
        vec![
            point("up", 1.),
            point(COLLECTOR, 1.),
            point(SUCCESS, 195.),
            point(ROWS, count),
        ]
    }

    fn read(rows: Vec<Series>) -> Result<BTreeMap<String, TableInventory>> {
        parse(&target(), rows, 205., 60)
    }

    #[test]
    fn inventory_includes_all_engines_before_classification() {
        let mut rows = snapshot(2.);
        rows.push(point(TABLE, 1.));
        let mut other = point(TABLE, 1.);
        other.metric.insert("database".into(), "other".into());
        other
            .metric
            .insert("engine".into(), "ReplicatedMergeTree".into());
        rows.push(other);
        let tables = read(rows).unwrap().remove("p").unwrap();
        assert_eq!((tables.shard, tables.replica), (1, 0));
        assert_eq!(tables.tables.len(), 2);
        assert_eq!(tables.tables[1].engine, "ReplicatedMergeTree");
    }

    #[test]
    fn only_verified_zero_accepts_an_empty_inventory() {
        assert!(read(snapshot(0.)).unwrap()["p"].tables.is_empty());
        assert!(read(vec![]).is_err());
        assert!(read(snapshot(1.)).is_err());
        for i in 0..4 {
            let mut rows = snapshot(0.);
            rows.remove(i);
            assert!(read(rows).is_err());
        }
        let mut rows = snapshot(0.);
        rows.push(point(TABLE, 1.));
        assert!(read(rows).is_err());
    }

    #[test]
    fn does_not_reuse_old_rows_after_a_drop_or_incomplete_scrape() {
        for count in [0., 1.] {
            let mut rows = snapshot(count);
            let mut dropped = point(TABLE, 1.);
            dropped.values[0].timestamp = 190.;
            rows.push(dropped);
            assert_eq!(read(rows).is_ok(), count == 0.);
        }
    }

    #[test]
    fn down_stale_future_and_misaligned_collector_samples_fail_closed() {
        for (idx, value) in [(0, 0.), (1, 0.), (2, 120.), (2, 201.), (3, 0.5)] {
            let mut rows = snapshot(0.);
            rows[idx].values[0].value = value;
            assert!(read(rows).is_err());
        }
        let mut rows = snapshot(0.);
        rows[2].values[0].timestamp -= 10.;
        assert!(read(rows).is_err());
        let mut rows = snapshot(0.);
        rows[1].metric.insert("collector".into(), "workload".into());
        assert!(read(rows).is_err());
    }

    #[test]
    fn rejects_malformed_or_duplicate_tables_and_mixed_targets() {
        for (key, bad) in [
            ("database", "system"),
            ("table", ""),
            ("engine", ""),
            ("has_own_data", "true"),
            ("replica", "1"),
            ("shard", "2"),
            ("job", "other"),
            ("instance", "10.0.0.2:9187"),
        ] {
            let mut rows = snapshot(1.);
            let mut table = point(TABLE, 1.);
            table.metric.insert(key.into(), bad.into());
            rows.push(table);
            assert!(read(rows).is_err(), "accepted {key}={bad}");
        }
        let mut rows = snapshot(1.);
        rows.push(point(TABLE, 0.));
        assert!(read(rows).is_err());
        let mut rows = snapshot(2.);
        rows.extend([point(TABLE, 1.), point(TABLE, 1.)]);
        assert!(read(rows).is_err());
        let mut rows = snapshot(0.);
        rows.push(point(ROWS, 0.));
        assert!(read(rows).is_err());
    }
}
