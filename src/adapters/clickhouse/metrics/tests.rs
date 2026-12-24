use super::*;

fn target() -> MetricTarget {
    let mut pods = BTreeMap::new();
    for (i, (shard, replica)) in [(0, 0), (0, 1), (1, 0), (1, 1)].into_iter().enumerate() {
        pods.insert(
            format!("pod-{i}"),
            PodIdentity {
                uid: None,
                ip: format!("10.0.0.{i}"),
                started_at: 100,
                labels: BTreeMap::from([
                    ("clickhouse.com/cluster".into(), "analytics".into()),
                    ("clickhouse.com/shard-id".into(), shard.to_string()),
                    ("clickhouse.com/replica-id".into(), replica.to_string()),
                ]),
            },
        );
    }
    MetricTarget {
        namespace: "lab".into(),
        pods,
    }
}

fn fixture(exporter: bool) -> Vec<Series> {
    let mut rows = vec![];
    for (pod, identity) in target().pods {
        for &name in if exporter { SIDECAR } else { NATIVE } {
            let mut metric = BTreeMap::from([
                ("__name__".into(), name.into()),
                ("namespace".into(), "lab".into()),
                ("job".into(), "lab/clickhouse".into()),
                ("pod".into(), pod.clone()),
                (
                    "shard".into(),
                    identity.labels["clickhouse.com/shard-id"].clone(),
                ),
                (
                    "replica".into(),
                    identity.labels["clickhouse.com/replica-id"].clone(),
                ),
                (
                    "instance".into(),
                    format!("{}:{}", identity.ip, if exporter { 9187 } else { 9363 }),
                ),
                (
                    "container".into(),
                    if exporter {
                        "exporter"
                    } else {
                        "clickhouse-server"
                    }
                    .into(),
                ),
            ]);
            if [COLLECTOR, SUCCESS].contains(&name) {
                metric.insert("collector".into(), "workload".into());
            }
            if [COMPLETED, FAILED, READ, WRITTEN].contains(&name) {
                metric.extend([
                    ("query_type".into(), "ALL".into()),
                    ("scope".into(), "workload".into()),
                    ("query_origin".into(), "initial".into()),
                ]);
            }
            let values = [190., 200.]
                .into_iter()
                .map(|timestamp| Sample {
                    timestamp,
                    value: match name {
                        USER => 0.2,
                        SYSTEM => 0.1,
                        MEMORY => 500.,
                        SUCCESS => timestamp - 1.,
                        END => timestamp - 20.,
                        WIDTH => 60.,
                        COMPLETED => 120.,
                        FAILED => 0.,
                        _ => 1.,
                    },
                })
                .collect();
            rows.push(Series { metric, values });
        }
    }
    rows
}

fn native() -> Targets {
    index(&target(), "clickhouse-server", NATIVE, fixture(false)).unwrap()
}
fn sidecar() -> Targets {
    index(&target(), "exporter", SIDECAR, fixture(true)).unwrap()
}

#[test]
fn reports_per_replica_shard_and_cluster_using_latest_common_epoch() {
    let mut sidecar = sidecar();
    let last = sidecar.get_mut("pod-3").unwrap();
    last.get_mut(END).unwrap()[1].value = 170.;
    last.get_mut(COMPLETED).unwrap()[1].value = 0.;
    let report = assemble(&target(), native(), Ok(sidecar), 205., 60, 60)
        .unwrap()
        .report();
    assert_eq!(report["pods"][3]["replica"], 1);
    assert_eq!(report["pods"][3]["shard"], 1);
    assert_eq!(report["pods"][3]["initial_workload_60s"]["completed"], 0.0);
    assert_eq!(
        report["shards"]["0"]["initial_workload_60s"]["window_end_seconds"],
        180
    );
    assert_eq!(
        report["shards"]["1"]["initial_workload_60s"]["window_end_seconds"],
        170
    );
    let totals = &report["totals"];
    assert_eq!(totals["initial_workload_60s"]["window_end_seconds"], 170);
    assert_eq!(totals["initial_workload_60s"]["queries_per_second"], 6.);
    assert_eq!(totals["resources"]["resident_bytes"], 2000.);
    assert!(
        (totals["resources"]["server_cpu_millicores"]
            .as_f64()
            .unwrap()
            - 1200.)
            .abs()
            < 1e-6
    );
}

#[test]
fn missing_or_incompatible_workloads_are_never_zero_filled() {
    for (metric, v) in [
        (COLLECTOR, 0.),
        ("up", 0.),
        (WIDTH, 30.),
        (END, 130.),
        (END, 165.),
        (SUCCESS, 120.),
    ] {
        let mut sidecar = sidecar();
        let last = sidecar.get_mut("pod-0").unwrap();
        last.get_mut(metric).unwrap()[1].value = v;
        if v == 165. {
            last.get_mut(END).unwrap()[0].value = 160.;
        }
        let report = assemble(&target(), native(), Ok(sidecar), 205., 60, 60)
            .unwrap()
            .report();
        assert!(report["totals"]["initial_workload_60s"].is_null());
        assert_eq!(report["shards"]["1"]["workload_complete"], true);
        assert_eq!(report["shards"]["0"]["workload_complete"], false);
        if v != 165. {
            assert!(report["pods"][0]["workload_error"].is_string());
        }
    }
    let report = assemble(&target(), native(), Ok(Targets::new()), 205., 60, 60)
        .unwrap()
        .report();
    assert_eq!(report["totals"]["workload_complete"], false);
}

#[test]
fn refuses_bad_identities_duplicate_series_and_overlapping_workload_groups() {
    for key in [
        "namespace",
        "pod",
        "shard",
        "replica",
        "instance",
        "container",
    ] {
        let mut series = fixture(false);
        series[0].metric.insert(key.into(), "wrong".into());
        assert!(index(&target(), "clickhouse-server", NATIVE, series).is_err());
    }
    let mut series = fixture(false);
    series.extend(fixture(false));
    assert!(index(&target(), "clickhouse-server", NATIVE, series).is_err());
    let mut series = fixture(true);
    series
        .iter_mut()
        .find(|s| s.metric["__name__"] == COMPLETED)
        .unwrap()
        .metric
        .insert("query_origin".into(), "child".into());
    assert!(index(&target(), "exporter", SIDECAR, series).is_err());
}

#[test]
fn stale_future_retired_incomplete_and_failed_native_samples_block_policy() {
    let check = |rows, now| assemble(&target(), rows, Ok(Targets::new()), now, 60, 60);
    assert!(check(native(), 261.).is_err());
    assert!(check(native(), 199.).is_err());
    let mut new_pods = target();
    new_pods.pods.get_mut("pod-0").unwrap().started_at = 202;
    assert!(assemble(&new_pods, native(), Ok(Targets::new()), 205., 60, 60).is_err());
    let mut missing = native();
    missing.remove("pod-2");
    assert!(check(missing, 205.).is_err());
    let mut partial = native();
    partial
        .get_mut("pod-2")
        .unwrap()
        .get_mut(USER)
        .unwrap()
        .pop();
    assert!(check(partial, 205.).is_err());
    let mut down = native();
    down.get_mut("pod-1").unwrap().get_mut("up").unwrap()[1].value = 0.;
    assert!(check(down, 205.).is_err());
}
