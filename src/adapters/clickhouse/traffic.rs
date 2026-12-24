//! Controls which replicas a labelled Service sends client traffic to.
use super::*;
use crate::{
    adapter::DrainProgress,
    crd::{TrafficBlocker, TrafficStatus},
};
use chrono::{DateTime, Utc};

pub const TRAFFIC_LABEL: &str = "autoscaling.example.io/traffic";
const ENABLED: &str = "enabled";
const DRAINING: &str = "draining";

fn state(identity: &PodIdentity) -> Option<&str> {
    identity.labels.get(TRAFFIC_LABEL).map(String::as_str)
}

pub(super) fn serving(identity: &PodIdentity) -> bool {
    state(identity) == Some(ENABLED)
}

fn replica(identity: &PodIdentity) -> Result<u32> {
    Ok(identity
        .labels
        .get("clickhouse.com/replica-id")
        .context("missing replica id")?
        .parse()?)
}

/// Split off the replicas a reduction removes. Every survivor must already serve,
/// or draining could leave a shard without client traffic.
fn retiring(target: &MetricTarget, desired: u32) -> Result<(MetricTarget, Vec<String>)> {
    let mut pods = BTreeMap::new();
    let mut idle_survivors = Vec::new();
    for (name, identity) in &target.pods {
        if replica(identity)? >= desired {
            pods.insert(name.clone(), identity.clone());
        } else if !serving(identity) {
            idle_survivors.push(name.clone());
        }
    }
    let target = MetricTarget {
        namespace: target.namespace.clone(),
        pods,
    };
    Ok((target, idle_survivors))
}

fn label_patch(identity: &PodIdentity, value: &str) -> Value {
    let mut patch = json!({"metadata": {"labels": {TRAFFIC_LABEL: value}}});
    // A Pod recreated under the same name must not inherit this decision.
    if let Some(uid) = &identity.uid {
        patch["metadata"]["uid"] = json!(uid);
    }
    patch
}

impl ClickHouseAdapter {
    async fn set_traffic(&self, pod: &str, identity: &PodIdentity, value: &str) -> Result<()> {
        if state(identity) == Some(value) {
            return Ok(());
        }
        Api::<Pod>::namespaced(self.client.clone(), &self.namespace)
            .patch(
                pod,
                &PatchParams::default(),
                &Patch::Merge(label_patch(identity, value)),
            )
            .await
            .with_context(|| format!("failed to set traffic to {value} on Pod {pod}"))?;
        Ok(())
    }

    pub(super) async fn admit(
        &self,
        target: &MetricTarget,
        retiring_from: Option<u32>,
    ) -> Result<TrafficStatus> {
        let mut status = TrafficStatus::default();
        let mut candidates = Vec::new();
        for (name, identity) in &target.pods {
            if retiring_from.is_some_and(|n| replica(identity).is_ok_and(|id| id >= n)) {
                if serving(identity) {
                    status.enabled.push(name.clone());
                } else {
                    status.draining.push(name.clone());
                }
            } else if serving(identity) {
                status.enabled.push(name.clone());
            } else {
                candidates.push(name.as_str());
            }
        }
        if candidates.is_empty() {
            return Ok(status);
        }
        for (name, result) in self.metrics.serving_checks(target, &candidates).await {
            let result = match result {
                Ok(()) => self.set_traffic(&name, &target.pods[&name], ENABLED).await,
                Err(error) => Err(error),
            };
            match result {
                Ok(()) => status.enabled.push(name),
                Err(error) => status.waiting.push(TrafficBlocker {
                    pod: name,
                    reason: format!("{error:#}"),
                }),
            }
        }
        status.enabled.sort();
        Ok(status)
    }

    pub(super) async fn drain(
        &self,
        request: &ScaleRequest,
        target: &MetricTarget,
        since: Option<DateTime<Utc>>,
    ) -> Result<DrainProgress> {
        let (retiring, idle_survivors) = retiring(target, request.desired_units)?;
        if !idle_survivors.is_empty() {
            return Ok(DrainProgress {
                started: since.is_some(),
                blockers: idle_survivors
                    .into_iter()
                    .map(|pod| format!("{pod} must serve traffic first"))
                    .collect(),
            });
        }
        for (name, identity) in &retiring.pods {
            self.set_traffic(name, identity, DRAINING).await?;
        }
        let blockers = match since {
            Some(since) => self.metrics.drain_blockers(&retiring, since).await?,
            None => vec!["waiting for client traffic to stop".into()],
        };
        Ok(DrainProgress {
            started: true,
            blockers,
        })
    }

    pub(super) async fn undrain(&self, target: &MetricTarget) -> Result<()> {
        for (name, identity) in &target.pods {
            if state(identity) == Some(DRAINING) {
                self.set_traffic(name, identity, ENABLED).await?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identity(replica: u32, traffic: Option<&str>) -> PodIdentity {
        let mut labels =
            BTreeMap::from([("clickhouse.com/replica-id".into(), replica.to_string())]);
        if let Some(value) = traffic {
            labels.insert(TRAFFIC_LABEL.into(), value.into());
        }
        PodIdentity {
            uid: Some("uid-1".into()),
            ip: "10.0.0.1".into(),
            started_at: 1,
            labels,
        }
    }

    #[test]
    fn only_the_highest_replicas_retire_and_every_survivor_must_serve() {
        let mut target = MetricTarget {
            namespace: "lab".into(),
            pods: BTreeMap::from([
                ("a".into(), identity(0, Some(ENABLED))),
                ("b".into(), identity(1, None)),
                ("c".into(), identity(2, Some(ENABLED))),
            ]),
        };
        let (retired, idle) = retiring(&target, 2).unwrap();
        assert_eq!(retired.pods.keys().collect::<Vec<_>>(), ["c"]);
        assert_eq!(idle, ["b"]);
        target.pods.insert("b".into(), identity(1, Some(ENABLED)));
        assert!(retiring(&target, 2).unwrap().1.is_empty());
    }

    #[test]
    fn label_patch_is_bound_to_one_pod_instance() {
        assert_eq!(
            label_patch(&identity(0, None), DRAINING),
            json!({"metadata": {"uid": "uid-1", "labels": {TRAFFIC_LABEL: "draining"}}})
        );
    }

    /// Read-only. Needs a kubeconfig, WATCH_NAMESPACE and a cluster named analytics.
    #[tokio::test]
    #[ignore = "requires a live ClickHouse cluster and Prometheus"]
    async fn live_cluster_has_evidence_for_admission_and_draining() {
        let adapter = ClickHouseAdapter::new(
            KubernetesClient::try_default().await.unwrap(),
            std::env::var("WATCH_NAMESPACE").unwrap(),
            "analytics",
            ClickHouseMetrics::new(crate::prometheus::Prometheus::from_env().unwrap(), 60),
            ActuationMode::DryRun,
            false,
        );
        let target = adapter.observe().await.unwrap().metric_target;
        let pods = target.pods.keys().map(String::as_str).collect::<Vec<_>>();
        for (pod, result) in adapter.metrics.serving_checks(&target, &pods).await {
            println!("{pod}: {result:?}");
            result.unwrap();
        }
        let since = Utc::now() - chrono::Duration::seconds(60);
        let busy = adapter
            .metrics
            .drain_blockers(&target, since)
            .await
            .unwrap();
        println!("busy: {busy:?}");
        // Load is allowed, missing evidence is not.
        assert!(
            busy.iter()
                .all(|b| b.contains("queries running") || b.contains("not yet sent"))
        );
    }
}
