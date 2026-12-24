use super::{
    shards::{layout, policy},
    *,
};
use crate::{
    adapter::DrainProgress,
    crd::{DecisionAction, Strategy},
};
use std::sync::Mutex;

/// Records traffic calls. `busy` is what still runs on the retiring replicas.
struct TrafficAdapter {
    inner: FakeAdapter,
    busy: Vec<String>,
    calls: Mutex<Vec<String>>,
    admission: Result<(), &'static str>,
}

#[async_trait]
impl ScalingAdapter for TrafficAdapter {
    fn name(&self) -> &'static str {
        "traffic-fake"
    }
    async fn observe(&self) -> Result<Observation> {
        self.inner.observe().await
    }
    async fn request_scale(&self, request: &ScaleRequest) -> Result<ScaleRequestOutcome> {
        self.calls.lock().unwrap().push("scale".into());
        self.inner.request_scale(request).await
    }
    async fn admit_traffic(
        &self,
        _target: &MetricTarget,
        retiring_from: Option<u32>,
    ) -> Result<TrafficStatus> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("admit {retiring_from:?}"));
        self.admission.map_err(anyhow::Error::msg)?;
        Ok(TrafficStatus::default())
    }
    async fn drain_traffic(
        &self,
        request: &ScaleRequest,
        _target: &MetricTarget,
        since: Option<DateTime<Utc>>,
    ) -> Result<DrainProgress> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("drain to {}", request.desired_units));
        Ok(DrainProgress {
            started: true,
            blockers: if since.is_none() {
                vec!["starting".into()]
            } else {
                self.busy.clone()
            },
        })
    }
    async fn undrain_traffic(&self, _target: &MetricTarget) -> Result<()> {
        self.calls.lock().unwrap().push("undrain".into());
        Ok(())
    }
}

fn at(seconds: i64) -> DateTime<Utc> {
    now() + chrono::Duration::seconds(seconds)
}

struct Run {
    resource: DatabaseAutoscaler,
    adapter: TrafficAdapter,
}

impl Run {
    fn new(count: u32) -> Self {
        let mut resource = policy(OperationMode::Apply, Strategy::Symmetric);
        resource.spec.scale_down.enabled = true;
        resource.spec.scale_down.stabilization_window_seconds = 30;
        resource.spec.traffic_management.enabled = true;
        resource.spec.traffic_management.drain_timeout_seconds = 120;
        Self {
            resource,
            adapter: TrafficAdapter {
                inner: layout(count, &[1.], now()).0,
                busy: vec!["db-0-2: 1 queries running".into()],
                calls: Default::default(),
                admission: Ok(()),
            },
        }
    }
    /// One reconciliation with fresh metrics. Returns the scaling condition reason.
    async fn step(&mut self, seconds: i64, cpu: f64) -> String {
        let (inner, metrics) = layout(3, &[cpu, cpu], at(seconds));
        self.adapter.inner.observation = inner.observation;
        self.adapter.calls.lock().unwrap().clear();
        let status = evaluate_resource(&self.resource, &self.adapter, &metrics, at(seconds))
            .await
            .unwrap()
            .status;
        // Persist through JSON, as the API server does.
        self.resource.status =
            Some(serde_json::from_str(&serde_json::to_string(&status).unwrap()).unwrap());
        status.conditions[0].reason.clone()
    }
    /// Plan a reduction from three to two replicas and start draining.
    async fn draining() -> Self {
        let mut run = Self::new(3);
        assert_eq!(run.step(0, 30.).await, "ShardPlanHeld");
        assert_eq!(run.step(30, 30.).await, "OperationPlanned");
        assert_eq!(run.step(45, 30.).await, "DrainingReplicas");
        assert_eq!(run.calls(), ["admit Some(2)", "drain to 2"]);
        run
    }
    fn calls(&self) -> Vec<String> {
        self.adapter.calls.lock().unwrap().clone()
    }
    fn operation(&self) -> &ScalingOperation {
        self.resource
            .status
            .as_ref()
            .unwrap()
            .operation_journal
            .last()
            .unwrap()
    }
}

#[tokio::test]
async fn replicas_are_removed_only_after_they_drain() {
    let mut run = Run::draining().await;
    assert_eq!(run.step(60, 30.).await, "DrainingReplicas");
    assert_eq!(run.calls(), ["admit Some(2)", "drain to 2"]);
    assert_eq!(run.operation().phase, ScalingOperationPhase::Planned);
    let decision = run.resource.status.as_ref().unwrap().decision.clone();
    let decision = decision.unwrap();
    assert_eq!(decision.action, DecisionAction::Wait);
    assert_eq!(decision.blockers, ["DrainingReplicas"]);
    assert!(decision.message.contains("queries running"));

    run.adapter.busy.clear();
    assert_eq!(run.step(75, 30.).await, "ScaleRequestAccepted");
    assert_eq!(run.calls(), ["admit Some(2)", "drain to 2", "scale"]);
    let timeline = run.operation().timeline.clone().unwrap();
    assert_eq!(timeline.drain_started_at, Some(at(45).to_rfc3339()));
    assert_eq!(timeline.drained_at, Some(at(75).to_rfc3339()));
    assert_eq!(timeline.requested_at, Some(at(75).to_rfc3339()));
}

#[tokio::test]
async fn drain_timeout_keeps_the_replicas_and_returns_them_to_service() {
    let mut run = Run::draining().await;
    for seconds in [90, 135, 164] {
        assert_eq!(run.step(seconds, 30.).await, "DrainingReplicas");
    }
    assert_eq!(run.step(165, 30.).await, "DrainTimedOut");
    assert_eq!(run.calls(), ["admit Some(2)", "drain to 2", "undrain"]);
    assert_eq!(run.operation().phase, ScalingOperationPhase::Cancelled);
    assert_eq!(run.adapter.inner.requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn abandoned_reductions_return_replicas_to_service() {
    // Load returned while draining.
    let mut run = Run::draining().await;
    assert_eq!(run.step(60, 9000.).await, "OperationCancelled");
    assert_eq!(run.calls(), ["admit Some(2)", "undrain"]);

    // Observe never admits replicas, but it still undoes this controller's drain.
    let mut run = Run::draining().await;
    run.resource.spec.mode = OperationMode::Observe;
    assert_eq!(run.step(60, 30.).await, "OperationCancelled");
    assert_eq!(run.calls(), ["undrain"]);
}

#[tokio::test]
async fn traffic_management_is_opt_in_and_its_errors_do_not_stop_growth() {
    let mut run = Run::new(3);
    run.adapter.admission = Err("forbidden");
    run.step(0, 9000.).await;
    assert_eq!(run.step(15, 9000.).await, "ScaleRequestAccepted");
    assert_eq!(run.calls(), ["admit None", "scale"]);

    let mut run = Run::new(3);
    run.resource.spec.traffic_management.enabled = false;
    run.step(0, 30.).await;
    assert_eq!(run.step(30, 30.).await, "OperationPlanned");
    assert_eq!(run.step(45, 30.).await, "ScaleRequestAccepted");
    assert_eq!(run.calls(), ["scale"]);
}
