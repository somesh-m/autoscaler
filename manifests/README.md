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
   data unique to retiring replicas. The checked-in lab example enables Apply
   and scale-down.
