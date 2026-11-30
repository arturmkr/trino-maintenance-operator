# Protect a Trino Application with Argo CD

1. Install the operator and its two CRDs. Register backends and their groups in Gateway, not in Kubernetes.
2. Register `health.lua` in Argo CD **before** enabling hooks. Without it Argo can consider an
   unrecognized hook successful on creation. Merge this key into the existing `argocd-cm`:

   ```yaml
   data:
     resource.customizations.health.trino.example.io_TrinoMaintenance: |
       # Paste the contents of health.lua here (Lua, not YAML).
   ```

3. Copy the **whole** `trino-chart/templates/` directory, including `_maintenance.tpl`, into your
   existing Trino chart and merge `trino-chart/values.yaml`. Set `maintenance.coordinator.url` to the
   registered Gateway `proxyTo` address. The cluster name
   comes from `trino.commonLabels["trino-cluster"]`, falling back to the Helm release name.
4. **Register without upgrading**: sync once with `maintenance.enabled: true` and
   `maintenance.hooksEnabled: false` (default). Confirm `kubectl get trinoclusters -A` and the live
   coordinator URL in Gateway. This is separate from a workload upgrade. A missing registration during protected sync
   is a hard failure, never an implicit first install. If the backend is already registered, skip
   the registration-only sync.
5. Set `maintenance.hooksEnabled: true` before upgrading. Use **full syncs only**; a resource-selective
   sync does not execute hooks. Do not skip a failed hook as a shortcut; use the handover below
   if automated protection is unavailable.

`PreSync/<cluster>-drain` stays Progressing until `Drained`; `PostSync/<cluster>-resume` stays
Progressing until `Completed`. `Failed` is Degraded. Neither the operator nor the chart restarts a
workload on its own. Use `BeforeHookCreation` (not `HookSucceeded`): Resume verifies the live Drain's
UID and status. Keep both hook names stable, one Application per backend. No revision parameter,
time comparison or special Argo privileges for the operator are required. Multiple full syncs can
start together; the first to acquire the Gateway lock proceeds, regardless of routing groups.

To verify a deployment, check **Last Sync** on each workload Application in Argo CD: the expected
revision, `Succeeded` and `Healthy`. A merged PR alone does not mean the pods rolled or traffic resumed.
For a restart without a version change, change a pod-template annotation on the coordinator and workers
in Git, then run the same full sync.

**Broken rollout:** no successful Sync means no PostSync. The backend stays OFF and peers wait. Fix
and re-sync the same Application; if Argo is still waiting on the old broken rollout, terminate that
sync first. A fresh Drain can recover using the previous proven idle checkpoint only while the same
backend is still OFF and no activation was attempted. Do not edit or delete the window ConfigMap.

```sh
helm template general-1 integrations/argocd/trino-chart -n trino --set maintenance.hooksEnabled=true
make e2e-argocd  # disposable Testcontainers K3s; no remote repo or credentials
```

## Manual handover

1. Pause auto-sync/self-heal for **all Trino Applications managed by this operator** in their source
   of truth (including the parent/ApplicationSet if applicable). Stop any in-flight sync; already
   started rollouts do not stop when auto-sync is disabled. Check workloads, existing maintenance
   requests, `ConfigMap/trino-maintenance-window` in the operator namespace and live Gateway state.
   Save the original route flags; if unknown, stop.
2. In the **operator** chart set `replicaCount: 0`. Sync that change and verify no manager pod
   remains. Leave all CRDs, `TrinoCluster` registrations, requests and locks intact.
3. In each **Trino** chart being updated keep `maintenance.enabled: true`, set
   `maintenance.hooksEnabled: false`. With auto-sync still off, one person drains **all** routes
   to one coordinator, verifies routing on every Gateway replica and checks queries have finished.
   Only then manually sync that workload. Verify readiness, restore its original route flags and
   check Gateway health before taking another coordinator. No twin means an approved outage window.
4. To hand back: keep syncs paused, stop manual writes and compare actual routes with any saved lock.
   Do **not** restart the controller with stale pending requests that could now act, or trust an idle
   checkpoint after a manual activation. If a lock remains, reconcile its saved flags with the
   restored routes and schedule the **owning Application first**, with fresh Drain/Resume hooks.
   If the original state cannot be established, stop; do not clear the lock to unblock a peer.
   Restore the fixed controller's original replica count and `maintenance.hooksEnabled: true`.
   Verify one protected full sync, then restore auto-sync.
