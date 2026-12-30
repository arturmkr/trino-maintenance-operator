# Protect a Trino Application with Argo CD Sync Jobs

**Experimental, not production-ready.** With v3.4.3, a replacement Resume Job failed after Argo
had already reported that hook and the whole sync as successful. No retry setting fixes that
identity problem. Keep the regression test; do not use Application health alone as confirmation.

## Install and register

1. Install the [operator and its two CRDs](../../README.md#install-and-register). Register backends
   and routing groups in Gateway. Use one Application per physical coordinator, one deployment writer,
   and one manager installation per Gateway. Do not share a workload namespace across trust boundaries.
2. Copy the **whole** `trino-chart/templates/` directory, including `_maintenance.tpl`, into your
   existing Trino chart and merge `trino-chart/values.yaml`. Set `maintenance.coordinator.url` to the
   registered Gateway `proxyTo` address. The cluster name
   comes from `trino.commonLabels["trino-cluster"]`, falling back to the Helm release name
   (DNS label, at most 44 characters). Keep it stable. Set `maintenance.operatorServiceAccount.name`
   and `.namespace` to the **operator's** actual ServiceAccount for read-only access to the two Jobs.
   Set `maintenance.image.tag` to the operator image tag. Private images use `imagePullSecrets`
   in the workload namespace. `resources`, `nodeSelector`, `tolerations`, `affinity` and the security
   contexts under `maintenance` apply only to these Jobs.
   Verify the cluster supplies the `batch.kubernetes.io/controller-uid` Pod label. A missing label
   fails the Job rather than falling back to a Pod name or revision.
3. **Register without upgrading**: sync once with `maintenance.enabled: true` and
   `maintenance.hooksEnabled: false` (default). Confirm `kubectl get trinoclusters -A` and the live
   coordinator URL in Gateway. This is separate from a workload upgrade. A missing registration during protected sync
   is a hard failure, never an implicit first install. If the backend is already registered, skip
   the registration-only sync.
4. Set `maintenance.hooksEnabled: true` before upgrading. Use **full syncs only**; a resource-selective
   sync does not execute hooks. Do not skip a failed hook as a shortcut; use the handover below
   if automated protection is unavailable.

## Deployment contract

| Sync wave | Resource | Gate |
|---:|---|---|
| -30 | Dedicated client ServiceAccount, Roles and RoleBindings | Provision API access |
| -20 | TrinoCluster | Register this coordinator |
| -10 | Sync hook Job `<cluster>-maintenance-drain` | Job Complete only after Drained |
| 0 | Your existing coordinator and worker resources | Argo CD must observe healthy workloads |
| 10 | Sync hook Job `<cluster>-maintenance-resume` | Job Complete only after Completed |

Use native health checks and accurate readiness probes on **both** workloads. Place all resources
that can roll or disrupt Trino after Drain and before Resume. Do not use PreSync workload mutations,
selective sync, `ApplyOutOfSyncOnly`, hooks that skip prerequisites, or direct restart actions.
The operator cannot protect changes outside this sequence, including node evictions, consolidation
or forced Pod deletion. No Job has Helm hook annotations. Only `maintenance.integration: argocd`
is implemented; a Helm rendering fixture is not a Helm upgrade or Flux integration.

`BeforeHookCreation` recreates named hooks on full sync, even without a revision change. Do not
use `HookSucceeded` or a TTL: Resume needs the completed Drain Job as well as its durable request.
Every protected full sync can interrupt admissions even if no Pod template changed. Configure
Git review and deployment permissions accordingly. A new commit during a sync must wait for the
Application's next full operation; intermediate revisions can be coalesced. Do not run independent
pipelines against the same backend: two separate Jobs do not carry a universal deployment transaction ID.

The disposable failure-injection fixture disables automatic operation retries to isolate one
attempt. This is not an installation requirement. The operator never reads or edits Applications.
Verify the actual Job UIDs, matching CRs, activation receipt, window and live routes independently.
For a restart without a version change (for example, to reload S3 data), change an annotation on
**both** `Deployment.spec.template.metadata.annotations` through your chart's existing values in
Git, e.g. `maintenance.example.com/restart: "change-123"`. Verify the rendered Pod templates change.
Changing a Job annotation, changing only Deployment metadata, or syncing identical manifests does not
restart Trino. No interactive maintenance command or cluster-admin access is needed by the Git author.

## Job protocol and CLI

The image entrypoint remains `/manager`. With no subcommand or with `manager`, it accepts the
existing controller flags. `drain` and `resume` are internal Job commands, not workstation tools:

```sh
/manager drain --namespace trino --cluster general-1 --timeout 1800s --idle-timeout 10m
/manager resume --namespace trino --cluster general-1 --timeout 600s
```

Both require in-cluster authentication and `JOB_UID` from the Pod label
`batch.kubernetes.io/controller-uid`. A request is named `tmo-<action>-<job-uid>` (lowercase).
Pod retries reuse it; a new Job never reuses an old success. There is no Job owner reference on a CR.
Resume reads the completed Drain Job and binds `spec.drainUID` to the corresponding CR UID.
The controller checks live Job identities, fences the Resume Job that existed when Drain acquired
the window (even if its Pod had not started), and never accepts an unbound Resume for a Job window.
The client watches by name, re-reads after interruptions and checks immutable spec, UID, generation,
phase and the Resume activation receipt. Cancellation, missing configuration, failure and expiry
return nonzero. Jobs do not contact Trino or Gateway or release locks.

`maintenance.drain.timeout` defaults to 10 minutes **after observing all routes OFF**, not after
entering the queue. The first OFF observation is persisted across manager restarts. Missing metrics
or a busy coordinator never turn into success at timeout. The operation fails and keeps its window.
`drain.jobTimeoutSeconds` and `resume.jobTimeoutSeconds` bound the whole Job, including scheduling,
retries and Gateway contention. Allow for other clusters ahead of this one. A missing operator
cannot authorize rollout. Alert on failed or overdue Jobs and failed Application operations.

## RBAC and trust

The namespaced client Role allows `create/get/watch` on TrinoMaintenance and `get` on just the
named Drain Job. A second Role grants the manager `get` on the two named Jobs. No client access
to Secrets, status writes, workload mutation, lock access or CR deletion. To pre-provision these
permissions set `maintenance.rbac.create: false`; use `serviceAccount.create: false` and a dedicated
`serviceAccount.name` for an existing client identity. Never use the manager identity for the Jobs.

**Kubernetes RBAC cannot constrain `create` by `spec.clusterName`.** Treat all identities allowed
to submit maintenance requests or run Pods as a client SA in a namespace as trusted for all backends
there. Use a separate namespace per trust boundary or enforce admission policies matching the caller,
cluster, action and Job-bound fields (including denying unbound requests). Do not deploy shared
RBAC to mutually untrusted tenants. Restrict who can change TrinoCluster registrations and create Jobs.

For example, a platform team using `ValidatingAdmissionPolicy` can match the specific client
`system:serviceaccount:trino:general-1-maintenance` on **CREATE** of `trino.example.io/v1alpha1`
`trinomaintenances` and require this CEL expression with a `Deny` binding:

```cel
object.metadata.namespace == 'trino' &&
object.spec.clusterName == 'general-1' &&
has(object.spec.jobUID) &&
object.metadata.name == (object.spec.action == 'Drain' ? 'tmo-drain-' : 'tmo-resume-') + object.spec.jobUID &&
!has(object.metadata.ownerReferences) && !has(object.metadata.finalizers)
```

Cover every client identity. This is an example for an existing admission layer, **not** a policy
installed by the workload chart. It restricts writes, not visibility of namespace-wide status.

## Recovery

**Operator restart while Draining:** the same active Drain Job can continue against the saved
window if the cluster identity and routes still match. Restarting the operator does not reset
`offlineSince` or extend the Job deadline. Check the actual Job and request status after restart.
If Drain has already failed, upgrading the operator alone will not restart it.

**Broken rollout:** an unhealthy wave 0 blocks Resume. The backend stays OFF and peers wait. Fix
and re-sync the same Application; if Argo is still waiting on the old broken rollout, terminate that
sync first. A fresh Drain can recover using the previous proven idle checkpoint only while the same
backend is still OFF and no activation was attempted. Do not edit or delete the window ConfigMap.

**Failed Job:** inspect Job logs, the CR message, window and live routes before retrying. A timeout
does not cancel an already issued Gateway write or revert traffic. An interrupted Resume may have
partially restored routes. A failed or missing Job cannot start a new reconcile step. Use a fresh full
sync of the owning Application, not a standalone Resume or a retry that skips Drain. With no positive
idle checkpoint an unavailable coordinator requires repair or manual handover.

A fresh Drain Job for the same `TrinoCluster` UID takes over the existing window and keeps
the original route flags, even if all routes are now OFF. The previous Resume Job cannot
authorize activation for the new Drain. Other clusters wait until the owner's Resume releases
the window. If a waiting Job times out, start a fresh full sync for that Application as well.

**Cleanup:** requests are retained for diagnosis. With syncs paused, archive terminal CRs, match
Resume receipts to Drain UIDs, verify the window no longer references them and that no Job still
needs them, then have a trusted administrator remove only the reviewed objects with UID preconditions.
Never bulk-delete waiting, active or unrecovered requests. Job deletion is not CR cleanup.

```sh
helm template general-1 integrations/argocd/trino-chart -n trino \
  --set maintenance.enabled=true,maintenance.hooksEnabled=true --set-string maintenance.image.tag="$IMAGE_TAG"
make e2e-argocd  # disposable Testcontainers K3s; no remote repo or credentials
```

## Planned shutdown

Pause writers, finish active windows, and account for queued requests **before** stopping the manager.
Verify the lock is free, original flags restored, routes healthy and no unfinished requests remain.
Disable hooks, then set `maintenance.enabled: false` for each Application without changing workloads.
Check pruning and remove any leftover hook Jobs and bindings after verification. Scale down or uninstall
the manager last. With maintenance disabled the chart renders no maintenance resources and requires no CRDs.
Disabling templates alone neither cancels existing Jobs nor clears pending CRs: an active controller can
still process them, and a stopped controller can pick them up after restart. Never prune a registration
or remove CRDs while its window is active.

## Manual handover

1. Pause auto-sync/self-heal for **all Trino Applications managed by this operator** in their source
   of truth (including the parent/ApplicationSet if applicable). Stop any in-flight sync; already
   started rollouts do not stop when auto-sync is disabled. Check workloads, existing maintenance
   requests, `ConfigMap/trino-maintenance-window` in the operator namespace and live Gateway state.
   Save the original route flags; if unknown, stop. Account for every running hook Job and pending
   request; do not let a pending Resume race a manual change.
2. In the **operator** chart set `replicaCount: 0`. Sync that change and verify no manager pod
   remains. Stop any remaining hook Jobs, wait for in-flight writes to settle and check Gateway again.
   Leave all CRDs, `TrinoCluster` registrations, requests and locks intact.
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
