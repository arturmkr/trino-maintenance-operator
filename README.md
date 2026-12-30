# Trino Maintenance Operator

Drain one Trino coordinator at a time per Gateway. Two CRDs, one Go controller, and a Kubernetes
Job client in the same image. The controller has no dependency on a GitOps API. It never restarts
Pods, manages workloads, changes releases or rolls back Git. The experimental
[Argo CD Sync Jobs](integrations/argocd/README.md) use no Lua or shared Argo CD configuration.

**Release blocker:** in the v3.4.3 acceptance test Argo CD reported success before a replacement
Resume Job failed. Do not rely on these hooks for production rollouts until the regression is resolved.

```mermaid
sequenceDiagram
    participant A as Deployment system
    participant J as Job client
    participant K as Kubernetes API
    participant O as Operator
    participant T as Gateway / Trino
    A->>J: Drain Job
    J->>K: Create or observe immutable Drain
    O->>K: Reserve Gateway and save flags
    O->>T: Deactivate, observe OFF, verify idle
    O->>K: Drained
    K-->>J: Matching UID and status
    J-->>A: Job Complete
    A->>A: Roll out coordinator and workers, wait for readiness
    A->>J: Resume Job
    J->>K: Resume referencing the exact Drain UID
    O->>K: Check ownership and invalidate checkpoint
    O->>T: Restore original routes and verify health
    O->>K: Release matching window and report Completed
    K-->>J: Matching activation receipt
    J-->>A: Job Complete
```

## What makes an upgrade safe?

- **One cluster at a time, in any order.** A Drain switches off every active Gateway route to
  the target coordinator URL. It does not inspect routing groups, check other clusters or move
  traffic. If the target is the only backend for a route (for example ETL), **new submissions on
  that route can fail until Resume**. Schedule the rollout accordingly.
- **Queries**: observe **all** routes to the coordinator OFF from Gateway, then read its `/metrics`. Require zero
  `RunningQueries`, zero `QueuedQueries`, and `SubmittedQueries == CompletedQueries` on two polls.
  The last two are coordinator-wide lifetime totals, not per-user counts: a planning or finishing
  query is still outstanding. Missing, malformed or inconsistent evidence does not unblock the rollout.
  No query text, SQL polling, Prometheus server or Kubernetes replica counts are involved.
- **Ownership**: the operator creates `ConfigMap/trino-maintenance-window` in its own namespace.
  An atomic create/update reserves the whole Gateway, including across workload namespaces.
  The slot stays reserved throughout the rollout, even if the Drain Job is replaced or the
  operator restarts. A pending Resume from a previous window cannot reopen the backend. A stale
  controller status update cannot complete a replacement hook. The standard manager Lease is only
  for leader election. Never run independent managers against the same Gateway.
- **Recovery**: if the rollout fails, the Resume wave does not run. Fix the workload and sync the same
  Application. The same registered backend, still OFF, can reuse its durable, previously verified
  idle checkpoint if the broken coordinator is unreachable or returns 502/503/504. A non-idle,
  malformed or unauthorized scrape invalidates it. The controller clears the checkpoint *before* attempting activation,
  even if the write times out. No positive checkpoint means no shortcut.

### Operating contract

All new query traffic must enter via this Gateway, and the operator must be the only writer of
backend activation during maintenance. Use one deployment writer per physical cluster and full Argo syncs:
selective resource syncs skip hooks. Do not delete or edit route membership, backend identity or the lock during
a rollout. Register one `TrinoCluster` per physical coordinator; two CRs pointing to the same URL
block admission rather than risking an update of the wrong workload. All Gateway registrations for that coordinator
must use the same coordinator address (host case, default ports and trailing slashes are normalized);
different DNS names are not resolved to a shared identity. Only trusted platform/Argo
identities should be able to write the CRs. No controller can protect traffic or deployments that bypass it.

The Gateway account needs `USER` for `POST /webapp/getAllBackends` (administrative state **and**
monitor health) and `API` for `/gateway/backend/{activate,deactivate}/{name}`. Backend names containing
`/` require `ADMIN` on Gateway 22: the operator reads `/entity/GATEWAY_BACKEND` and posts the full
configuration with only `active` changed to `/entity?entityType=GATEWAY_BACKEND`. See the
[Gateway 22 implementation](https://github.com/trinodb/trino-gateway/blob/22/gateway-ha/src/main/java/io/trino/gateway/ha/resource/GatewayWebAppResource.java).
**Multi-replica Gateway:** `getAllBackends` does not prove that every serving replica has refreshed
its routing cache. Without a verified per-replica admission barrier, do not rely on this operator
alone for unattended, zero-interruption upgrades. Two idle samples are not a routing barrier.

Verify that **`<coordinator.url>/metrics`** exposes all four
`*_QueryManager_{RunningQueries,QueuedQueries,SubmittedQueries,CompletedQueries}` samples.
A sidecar exporter available only on `:5556` is not read by this version.
Resume checks `/v1/info` on the target coordinator. Trino 481/482 use
[dispatch query stats](https://github.com/trinodb/trino/blob/481/core/trino-main/src/main/java/io/trino/execution/QueryManagerStats.java).
A different Gateway API or metric schema is not silently treated as success.

## Install and register

After the first release, install a published version without cloning the repo:

```sh
helm install tmo oci://ghcr.io/arturmkr/charts/trino-maintenance-operator \
  --version "${VERSION:?Set to a published two-CRD release}" \
  --kubeconfig "${TARGET_KUBECONFIG:?Set to the intended cluster kubeconfig}" \
  -n trino-operator-system --create-namespace --set-string gateway.url=https://gateway.example.com
```

Maintainers: wait for **Lint**, **Tests** and **E2E Tests** to pass for the intended commit on
`main`. In GitHub, open **Releases > Draft a new release**, select or create `vX.Y.Z` or
`vX.Y.Z-rc.N` on that commit, then click **Publish release**. A tag or draft alone does nothing.
The release workflow checks the existing `main` push results for that exact commit; it does not
rerun tests. If CI was still running, wait for it to pass and use **Re-run failed jobs** on the
release workflow. Only then are the matching amd64/arm64 image and OCI chart published to GHCR.
No `latest` tag or cluster deployment. Use a new version for code fixes; do not move release tags.
For anonymous installs, set **both** GHCR packages to public after their first publication.

Alternatively, to install from source with your own image:

```sh
helm install tmo charts/trino-maintenance-operator -n trino-operator-system --create-namespace \
  --set image.repository=<your-registry>/trino-maintenance-operator --set image.tag=<your-tag> \
  --set gateway.url=https://gateway.example.com --set gateway.credentialsSecret.name=gateway-auth
```

Gateway URL is required. Replicas share leader election (enabled by default).
Poll/wait intervals default to 5s/15s. Kustomize defaults to anonymous HTTP. To enable authentication,
customize and enable `config/default/credentials_patch.yaml` in `config/default/kustomization.yaml`.

### Authentication and rotation

Configure credentials in the **operator** chart only, not the workload chart. Each configured Secret
must exist in the operator release namespace. Use different Secrets and service identities.
For Basic authentication, store both values in the same Secret, or set a non-sensitive
`gateway.username` for a password-only Gateway Secret. The coordinator always reads both values
from its own Secret. For example:

```yaml
gateway:
  url: https://trino-gateway.example.com
  username: admin
  credentialsSecret:
    name: trino-app-gateway-admin-password
    passwordKey: admin_password
coordinator:
  credentialsSecret:
    name: trino-maintenance-auth
```

Install into the namespace containing the Secrets, for example `-n trino -f values.yaml`.
The coordinator uses the shared account only for `GET /metrics` and `GET /v1/info`.
Unrelated keys such as `host`, `port` and `protocol` are ignored.

With just `credentialsSecret.name`, the manager reads `username` and `password` (Basic) or
`token` (Gateway Bearer only). Existing configurations need no changes. To select different keys,
set `credentialsSecret.usernameKey` and/or `passwordKey`, or `tokenKey` for Gateway Bearer.
The chart maps these keys to the standard filenames using Kubernetes `secret.items`.
With `gateway.username`, only the password is mounted. Omit `gateway.username` to use
`usernameKey` or Bearer authentication. Do not mix Basic and Bearer settings.
See the [chart examples and validation rules](charts/trino-maintenance-operator/README.md).

Empty `credentialsSecret.name` disables authentication independently for each client.
When coordinator authentication is enabled, both Gateway and the coordinator must use HTTPS.
Before each authenticated `/metrics` or `/v1/info` request, the operator reads the current
Gateway registrations and uses the matching `proxyTo` URL, even if the route is OFF. It compares
scheme, host, port and base path using the same rules as Drain. A missing registration or failed
Gateway lookup blocks the request; it is not a coordinator outage or evidence of idleness.
Adding a registered cluster needs no operator values change or restart.

For coordinator requests the operator omits the scheme's default port (`:443` for HTTPS,
`:80` for HTTP) from HTTP/1.1 `Host` and HTTP/2 `:authority`. This lets an ingress match
`example.com` even when Gateway stores `https://example.com:443`. Non-default ports and
base paths are preserved. Drain and Resume never rewrite `proxyTo`.

**Gateway registration is a trust boundary.** Anyone able to change `proxyTo` can designate
a destination for the shared credentials. Restrict registration writes, DNS and certificate
issuance to trusted administrators. A TrinoCluster alone cannot authorize a destination.
No redirects are followed. TLS verification is always enabled. For private roots, mount a CA bundle via
`extraVolumes` and `extraVolumeMounts` and set `SSL_CERT_FILE` in `extraEnv` to its path.

Never pass passwords or tokens as Helm values, flags or environment variables. The optional static
Gateway username is visible in the manager arguments. No Secret API permissions are needed by either
ServiceAccount; kubelet mounts the volumes. Jobs never receive either volume.

Update the keys of each Secret together. Use nonempty values without trailing newlines, no colon
in a Basic username, and no whitespace in a bearer token. Keep only one authentication scheme
per Secret. No `subPath`: the manager opens one kubelet `..data` generation per request, so rotations
do not require a process restart or mix Basic credentials across generations. Changes propagate
eventually and at different times on different nodes. Allow an overlap before revoking old credentials.
A missing Secret or a missing explicitly mapped key blocks Pod startup. Invalid initial data prevents
manager startup. If a required key is removed, kubelet may retain the last successful projection;
rotate by replacing values, not by deleting keys. Later read errors
or invalid data prevent the request; no cached or anonymous fallback. Correct the projection and
retry failed operations with a new request. A denied scrape is not evidence of idleness or an outage.

### Registration

```yaml
apiVersion: trino.example.io/v1alpha1
kind: TrinoCluster
metadata: {namespace: trino, name: general-1}
spec:
  coordinator:
    url: http://general-1.trino.svc:8080
```

`TrinoCluster` lives with the workload. Its coordinator URL is immutable.
The HTTP examples here are anonymous only. Authenticated registrations must match the HTTPS
addresses in the corresponding Gateway routes.

**Multiple groups:** the mapping is in the Gateway registrations, not in another CR:

```text
Gateway routingGroup   Gateway proxyTo
general                http://general-1.trino.svc:8080
adhoc                  http://general-1.trino.svc:8080
general                http://general-2.trino.svc:8080
adhoc                  http://general-2.trino.svc:8080
etl                    http://etl.trino.svc:8080
```

A Drain of `general-1` disables its `general` and `adhoc` rows, not `etl` or `general-2`.
A Drain of `etl` disables its only row. Concurrent Syncs wait for the current rollout and Resume;
an unsuccessful rollout keeps the Gateway reserved. Resume restores only previously active rows.
If the set of routes to the target changes mid-window the request
fails rather than guessing. The operator does not repoint OAuth or other routes to another coordinator.

## Operate

See [the integration guide](integrations/argocd/README.md) for bootstrap, the Job protocol, Git-driven
restarts and recovery. Jobs are not owners of their requests.

```sh
kubectl --context "${CTX:?}" get trinomaintenances -A -o wide
kubectl --context "${CTX:?}" -n trino-operator-system get configmap trino-maintenance-window -o yaml
kubectl --context "${CTX:?}" -n trino logs job/general-1-maintenance-drain
```

`Waiting` means a different Drain owns the Gateway. `Draining` and
`Resuming` show the current check in `status.message`. `Drained` permits rollout; `Completed` means
the original active routes were observed healthy and ownership released. `Failed` requires a new request (fix the
reported issue and re-sync). Never delete a lock to fix a crash-loop. If configuration was destroyed,
stop syncs and verify actual routing, coordinator and other backends before manual recovery.
If the **operator** is broken, use the [manual handover](integrations/argocd/README.md#manual-handover).

## Develop

| Command | Scope |
| --- | --- |
| `make test` | Job protocol, Go clients, decisions and deprecated Lua check, in a container with no network |
| `make helm-lint` | Render both bootstrap and protected charts in a container |
| `make test-controller` | Controller regressions, CRDs and API concurrency on a new Testcontainers K3s |
| `make e2e-argocd` | Argo CD Core v3.4.3 on K3s, three Applications, separate fake coordinator and worker Deployments, failed rollout, recovery and repeated sync |
| `make e2e-trino` | Real Gateway 22, PostgreSQL and two single-node Trino 481 servers, no Kubernetes. The production Drain service waits for a slow SQL query while a new query goes to its peer |

Only a local Linux-container Docker engine, Compose v2 and `make` are required. If the local
socket is not `/var/run/docker.sock`, pass `TEST_DOCKER_SOCKET=/absolute/path/to/docker.sock`.
There is no test shell script or host `kubectl`, Helm, Go, credentials or kubeconfig dependency.
The integration runner talks to its **own disposable Docker daemon** on loopback, not a mounted
host socket. K3s credentials come from that specific container; no existing cluster mode exists.
Make streams only the suite's allowlisted public Docker images (`test/images.env`) into the private
daemon. K3s imports its pod images from there. This reuses downloads without copying registry
credentials or requiring an inner cluster to trust a workstation's corporate TLS proxy.
If Docker or the registry is unavailable the test fails, without falling back. Privileged nested
containers are required for K3s; use a disposable CI VM, not a shared production Docker host.

PRs run lint, unit tests and chart checks. Pushes to `main` also run the controller regressions
and both acceptance suites. The two acceptance targets run **sequentially** in their own workflow;
either can still be run manually for debugging. Chart releases in
the Argo test are served by a temporary in-cluster Helm repository; no external Git writes.
The SQL test uses the [Gateway module from PR #4056](https://github.com/testcontainers/testcontainers-go/pull/4056)
pinned by commit in `go.mod`. Remove the `replace` when the module is released. These are two
complementary tests, not a claim that Argo rolled out real Trino in the same run.
