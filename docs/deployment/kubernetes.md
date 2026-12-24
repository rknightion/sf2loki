---
kind: guide
reader: operator
---

# Kubernetes

sf2loki ships a proper Helm chart at
[`deploy/helm/`](https://github.com/rknightion/sf2loki/tree/main/deploy/helm),
published as an **OCI chart** on every release. It replaces the old hand-applied
example manifests (`deploy/k8s/`, now removed) with a single install/upgrade path
that renders the ServiceAccount, Deployment, Service, PodDisruptionBudget, and
(when enabled) the HA lease RBAC and NetworkPolicy.

## Prerequisites

- Kubernetes >= 1.21 (the chart's floor is `policy/v1` PodDisruptionBudget).
- Helm 3.x or later with OCI registry support (built in since Helm 3.8).
- A Salesforce External Client App (or legacy Connected App) configured for JWT bearer
  or `client_credentials` and a Loki push endpoint - see
  [Configuration](../configuration/index.md) if you have not set these up yet.

## Quick install (single instance)

The chart is published to GHCR as an OCI artifact and cosign-signed by the
shared container-publish pipeline:

<!-- x-release-please-start-version -->
```bash
helm show values oci://ghcr.io/rknightion/charts/sf2loki --version 3.0.2
```
<!-- x-release-please-end -->

Write a `my-values.yaml` with your Salesforce/Loki config (see
[Configuration](#configuration) below), then install:

<!-- x-release-please-start-version -->
```bash
helm install sf2loki oci://ghcr.io/rknightion/charts/sf2loki \
  --version 3.0.2 \
  -n sf2loki --create-namespace \
  -f my-values.yaml
```
<!-- x-release-please-end -->

This installs a **single replica**, `coordinate.type: noop`, and
`state.store: file` on an emptyDir - fine for one instance, but the state is
lost if the pod is rescheduled onto a different node. Point `state.store` at
`configmap`, `s3`, `gcs` or `azure` even for a single-instance deployment if you want checkpoints to
survive a pod replacement; it is required for HA regardless (see below).

!!! note "Optional extras are not baked into the published image"
    `ghcr.io/rknightion/sf2loki` ships with core dependencies only. Using
    `coordinate.type: k8s_lease` or a remote state backend (`configmap`, `s3`, `gcs`, `azure`)
    requires building a small derived image with the needed extras installed and
    pointing `image.repository` / `image.tag` at it - see
    [Installation](../installation.md) and the
    [chart README](https://github.com/rknightion/sf2loki/tree/main/deploy/helm).

## Configuration

Values pass through two independent knobs:

- **`config:`** — a generated template of the full config schema (same shape
  as `config.docker.yaml`), with the Pydantic model defaults and comments
  baked in. Pick `config.salesforce` **or** `config.orgs` (exactly one — the
  values file ships both for reference) and fill in the empty required fields:
  login URL/environment, `client_id`, `username` (JWT bearer) or
  `auth_mode: client_credentials`, and the Loki `sink.loki.url` /
  `tenant_id`. `*_file` fields point at `/etc/sf2loki/secrets/…` — see
  [Secrets](#secrets) for how those files get mounted.
- **`configOverride:`** — a raw YAML string that, when non-empty, replaces the
  `config:` map entirely (still validated by the app at startup). Use this to
  supply a config you already manage elsewhere:

  <!-- x-release-please-start-version -->
  ```bash
  helm install sf2loki oci://ghcr.io/rknightion/charts/sf2loki \
    --version 3.0.2 -n sf2loki --create-namespace \
    --set-file configOverride=./config.yaml \
    -f my-values.yaml
  ```
  <!-- x-release-please-end -->

`rolloutOnConfigChange` (default `true`) adds a checksum pod annotation so a
config change rolls the pods — config is read only at startup.

## Secrets

sf2loki reads secrets from **files**, not environment variables, mounted at
`/etc/sf2loki/secrets`. Filenames must match whatever `*_file` paths your
config references (e.g. `server.key`, `loki-token`, `client-secret`). Three
ways to get them there:

1. **Chart-managed Secret** (`secrets.create: true`) — pass contents via
   `--set-file` rather than committing plaintext into a values file:

   <!-- x-release-please-start-version -->
   ```bash
   helm install sf2loki oci://ghcr.io/rknightion/charts/sf2loki \
     --version 3.0.2 -n sf2loki --create-namespace \
     --set secrets.create=true \
     --set-file secrets.data.server\.key=./server.key \
     --set-file secrets.data.loki-token=./loki-token \
     -f my-values.yaml
   ```
   <!-- x-release-please-end -->

2. **Pre-created Secret** (`secrets.existingSecret: <name>`) — you own the
   `Secret` object (e.g. synced by a GitOps controller); the chart only
   references it by name.

3. **External Secrets Operator** (`externalSecrets.enabled: true`) — the
   chart renders a `SecretStore` + `ExternalSecret` that build the mounted
   Secret from AWS Secrets Manager or GCP Secret Manager
   (`externalSecrets.provider: aws | gcp`), keyed by `externalSecrets.data`
   entries mapping a mount filename to a `remoteRef`. Requires ESO already
   installed in the cluster, and (for cloud auth) a separate
   `serviceAccount.esoName` provisioned out-of-band with the right IAM/
   workload-identity binding.

## High availability

sf2loki is **single-instance by default**. The Salesforce Pub/Sub API has no
consumer-group semantics, so two replicas both subscribing **double-deliver**
every event — the chart enforces this: `replicaCount > 1` without
`ha.enabled: true` **fails the render**.

The full active-passive recipe needs three things to agree:

```yaml
replicaCount: 2

ha:
  enabled: true
  leaseName: sf2loki-leader   # must equal config.coordinate.k8s_lease.name

config:
  coordinate:
    type: k8s_lease
    k8s_lease:
      namespace: ${POD_NAMESPACE}   # injected via the downward API — leave as-is
      name: sf2loki-leader          # must equal ha.leaseName
  state:
    store: configmap   # or s3 / gcs / azure; file is a per-pod emptyDir, INVALID for HA
    configmap:
      namespace: ${POD_NAMESPACE}
      name: sf2loki-checkpoints
      batch_interval: 750ms
```

`ha.enabled: true` additionally renders:

- **Lease and ConfigMap RBAC** - a namespace-scoped `Role`/`RoleBinding` granting `get` and
  `update` scoped by `resourceNames` to `ha.leaseName`, plus `create` on
  `coordination.k8s.io` `leases`, nothing cluster-wide. When `config.state.store: configmap` is
  set (or `ha.checkpointConfigMapName` is supplied alongside `configOverride`), the same Role also
  grants `create` plus `resourceNames`-scoped `get`/`update` on that checkpoint ConfigMap only
  (never `delete`, and the chart rejects collisions with the release's config or env ConfigMaps).
  The chart refuses to render Lease or ConfigMap RBAC against the shared `default` ServiceAccount:
  leave `serviceAccount.create: true` (default) or supply a dedicated `serviceAccount.name`.
- **Anti-affinity + topology spread** - best-effort host and zone spread so a
  single node/AZ failure can't take out both replicas.

`state.store: configmap` uses the same `sf2loki[k8s]` extra as `k8s_lease`, batches concurrent
commits over `batch_interval` to limit API/etcd churn across many orgs, and caps checkpoints at
900 KiB. Use `s3`, `gcs` or `azure` if your deployment outgrows the 900 KiB ConfigMap budget.

If you pair `k8s_lease` with a shared `state.store: file` instead of object
storage, pre-provision the unheld Lease with `spec.leaseTransitions: 0` before
startup; see [Kubernetes Lease recovery with file checkpoints](high-availability.md#kubernetes-lease-recovery-with-file-checkpoints).

See [High Availability](high-availability.md) for the coordinator model and
[State & Checkpoints](state.md) for the remote backend details.

## Hardening & NetworkPolicy

The chart ships hardened by default: it runs the container as a non-root user
with uid, gid and filesystem group `10001`, uses the `RuntimeDefault` seccomp
profile, mounts a read-only root filesystem, drops all capabilities and disallows
privilege escalation.

Override these defaults with `podSecurityContext` and `securityContext`. The chart
rejects explicit root or privilege-escalation settings covered by the
[render guard](https://github.com/rknightion/sf2loki/tree/main/deploy/helm#security-contexts)
unless you explicitly opt out. Changing `readOnlyRootFilesystem` does not remove
the need for the `/tmp` and state directory `emptyDir` mounts.

The default single-instance pod no longer mounts the Kubernetes API token. See the
[chart's ServiceAccount settings](https://github.com/rknightion/sf2loki/tree/main/deploy/helm#kubernetes-api-token)
for the Lease and raw-config defaults, the override and the distinction from cloud workload identity.

`networkPolicy.enabled` (default `false`) renders a default-deny
ingress+egress policy that permits DNS, the health port, and the sf2loki
egress set (Salesforce REST/SOAP, Pub/Sub gRPC, Loki, OTLP, the state store,
and the Kubernetes API when `ha.enabled` or `state.store: configmap`).

!!! warning "Plain NetworkPolicy can't match Salesforce/Pub/Sub by hostname"
    Standard Kubernetes `NetworkPolicy` is CIDR/label-based, not FQDN-based —
    it cannot match `*.my.salesforce.com` or `api.pubsub.salesforce.com`. The
    chart's `networkPolicy.*CIDR` values default to `0.0.0.0/0` (permissive
    placeholders); tighten them to your provider's published ranges, or use a
    CNI with FQDN-aware policy (Cilium `toFQDNs` — see
    `templates/networkpolicy.yaml` for where to add it). Note Pub/Sub egress
    is gRPC on **port 7443**, not 443. On EKS, enforcement also needs the VPC
    CNI network-policy feature (or Calico) enabled, or these rules are a no-op.

## Upgrades & uninstall

**Breaking changes in 2.0.0** (see also [Upgrading to 2.0.0](../changelog.md#upgrading-to-200)):

- **Kubernetes API token mount:** the chart no longer mounts the API token on a
  default single-instance install. Set `serviceAccount.automount: true` before
  upgrading if a sidecar or custom integration relies on the old implicit mount.
- **Dedicated ServiceAccount for HA:** `ha.enabled: true` refuses to render if
  the resolved ServiceAccount is `default`. Keep `serviceAccount.create: true`
  or provide a dedicated `serviceAccount.name`.
- **Security-context render guard:** setting `securityContext.privileged: true`,
  `securityContext.allowPrivilegeEscalation: true`, `podSecurityContext.runAsNonRoot: false`,
  or `podSecurityContext.runAsUser: 0` now fails the render unless you also set
  `unsafeAllowPrivilegedSecurityContext: true`.

<!-- x-release-please-start-version -->
```bash
helm upgrade sf2loki oci://ghcr.io/rknightion/charts/sf2loki \
  --version 3.0.2 -n sf2loki -f my-values.yaml
```
<!-- x-release-please-end -->

A config change rolls the pods via the checksum annotation
(`rolloutOnConfigChange`); `rollingUpdate.maxUnavailable: 1` keeps a healthy
standby available to take the Lease during an HA rollout.

```bash
helm uninstall sf2loki -n sf2loki
```

There is no cleanup hook: the app-created `Lease` simply expires on its own
(harmless), and a shared remote state store **persists on purpose** — delete
it manually if you want to reset the watermark and re-ingest from scratch.

## The two sharp edges

!!! danger "Never point `livenessProbe` at `/readyz`"
    The standby replica in an HA pair returns `503 standby` on `/readyz`
    **forever, by design** — it isn't becoming ready, it's supposed to stand
    by. That's exactly what a `readinessProbe` should see: it keeps traffic
    off the standby. Pointing `livenessProbe` at `/readyz` instead
    restart-loops the standby forever and defeats failover entirely. The
    chart wires this correctly via `probes.readiness` (→ `/readyz`) and
    `probes.liveness` (→ `/healthz`) — don't override one with the other.

!!! danger "`terminationGracePeriodSeconds` must cover `service.shutdown_grace` plus the app's own close budget"
    `terminationGracePeriodSeconds` defaults to `40` (25s default
    `config.service.shutdown_grace` + ~5s closer budget + margin). If you
    raise `shutdown_grace` in `config`, raise `terminationGracePeriodSeconds`
    to match, or kubelet SIGKILLs the pod mid-drain (final flush, checkpoint
    commit, store close) on every rollout or eviction.

## See also

- [High Availability](high-availability.md) — the coordinator model `ha.enabled` wires up.
- [State & Checkpoints](state.md) - the shared backend HA requires.
- [Configuration reference](../config-reference.md) — `CoordinateConfig` /
  `K8sLeaseConfig` field details.
- [Chart README](https://github.com/rknightion/sf2loki/tree/main/deploy/helm) —
  the full `values.yaml` with every knob and its default.
