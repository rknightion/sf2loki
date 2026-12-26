---
kind: guide
reader: operator
---

# High Availability

sf2loki runs **standalone by default**: a single instance is always the leader and
streams continuously (`coordinate.type: noop`). For hands-off failover, run two
replicas in an **active-passive** pair - the leader ingests, and the standby takes over
if the leader dies. In-flight work can overlap during handover; see [Fencing](#fencing).

## Why single-instance, and why active-passive rather than scale-out

The Salesforce Pub/Sub API has no consumer-group semantics: two subscribers on the
same topic each get delivered every event independently, so a second *active* replica
doesn't share load, it **double-delivers**. sf2loki cannot horizontally scale by simply
running more replicas — HA here means one hot spare, not more throughput. Run exactly
one active replica at a time (a stop-then-start rollout, never overlapping) unless a
coordinator is arbitrating leadership between two replicas for you.

## Coordinators

Choose the coordinator in `coordinate.type` to match the platform. Sources and sinks
use the same pipeline with every coordinator.

### `noop` — single instance (default)

Always leader. No lease, no shared storage, no failover. This is what you get if
`coordinate` is unset.

### `file_lease` — shared-file lease

A small JSON document — `{holder, expires_at, epoch}` — on storage shared by both
replicas (NFS/EFS/a shared volume). The leader renews `expires_at` every
`renew_interval`; the standby polls the lease and takes over once it's gone stale.

```yaml
coordinate:
  type: file_lease
  file_lease:
    path: /var/lib/sf2loki/leader.lease   # on shared storage, same for both replicas
    ttl: 30s              # failover time: standby takes over this long after renewals stop
    renew_interval: 10s   # must be < ttl/2, so one missed renewal never costs leadership
    holder_id: ""         # blank -> hostname-pid; set explicitly if hostnames aren't unique
```

- Expiry is **wall-clock**, compared across hosts — replicas must be NTP-synced, and
  `ttl` needs headroom above worst-case clock skew.
- Deliberately not `flock` (unreliable over NFS, doesn't survive a holder that dies
  without releasing). Takeover uses an atomic tmp-then-rename write plus a brief
  pause-and-re-read after a contested rename, so two standbys racing an expired lease
  never both win.
- With `state.store: file`, the lease and the shared checkpoint file both carry the
  fence epoch. See [Fencing](#fencing) below.

### `k8s_lease` — Kubernetes `coordination.k8s.io/v1` Lease

No shared volume is needed for the Lease itself. If you run from a source checkout, install the
`k8s` extra with `uv sync --locked --extra k8s`.

```yaml
coordinate:
  type: k8s_lease
  k8s_lease:
    namespace: sf2loki        # namespace holding the Lease (default: default)
    name: sf2loki-leader      # Lease object name, shared by all replicas
    identity: ""              # blank -> pod name ($HOSTNAME); set if pod names aren't unique
    lease_duration: 30s       # failover time: standby takes over this long after renewals stop
    renew_interval: 10s       # must be < lease_duration/2
    # kubeconfig: ~/.kube/config   # omit for in-cluster config; set for out-of-cluster dev
```

The Lease and ConfigMap checkpoint clients use their own `kubeconfig` settings, including
in `doctor`. Setting one does not configure the other: if you omit either setting, that
client uses in-cluster configuration. Check that every replica points to the same Lease
and checkpoint objects.

- Optimistic concurrency uses the Lease's `resourceVersion`: a lost update returns HTTP
  409, so no extra read is needed to decide who won. Before starting the pipeline,
  sf2loki checks that the write response confirms its holder and epoch.
- **No NTP concern.** Staleness is judged by each replica's own **observedTime**
  (the same pattern as client-go's `leaderelection`): a replica tracks, on its own
  monotonic clock, how long it's been since it last saw the Lease's `resourceVersion`
  change, and only takes over once `lease_duration` has elapsed on *that* clock. The
  leader's `renewTime` (wall-clock) is written for observability/`kubectl describe` but
  never read back for staleness math, so cross-host clock skew can't cause a premature
  or delayed takeover.
- The leader times its own lease the same way, from just before its last confirmed write.
  If the Kubernetes API is unreachable or hangs, it stops leading after `renew_interval`
  plus half of `lease_duration` (25s with the values above). That is before a standby can
  take over, and leaves time to retry one failed renewal. Hosts must still have comparable
  elapsed clock rates.
- The pod's ServiceAccount needs `get`/`update` (scoped to `ha.leaseName`) and `create`
  on `leases` in the coordinator's namespace - see [Kubernetes](kubernetes.md#high-availability)
  for the Helm chart HA configuration and RBAC rules.
  Without a separate `kubeconfig`, the coordinator also needs the mounted Kubernetes API
  token. Helm enables that mount for `k8s_lease` by default. Do not set
  `serviceAccount.automount: false` for an in-cluster Lease client.
- `doctor` reads the configured Lease and dry-runs both create and update permissions without
  persisting changes. It fails if `update` is denied, and warns when the Lease exists but
  `create` is denied. With file checkpoints, `doctor` does not test `create` and fails when
  the Lease is missing because sf2loki refuses to create it.

### `s3_lease` - S3 object lease

Use this for stateless platforms such as ECS Fargate. If you run from a source checkout, install
the `s3` extra with `uv sync --locked --extra s3`.
The runtime uses AWS's credential chain. Give it `s3:GetObject` and `s3:PutObject`
on the lease key. It also needs `s3:ListBucket` on the bucket to tell a missing key
from access denied. The runtime does not need `s3:DeleteObject` on the lease.

First creation uses `If-None-Match: *`; renewal and takeover use `If-Match` with
exactly the lease ETag. A compatible endpoint must enforce both conditions and
provide strongly consistent reads. Run `doctor` before using a custom endpoint.
S3 compatibility alone does not guarantee these semantics; this project does not
claim support for any particular alternative provider.

### `gcs_lease` - Google Cloud Storage object lease

Use this for stateless platforms with GCS. If you run from a source checkout, install the `gcs`
extra with `uv sync --locked --extra gcs`.
The runtime uses Application Default Credentials unless you provide a key file.
First creation uses `ifGenerationMatch=0`; updates use the exact generation.
Give the runtime `storage.objects.get` and `storage.objects.create` on the lease.
[GCS also requires `storage.objects.delete` to replace an object](https://cloud.google.com/storage/docs/access-control/iam-permissions),
even though the coordinator never issues a delete. Scope these grants to the lease
and manage checkpoint and probe permissions separately.

### Operating an object lease

- All replicas must point at the same private, strongly consistent lease object.
  Keep it separate from the checkpoint and backfill objects, including when
  endpoints or bucket names are aliases. Do not delete, restore, edit or expire the
  lease while replicas are running. Retention policies must allow overwrites.
- A standby must see the same ETag or generation for the incumbent's `ttl` on its
  own elapsed clock. It ignores the diagnostic `expires_at` timestamp, so wall-clock
  offsets do not affect takeover. Hosts must still have comparable elapsed clock
  rates; the leader gives up one renewal interval before its advertised TTL as a
  margin. Do not suspend replicas on platforms whose elapsed clock stops during
  suspension. Polling and provider outages can extend failover beyond the TTL.
- A rejected or unconfirmed renewal ends local leadership. Even if an unacknowledged
  write actually landed, the replica must win a new claim before doing more work.
  A transient read error is not proof that the lease is absent. Access denied is
  fatal rather than an invitation to keep retrying with the same permissions.
- The `doctor` coordinator row creates a separate random object under
  `sf2loki/doctor/leases/` in the lease bucket. It checks create-only, reads back the
  version, updates it and verifies that a stale version is rejected. The probe
  identity needs read, write and conditional-delete access to this prefix only for
  this check. Keep the prefix for doctor use, not leases or checkpoints. Use a short
  lifecycle on the probe prefix to clean up after crashes or lost acknowledgements,
  including older versions in versioned buckets. Never apply that rule to the lease.

## Shared state, regardless of coordinator

Both replicas run the same config, and **the checkpoint state store must also be
shared** so the standby resumes exactly where the leader left off:

- `file_lease` — mount the same NFS/EFS export (or shared volume) on both hosts and use
  `state.store: file` pointed at it. The filesystem must meet the
  [file checkpoint locking requirements](state.md#backend-behavior).
- `k8s_lease` - prefer `state.store: configmap` (pure Kubernetes, 900 KiB cap, batched writes)
  or `s3`, `gcs` or `azure` (unbounded external object storage), none of which need a shared
  volume. With `state.store: file`, all replicas must mount the same writable checkpoint file and
  meet the [file checkpoint locking requirements](state.md#backend-behavior). A
  pod-local volume such as `emptyDir` does not work for failover. `sf2loki doctor`
  names this pairing but cannot verify that replicas share the mount.
- `s3_lease` or `gcs_lease` - use shared `state.store: s3` or `gcs`, with the same
  checkpoint object on every replica and a different object for the lease. No
  mounted volume or Kubernetes API is required. See the
  [Fargate config example](https://github.com/rknightion/sf2loki/blob/main/README.md#stateless-ha-object-lease).

See [State & Checkpoints](state.md) for backend detail and
[migration steps](state.md#migrating-state-backends) when moving to a shared store.
Do not repair checkpoints while a leader or standby is running. Follow the
[HA checkpoint repair runbook](state.md#repairing-checkpoints-in-an-ha-pair) to take
all replicas offline before using `sf2loki state`.

## Fencing

The state store checks local leadership before admitting a new commit and raises
`StateFenceError` if the local lease is no longer valid. With file checkpoints, the
file and Kubernetes coordinators also record an election epoch. The file store
rejects an epoch older than the one already committed. Kubernetes stores the lease
side of this counter in `spec.leaseTransitions`.

For object leases and ConfigMap checkpoints, the lease and checkpoint are
separate objects; changing the lease does not change the checkpoint's version.
An old leader's checkpoint write admitted before takeover cannot overwrite a
checkpoint whose ETag, generation, or `resourceVersion` has since changed. If that version is still
unchanged, the admitted write can succeed even after takeover. The batch was
already pushed before checkpoint admission. An in-flight or draining Loki push can
also finish during takeover. These operations do not check the lease atomically.
This is **at-least-once**, not exactly-once: allow for overlapping work and replay
around a takeover. The checkpoint precondition limits which in-flight writes can
land; it is not a time or event-count bound on duplicates.

A locally fenced commit moves the replica to standby without exiting. The leader
gauge drops to `0` and `/readyz` reports `503 standby`, even if the coordinator has
not yet seen the loss. `/healthz` stays live. Work resumes from fresh checkpoints only when the
coordinator confirms a new acquisition.

### Recovering a file lease or fence epoch

A `stale leader (epoch N) rejected` error on the only running replica can mean the
lease file was lost or corrupted while the checkpoint file kept a higher epoch.
On acquisition, the coordinator reads the persisted checkpoint epoch and takes one
more than the larger of that epoch and the lease's epoch. It logs a warning when
the checkpoint epoch is ahead. A missing or corrupt lease alone does not require
editing checkpoint state. Do not remove or replace a lease while replicas are running.

If the checkpoint epoch cannot be read, the replica fails before claiming the lease
or sending logs. Check the state file path and permissions first. If the file is
valid JSON and only its epoch is damaged, stop **all** replicas using that state file
and back it up. Replace `N` with a verified non-negative integer from a trusted
record of the last committed epoch:

```bash
sf2loki --config config.yaml state set __fence_epoch__ N --force
```

`--force` does not check that the replicas are stopped. Do not guess a value or reset
the epoch to zero. If the full checkpoint document is corrupt, restore it from a
known-good backup instead; this command cannot repair invalid JSON.

### Kubernetes Lease recovery with file checkpoints

Stop all replicas before upgrading this pairing from a version that does not
write `leaseTransitions`, or before repairing the Lease or state file. Do not use
one Lease for different deployments or let another controller write it.

For a **new** deployment, provision an unheld Lease (`coordination.k8s.io/v1`) in
advance, with the configured name and namespace and `spec.leaseTransitions: 0`.
Leave the holder and renewal time unset. sf2loki refuses to create a missing Lease
when using file checkpoints: even an empty state file cannot prove that no one
acquired the old Lease before it disappeared.

For an **existing** deployment, back up the checkpoint document and Lease. Preserve
`__fence_epoch__` in the checkpoint file. If the Lease is missing or its counter is
behind that epoch, restore the Lease or have an administrator seed an unheld Lease
with a verified counter at least as high as the durable checkpoint epoch and the last
known Lease epoch. If the state document cannot be read, restore its access or
restore a verified backup before starting replicas. Do not delete the fence key or
reset the counter to zero to unblock startup. See the
[HA checkpoint repair runbook](state.md#repairing-checkpoints-in-an-ha-pair).

## Observability

`sf2loki_leader` is `1` on the active leader (and on any standalone instance), `0` on
the standby - `sum(sf2loki_leader)` across replicas should always be exactly `1`; a
sustained `0` (leaderless gap) or `2` (split-brain) means the coordinator has failed to
converge. See [Metrics](../observability/metrics.md) for the metric and
[Alerts](../observability/alerts.md#alert-rules) for the shipped `sf2loki-leader-anomaly`
alert rule that fires when the leader count diverges from `1` or goes missing.

!!! warning "`/readyz` on the standby is `503` forever, by design"
    That's correct for a load balancer / target-group check (routes traffic only to the
    leader) but it is **never** safe as a liveness/instance-restart check on an HA
    replica — a restart-on-`/readyz`-failure policy restart-loops the standby forever
    and defeats failover. See [Deployment](index.md#health-endpoints) and
    [Kubernetes](kubernetes.md#the-two-sharp-edges) for the concrete
    readiness-vs-liveness split on each platform.

## See also

- [Kubernetes](kubernetes.md) - Helm chart HA configuration for `k8s_lease`.
- [State & Checkpoints](state.md) — checkpoint backends and inspection/repair.
- [Configuration reference](../config-reference.md) — `CoordinateConfig` /
  provider-specific field details.
- [Architecture](../architecture.md) — the `Coordinator` seam in the broader design.
