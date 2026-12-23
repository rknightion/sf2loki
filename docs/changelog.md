# Changelog

Releases are cut automatically by [release-please](https://github.com/googleapis/release-please)
from [Conventional Commits](https://www.conventionalcommits.org/) on `main`. See the
[GitHub Releases page](https://github.com/rknightion/sf2loki/releases) for tagged releases and
automatic release candidates (`vX.Y.Z-rc.N`), or
[`CHANGELOG.md`](https://github.com/rknightion/sf2loki/blob/main/CHANGELOG.md) in the repository
for the stable release history in one file. See
[Release Process](https://github.com/rknightion/sf2loki/blob/main/development/release-process.md) for how a commit becomes a release.

## Upgrading to 2.0.0

Review every breaking change below before upgrading a `1.x` deployment to `2.0.0`:

### Deployment and Helm

- **Compose hardened defaults:** `docker-compose.yml` now sets `read_only: true`,
  `cap_drop: [ALL]`, `no-new-privileges:true`, root-owned `/app`, and a `/tmp` `tmpfs`
  for EventLogFile spools over 8 MiB. Move any custom writable paths to `/var/lib/sf2loki`
  or `/tmp` and size container memory for `/tmp` spools. See
  [Docker / docker-compose](deployment/index.md#docker-docker-compose).
- **Helm API token mount disabled by default:** single-instance pods no longer mount the
  Kubernetes API token. Set `serviceAccount.automount: true` if a sidecar or custom
  integration depends on it. See [Kubernetes upgrades](deployment/kubernetes.md#upgrades-uninstall).
- **Helm dedicated ServiceAccount for HA:** `ha.enabled: true` refuses to render against
  the shared `default` ServiceAccount. Keep `serviceAccount.create: true` or set a
  dedicated `serviceAccount.name`.
- **Helm security-context render guard:** overriding `securityContext.privileged: true`,
  `securityContext.allowPrivilegeEscalation: true`, `podSecurityContext.runAsNonRoot: false`,
  or `podSecurityContext.runAsUser: 0` fails the render unless
  `unsafeAllowPrivilegedSecurityContext: true` is also set.

### Configuration and authentication

- **Minimum `salesforce.token_ttl` is `2m`:** overrides below `2m` (in YAML or
  `SF2LOKI_SALESFORCE__TOKEN_TTL`) now fail config validation.
- **Per-org identity labels in multi-org mode:** `sink.loki.labels` rejects `org`,
  `environment` and `sf_org_id` when `orgs:` is configured, because each org supplies
  its own identity labels.
- **Overlapping discovery wildcards rejected:** configuring wildcards across sources that
  can discover the same category (for example Pub/Sub and EventLogFile `*` without
  excluding overlap) fails startup unless `sources.allow_overlap: true` is set. See
  [Sources](sources/index.md).

### Sources and shaping

- **Bounded EventLogFile promoted labels:** opt-in promoted EventLogFile label values are
  capped per label by `sources.label_value_limit` (default `100`), with overflow bucketed
  into `__other__`. See [EventLogFile](sources/eventlogfile.md).
- **SOQL visibility lag for Big Objects:** `sources.eventlog_objects.objects[].settle_window`
  defaults to `5m` for `big_object: true` objects so newly written rows have time to become
  visible before the watermark advances. See [SOQL-Polled Objects](sources/eventlog-objects.md).

### State and High Availability

- **Kubernetes Lease epoch fencing with file checkpoints:** pairing `coordinate.type: k8s_lease`
  with `state.store: file` now requires a pre-provisioned Lease carrying `spec.leaseTransitions`
  at or above the checkpoint's `__fence_epoch__`. Stop all replicas before upgrading this pairing;
  see [Kubernetes Lease recovery with file checkpoints](deployment/high-availability.md#kubernetes-lease-recovery-with-file-checkpoints).
- **`sf2loki state` refuses HA configs by default:** all `state` subcommands refuse to run
  when an HA coordinator is configured unless `--force` is passed after stopping every replica.
  See [Repairing checkpoints in an HA pair](deployment/state.md#repairing-checkpoints-in-an-ha-pair).

### Observability and alerts

- **`sf2loki_loki_entries_dropped` labels:** update any PromQL that assumed only `reason`.
  See [Metrics](observability/metrics.md#instruments) for the current labels and
  [the migration note](observability/metrics.md#upgrading-from-earlier-names) for the rename.
- **Realtime vs bulk ingest lag split:** the ingest-lag alert is split into
  `sf2loki-ingest-lag-high` (realtime) and `sf2loki-ingest-lag-high-bulk` (EventLogFile).
- **EventLogFile delivery-lag recording rules:** the 5-minute EventLogFile recording rules
  were widened to 12-hour windows (`:count12h`) to cover delayed hourly/daily delivery. Re-push
  the shipped [alert and recording rules](observability/alerts.md) when upgrading.
