# Deployment & Operations

sf2loki is a long-running process - one container, one process, no worker pool. The
container image is the primary run target. Kubernetes deployments use the published
OCI Helm chart ([Kubernetes](kubernetes.md)); standalone Docker hosts use
`docker-compose.yml` below, and ECS/Fargate uses your own task definition.

## Container image

Every push to `main` publishes a multi-arch image to GHCR
(`ghcr.io/rknightion/sf2loki:main`, plus `:main-<sha>`); releases add semver tags and
`:latest`. `:latest` tracks releases, not the edge build — set `SF2LOKI_TAG=main` only
for dev/staging, since it can carry unreleased or breaking changes.

<a id="docker--docker-compose"></a>

## Docker (docker-compose)

[`docker-compose.yml`](https://github.com/rknightion/sf2loki/blob/main/docker-compose.yml)
is the baseline for a standalone deployment:

```bash
docker compose --env-file .env.dev pull
docker compose --env-file .env.dev up -d
```

It mounts three things into the container (uid `10001`, non-root):

- [`config.docker.yaml`](https://github.com/rknightion/sf2loki/blob/main/config.docker.yaml)
  at `/etc/sf2loki/config.yaml` (read-only) - no secrets, `${VAR}` interpolation only.
- `./secrets` at `/etc/sf2loki/secrets`, read-only — the Salesforce private key and Loki
  token. These files must be *readable* by uid `10001` or the service crash-loops at
  startup: `chmod 640 secrets/*` (a root-owned `chmod 0600` key is the trap).
- `./state` at `/var/lib/sf2loki` — durable checkpoint state, so a recreated container
  resumes instead of re-ingesting. Must be writable by uid `10001`:
  `mkdir -p state && chmod 770 state && chown 10001 state`.

Non-secret config values (login URL, consumer key, Loki URL/tenant) are interpolated
from an env file named exactly `.env.dev` — that's the filename the documented
`--env-file .env.dev` commands expect.

Compose mounts the container root read-only (`read_only: true`), drops all Linux
capabilities (`cap_drop: [ALL]`), and prevents processes from gaining new privileges
(`no-new-privileges:true` in `security_opt`). The image's `/app` tree belongs to root,
not to the service user. The local-build override keeps these defaults.

Compose mounts a writable `tmpfs` at `/tmp` for EventLogFile bodies that spill past
8 MiB. This keeps downloads working with a read-only root, but spilled bytes on
`tmpfs` still count against the container memory limit. Allow for all concurrent
spools, queue usage and the application itself. If spools are too large for that
budget, replace the `/tmp` tmpfs with a dedicated writable disk-backed mount owned
by UID `10001`, rather than making the root filesystem writable again.

**Upgrading to 2.0:** If you previously wrote files elsewhere in the container,
move them to `/var/lib/sf2loki` for persistent state or `/tmp` for temporary files.
Mount custom config read-only instead of editing `/app` at runtime. Existing config,
secret and state mounts keep their access modes; UID `10001` still needs to be able
to read the config and secrets and write the state.

## ECS / Fargate

The container runs on ECS the same way: mount the config and secrets the same way
(EFS or a secrets provider in place of bind mounts), and set the task definition's
`healthCheck` using Python (the `python:3.15-slim` image does not ship `curl`):

```bash
CMD-SHELL python -c "import urllib.request, sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=2).status == 200 else 1)"
```

Use `/readyz` only on a standalone (`coordinate.type: noop`) task or a target-group
check, never as a task-level `healthCheck` on an HA replica (see the warning below).

with a `startPeriod` of ~20s covering normal startup, and the container marked
`essential: true` so a fast-fail (e.g. bad Salesforce credentials) restarts the task.
Set `stopTimeout` to at least 35s (`service.shutdown_grace` default 25s + the app's own
~5s closer budget + margin) — ECS's own default (30s) is borderline.

Set `readonlyRootFilesystem: true` and `linuxParameters.capabilities.drop: ["ALL"]`
in the container definition. Keep checkpoint state writable by UID `10001`. On
ECS with EC2, use `linuxParameters.tmpfs` for `/tmp`; size it for concurrent
EventLogFile spools and let UID `10001` write to it. Fargate does not support
`linuxParameters.tmpfs`; mount a writable task-local scratch volume at `/tmp` instead.

!!! danger "Never point an ECS/Docker task-level health check at `/readyz` on an HA replica"
    `/readyz` on a standby in an active-passive pair returns `503 standby` **forever, by
    design** — see [High Availability](high-availability.md). A task-level `healthCheck`
    (which triggers ECS to kill and replace an "unhealthy" task) or a Docker
    `HEALTHCHECK` pointed at `/readyz` restart-loops the standby forever and defeats
    failover. `/readyz` is only safe as a **target-group** health check (controls
    traffic routing, not task lifecycle); for the task-level check use `/healthz`
    instead. Standalone (single-instance, `coordinate.type: noop`) deployments don't hit
    this trap — `/readyz` and `/healthz` agree once the pipeline is up.

## Health endpoints

The container exposes `:8080` with three unauthenticated endpoints (loopback-only by
default in `docker-compose.yml` - keep them on a trusted network and out of public ingress):

- **`/healthz`** - liveness. `200` whenever the process is up, even mid-startup before
  Salesforce auth resolves, and stays `200` through a Loki outage. This is what a
  restart/liveness check should target.
- **`/readyz`** - readiness. `200` only once auth has resolved and the pipeline is
  running; degrades to `503` (with a reason in the body) when Loki pushes have been
  failing continuously for longer than `service.unready_after_sink_failing` (default
  15m; `0` disables), when the daily egress byte budget is paused, or when a multi-org
  auth loop fails. Data is checkpointed and retried during that window, so a `503`
  here means "degraded, surface me", not "restart me". This is what a load-balancer /
  target-group check should target.
- **`/statusz`** - bounded JSON runtime snapshot (enabled by default; disable with
  `service.status_endpoint: false`). Reports operational counts, leadership state and
  liveness markers without credentials, URLs, org names or checkpoint values. See
  [Troubleshooting](../troubleshooting.md) and [Security](../security.md#health-endpoints).

On an active-passive HA pair the standby reports `503 standby` on `/readyz` forever
while staying `200` on `/healthz` — that's correct (it keeps traffic off the standby)
but the two endpoints must never be pointed at the same kind of check. See
[High Availability](high-availability.md) for the full model and the coordinator
options.

## Known gaps

- **No Terraform module.** ECS/Fargate task definitions and any supporting
  infrastructure (EFS, secrets provider, log groups) are yours to author.

## See also

- [Kubernetes](kubernetes.md) - OCI Helm chart install, HA and upgrades.
- [High Availability](high-availability.md) - the active-passive model and coordinators.
- [State & Checkpoints](state.md) - checkpoint backends and the `sf2loki state` CLI.
- [Recover Loki Drops](dead-letter.md) - dead-letter spool capture and replay.
- [S3 Object Lock archive](s3-archive.md) - retain daemon events beyond Loki's retention window.
- [Configuration](../configuration/index.md) and the
  [full config reference](../config-reference.md).
