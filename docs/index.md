---
title: sf2loki
description: Streams Salesforce Event Monitoring data (Pub/Sub, SOQL-polled objects, EventLogFile, ApexLog) into Grafana Loki — cardinality-disciplined, HA-capable.
image: assets/social-card.png
---

# sf2loki

`sf2loki` is a long-running Python/asyncio service that ships Salesforce **Real-Time Event
Monitoring** (RTEM) data into Grafana Loki. It pulls from four source types — Pub/Sub streaming
(gRPC + Avro), SOQL-polled objects, EventLogFile CSV exports, and ApexLog debug logs — behind one
async-iterator seam, and pushes the result to Loki (or any Loki-compatible endpoint) as
protobuf+snappy, structured-metadata-carrying log lines.

The load-bearing design decisions are what keep it running unattended: a fixed allowlist for
static Loki stream labels, with [opt-in structured metadata](sources/index.md#label-cardinality-discipline)
for high-cardinality fields; an **either/or-per-category** rule that ingests each event category
from exactly one source so the same activity can't double-count; and an active-passive **HA**
model (file, Kubernetes, S3 or GCS lease) because the Pub/Sub API has no consumer-group semantics,
so a crashed leader fails over without a second instance double-delivering events.

## Quickstart

sf2loki ships as a container image and as a source checkout. It is not published
to PyPI, so there is no `pip`, `pipx` or `uvx` route.

```sh
docker pull ghcr.io/rknightion/sf2loki:latest
docker run --rm ghcr.io/rknightion/sf2loki:latest --version
```

You need a `config.yaml` before anything else will validate. `--check` verifies
config and wiring with no network calls; `doctor` does a live preflight of auth,
entitlements and the Loki write path:

```sh
docker run --rm -v "$(pwd)/config.yaml:/etc/sf2loki/config.yaml:ro" \
  ghcr.io/rknightion/sf2loki:latest --check --config /etc/sf2loki/config.yaml
```

## Features

- **Four pluggable sources** — Pub/Sub streaming for RTEM channels and your own custom platform
  events / Change Data Capture, SOQL polling of stored objects (`LoginHistory`, big objects,
  custom objects), EventLogFile CSV ingestion, and an opt-in ApexLog source for Apex debug logs.
- **Multi-org ingestion** - one process, an `orgs:` list of Salesforce connections with shared
  or per-org Loki destinations and credentials; each org gets its own `org` stream label and API
  limits, and one org's outage doesn't stop the others.
- **S3, GCS and Azure Blob checkpoint stores** - for stateless deployments (Fargate, Cloud Run,
  AKS, ECS with ephemeral storage) that can't mount a persistent volume, with compare-and-swap
  commits so two instances can't silently clobber each other's checkpoints.
- **[Active-passive HA](deployment/high-availability.md)** - a shared file, Kubernetes,
  S3 or GCS lease elects the leader. Delivery remains at-least-once during takeover.
- **Dead-letter capture and S3 Object Lock archive** - capture permanently dropped Loki entries
  to a local spool for offline [replay](deployment/dead-letter.md), and optionally archive daemon
  events to immutable [S3 Object Lock](deployment/s3-archive.md) storage.
- **OTLP self-metrics, stage traces and `/statusz`** - connector health, Salesforce org limits
  and opt-in [stage traces](observability/traces.md) push via OTLP/HTTP, alongside local
  `/healthz`, `/readyz` and `/statusz` endpoints.
- **PII redaction and sampling** — declarative hash/mask/drop-field/drop-row/regex transforms plus
  deterministic per-type sampling, all opt-in.
- **Cost controls** — sink rate caps and a daily byte budget with a lossless pause mode, so a
  runaway event category can't blow through your Loki bill unattended.

## Where to next?

| | |
|---|---|
| [Getting Started](getting-started.md) | Zero to first log lines in Loki |
| [Installation](installation.md) | Docker, docker-compose, uv source checkout |
| [Configuration](configuration/index.md) | Every config key, default, and env var |
| [Architecture](architecture.md) | Sources, sinks, checkpointing, HA |
| [Sources](sources/index.md) | Pub/Sub, SOQL-polled objects, EventLogFile, ApexLog |
