---
title: S3 Object Lock archive
description: Keep an independent copy of redacted events beyond Loki's retention window.
kind: guide
reader: operator
---

# S3 Object Lock archive

Use `sink.archive` when you need to retain audit events beyond Loki's retention window. The
archive is opt-in and write-only from sf2loki's point of view. Loki remains the query destination.
The standalone `sf2loki backfill` command does not use the daemon archive, even if `sink.archive`
is set.

## Set up retention

Install the [`sf2loki[s3]` extra](../installation.md#from-source-uv) with
`uv sync --locked --extra s3`. The published image does not include this extra.

Use a versioned bucket with [S3 Object Lock](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock.html)
enabled. Configure the bucket and its retention policy separately; sf2loki does not turn on Object
Lock or change the bucket policy. The simplest deployment uses a **bucket-default retention rule**:
set an appropriate mode and duration on the bucket and leave `object_lock_mode: none` in sf2loki.
`none` omits per-object retention headers; it does not disable or bypass the bucket default. Without
that default, `none` leaves new objects mutable.

To request explicit retention on new objects, set `object_lock_mode: governance` or `compliance`
and a positive `retain_for`, such as `2555d`. Governance mode allows principals with bypass
permission to lift protection. Compliance mode prevents even administrators from removing a
protected version before its retention date. Confirm your policy and retention length on a test
bucket before committing to either in production. See the [configuration reference](../config-reference.md)
for the full configuration.

Use the SDK credential chain. Scope the archive writer to `s3:PutObject` on its own prefix; for
explicit retention it also needs `s3:PutObjectRetention`. Give the doctor identity permission to
check bucket reachability and read the Object Lock configuration. `sf2loki doctor` does not write a
probe and reports write permission as unverified. A healthy read-only check is not proof that the
first write will succeed. S3-compatible endpoints must support conditional `PutObject` requests
(`If-None-Match: *`) as well as the retention mode you use.

## Know what's retained

The archive contains the event **after** source shaping, transforms and redaction, but **before**
Loki truncation or rejection. It is not a copy of the raw Salesforce response. Review redaction and
set a `transform_salt` when using hash transforms: unsalted hashes of predictable values can be
reversed by guessing, and locked versions cannot be rewritten to repair that. Treat object contents
and key prefixes, which include org identifiers, as audit data and limit read and list access.

Each object contains newline-delimited JSON, gzip-compressed by default. Each record has an epoch
nanosecond `timestamp`, `labels`, `structured_metadata` and `line`. The key partitions by org,
source, event type and UTC event date. A flush writes one object per populated partition, which
keeps a mixed-org or mixed-type flush discoverable without scanning other partitions. No payload is
written for checkpoint-only entries or events discarded by the egress budget.

## Choose availability or strict retention

`on_error: retry` is the default. An unconfirmed archive write holds the lane and its checkpoints
while it retries; that batch does not go to Loki until the archive is confirmed. Use this when a
silent archive gap would be worse than delayed delivery. `on_error: drop` explicitly accepts an
archive gap: it counts the archive failure and continues to Loki. The archive has its own [failure metrics](../observability/metrics.md#instruments).
Loki readiness alone does not show that archive delivery is healthy.

Loki retries do not write the archive again. Delivery is still at least once: if the process stops
after writing the archive but before committing the checkpoint, a replay may create a distinct
retained object containing the same event. Budget for these duplicates and deduplicate at read time
if needed. A Loki rejection can also leave an event in the archive that is absent from Loki.
