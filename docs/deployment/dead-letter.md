---
kind: guide
reader: operator
---

# Recover dropped Loki entries

A permanent Loki rejection can advance a source checkpoint. Dead-letter capture keeps the rejected
log rows for recovery without rewinding that checkpoint. It is off by default. Enable
[`sink.loki.dead_letter`](../config-reference.md#deadletterconfig) on a persistent local POSIX volume
with room for the spool. In a container, give its runtime user access to the parent directory. The
connector creates the spool directory on first use with mode `0700` and files with mode `0600`.
If you pre-create it, give that same user ownership and keep the permissions private. `doctor`
checks the path and destinations without creating a spool or writing a spool probe.

```yaml
sink:
  loki:
    dead_letter:
      enabled: true
```

Capture applies to permanent drops in the daemon and in backfill. Intentional budget drops are
not captured unless you set `include_budget_drops: true`. Capture errors are reported but do not
prevent the usual drop and checkpoint advance. Segments rotate at the configured file size; capture
prunes the oldest segments to enforce the byte and age limits. The limits include retired files.

!!! warning "Handle the spool like the logs"
    The spool holds shaped event content, labels, metadata and source cursors. It also records the
    exact Loki push URL and configured tenant ID. Keep the directory, any copies and any backups
    private. Do not put secrets anywhere in the push URL. URLs with userinfo, a query or a fragment
    are not supported for capture and replay; configure Loki authentication separately.

## Replay a segment

1. Use the drop reason and the [drop and capture counters](../observability/metrics.md#instruments)
   to find the gap. List the spool, and inspect suspect segments locally. The list prints only file
   names and sizes. The `truncated` field means capture kept the line capped by the sink, not the
   original line.
2. Fix the receiver-side rejection first. Loki can still reject an old timestamp or a line that
   exceeds its limit. Replay keeps the recorded timestamp, labels, line and metadata. It does not
   re-run transformations, cap lines or apply the daemon's egress governor.
3. Use the deployment config for the spool and dry-run the selected pending files. Run replay under
   the spool owner account. Prefer a quiet capture window and replay only one selection at a time.
   While replay holds a file, capture cannot append to or prune it. A spool held at its byte limit
   by replay can fail to capture new drops.

   ```sh
   sf2loki deadletter list --config config.yaml
   sf2loki deadletter replay --config config.yaml --dry-run
   sf2loki deadletter replay SEGMENT --config config.yaml
   ```

   Omit `SEGMENT` to select all pending files. Replay validates the whole selection before sending
   anything. Each record must match the current Loki push URL and `tenant_id` for its route exactly.
   For multi-org deployments, replay uses the recorded org label to select the current route. It
   uses only credentials from the current config, including Basic auth, so you can rotate a token
   without changing the destination. The URL and tenant check does not verify a token's scope or
   protect against tampering by someone who can write to the spool.
4. Check the counts and verify the expected rows in Loki. If all rows are acknowledged with HTTP
   204, the segment becomes `.ndjson.replayed`. A permanent rejection makes it `.ndjson.failed`;
   this keeps the complete segment for investigation, including rows in it that Loki accepted.
   Replay does not pick up retired files. If Loki does not acknowledge a request, or replay stops
   before marking the segment, it stays pending. Some rows may already be in Loki. Verify what
   arrived before retrying to avoid duplicate delivery. Replay never reads or changes checkpoints.
