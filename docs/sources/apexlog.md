---
kind: reference
reader: operator
---

# ApexLog

`sources.apexlog` is an **opt-in, developer-focused** source that streams Apex debug logs
(`ApexLog`) into Loki via the Salesforce Tooling API. It sits outside the
[one-channel-per-category model](index.md#one-category-one-source): debug logs are their own
category (`event_type=apexlog`), don't overlap Pub/Sub / stored-object / EventLogFile data, and
are excluded from the overlap guard entirely. Disabled by default.

```yaml
sources:
  apexlog:
    enabled: true
    poll_interval: 1m
    lookback: 1h
    users: ["integration@example.com"]   # LogUser.Username filter; [] = all visible
    max_body_bytes: 5242880              # skip the body download above this (5 MiB)
    sample: 1.0
```

!!! note "sf2loki does not manage TraceFlags"
    `ApexLog` rows only exist while a `TraceFlag` is active for a user, and Salesforce retains
    them for roughly 24h. TraceFlags expire by design, and auto-renewing them is a compliance
    decision sf2loki deliberately leaves to you: enable debug logging out-of-band with
    `sf apex tail log` / `sf debug`, or Setup → Debug Logs, for the same user(s) listed under
    `users`. `sf2loki doctor` prints a `traceflags` WARN row when the source is enabled but no
    active TraceFlag exists — i.e. nothing is currently generating logs.

## What lands in Loki

One entry per log. The **raw debug-log body is the log line** (truncated by
`sink.loki.batch.max_line_bytes` like any other line), and the metadata - `Id`, `StartTime`,
`LogUserId`, `Operation`, `Status`, `Request`, `Application`, `DurationMilliseconds`, `Location`,
`LogLength` - is attached as structured metadata (queryable, never a stream label; `Operation` is a URL
path and would explode label cardinality if promoted). Correlate an ApexLog entry to RTEM/ELF
events by searching the body — the `REQUEST_ID` that appears in EventLogFile rows also appears
inside the debug-log text.

## API cost

Each poll lists new logs with one or more Tooling `SELECT` calls and normally makes one body
request per log. A transport failure, HTTP 429 or HTTP 5xx can add up to two retries with a
short, jittered delay. A 401 can trigger one token refresh independently. A Salesforce
`REQUEST_LIMIT_EXCEEDED` response ends the poll immediately rather than spending more API calls.

`max_body_bytes` saves the API call for large logs. They ship as metadata only, flagged
`body_skipped="true"` (`body_skip_reason="size"`). On busy orgs, keep `poll_interval` sensible,
scope `users` tightly, and watch `sf2loki_apexlog_download_errors` and `sf2loki_apexlog_bodies_skipped`.

## When a body cannot be downloaded

If a body download still fails, a log at most `download_max_age` old is deferred along with
any logs after it. The source does not emit a skip or advance the checkpoint past that log.
The next poll starts from the saved checkpoint and tries it again. This protects recoverable
bodies, but later logs can be delayed while the first failed body is still within the age cap.
Once the log is older than the cap, the source emits its metadata with
`body_skip_reason="download_error"` and advances the checkpoint so the source cannot get stuck.

## Config keys (`ApexLogConfig`)

| Key | Default | Notes |
|---|---|---|
| `enabled` | `false` | Enable the source. |
| `poll_interval` | `1m` | How often to poll for new `ApexLog` rows. |
| `lookback` | `1h` | Initial window on first run (no checkpoint). |
| `users` | `[]` | Usernames to filter on (`LogUser.Username`); empty = every `ApexLog` visible to the integration user. |
| `max_body_bytes` | `5242880` (5 MiB) | Skip the body download above this size. |
| `download_max_age` | `2h` | Maximum log age for deferring a failed body download instead of shipping metadata only. |
| `sample` | `1.0` | Keep-fraction, deterministic by log `Id`. See [PII Redaction & Sampling](pii-and-sampling.md). |
| `transforms` | `[]` | Redaction/filter rules applied to log metadata only (the raw debug-log body is not redacted). See [PII Redaction & Sampling](pii-and-sampling.md). |

The checkpoint (`apexlog`) resumes from the last saved `(StartTime, Id)` position with a rolling
`Id` dedup window. With no saved checkpoint, a running source keeps its initial `lookback`
boundary while a body is deferred. A restart without a saved checkpoint starts a new `lookback`
window. See [SOQL-Polled Objects](eventlog-objects.md) for the general watermark mechanics.
