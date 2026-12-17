# Configuration

sf2loki is configured from a YAML file, environment variables, or both, and
validated against a Pydantic model at startup — an invalid or incomplete
config fails fast with a specific error rather than a runtime surprise.

For the exhaustive field-by-field listing, see the **[full reference](../config-reference.md)**
— every key, type, default, and description, generated straight from the
Pydantic model via `just gen-config`. This page maps the top-level sections
and how they fit together; it does not duplicate that table.

## Loading and precedence

- **YAML file** — passed with `--config config.yaml`. See
  [`config.example.yaml`](https://github.com/rknightion/sf2loki/blob/main/config.example.yaml)
  for a runnable, annotated example (also generated from the schema).
- **Environment variables** — prefix `SF2LOKI_`, with `__` (double
  underscore) separating nested keys. `sink.loki.url` becomes
  `SF2LOKI_SINK__LOKI__URL`.
- **Precedence**: environment overrides YAML, YAML overrides built-in
  defaults.

!!! example "Environment variable nesting"
    ```bash
    export SF2LOKI_SALESFORCE__CLIENT_ID=3MVG9...
    export SF2LOKI_SINK__LOKI__URL=https://logs-prod-006.grafana.net/loki/api/v1/push
    export SF2LOKI_SINK__LOKI__TENANT_ID=123456
    ```

Validate a config without touching the network:

```bash
sf2loki --config config.yaml --check
```

## Secrets

Any field documented as a secret (`SecretStr` in the reference) can be
supplied three ways:

- **`*_file`** — a path to a file containing the secret (e.g.
  `salesforce.private_key_file`, `sink.loki.auth_token_file`). The preferred
  path for containers/Kubernetes, where the file is a mounted secret volume.
- **`${ENV}` interpolation** — reference an environment variable inside a
  YAML string value, e.g. `client_id: ${SF_CLIENT_ID}`.
- **Inline** — set the plain (non-`_file`) key directly in YAML. Fine for
  local dev, not recommended for anything checked into version control.

!!! warning "A missing or unreadable secret is fatal at startup"
    sf2loki never starts in a half-configured state. If a `*_file` path
    doesn't exist or isn't readable by the process user, or a referenced
    `${ENV}` variable is unset, config loading fails immediately with the
    offending key named in the error — not a mysterious runtime auth failure
    later.

### Loki and OTLP URL credentials

Keep credentials out of `sink.loki.url` and `service.telemetry.endpoint`. For Loki Basic auth,
use `sink.loki.tenant_id` and `sink.loki.auth_token` or `sink.loki.auth_token_file`. For OTLP Basic
auth, use `service.telemetry.basic_auth_user` and `service.telemetry.basic_auth_token` or
`service.telemetry.basic_auth_token_file`. A non-blank inline token setting takes precedence over
its token file.

Credentials embedded in a URL can override those settings: the Loki client and the `doctor`
OTLP probe let URL credentials replace the configured `Authorization` header. The default OTLP
exporter can do the same when the URL supplies both a username and password. Startup and `doctor`
warn without showing the URL in the warning. Removing credentials from displayed URLs does not
remove them from requests, so remove them from the configuration too.

## Top-level sections

### `salesforce` / `orgs` — connection and org selection

Exactly **one** of these is set, never both:

- **`salesforce`** — single-org mode: one Salesforce connection (auth mode,
  login URL, credentials) shared by that org's sources.
- **`orgs`** — multi-org mode: each entry has its own Salesforce connection,
  source selection and [optional Loki route](#per-org-loki-routes). The pipeline,
  state store and service settings are shared. Each org gets its own `org`
  stream label and checkpoint-key prefix. See
  [Presets](presets.md) for a worked multi-org example and
  [`doctor --all-orgs`](../reference/cli.md#sf2loki-doctor) to preflight the deployment.

Salesforce-side setup (External Client App, OAuth flow, entitlements) is
covered in the
[README](https://github.com/rknightion/sf2loki/blob/main/README.md#salesforce-setup-oauth)
— operator setup, not config schema, so it isn't repeated here.

### `sources` — event source selection

Which Salesforce channels feed Loki, and how: Pub/Sub streaming, SOQL object
polling, EventLogFile ingestion, and the opt-in ApexLog debug-log source. This
is the section with the most day-to-day tuning (topics, event types, PII
transforms, sampling, cost controls). See [Sources](../sources/index.md) for
the concepts, and [Pub/Sub](../sources/pubsub.md),
[EventLogFile](../sources/eventlogfile.md), and
[event-log objects](../sources/eventlog-objects.md) for per-source detail. In
multi-org mode, `sources` moves inside each `orgs[]` entry instead of sitting
at the top level.

### `sink` — Loki delivery

`sink.loki` holds the push URL, tenant id, auth, wire encoding
(protobuf+snappy by default), batching, static labels, and the
structured-metadata field list; `sink.loki.egress` holds the opt-in rate caps
and daily byte budget, and `sink.loki.dead_letter` controls local capture of
permanently dropped entries ([Recover Loki Drops](../deployment/dead-letter.md)).
`sink.archive` configures optional immutable [S3 Object Lock archiving](../deployment/s3-archive.md).
This is where Loki's cardinality discipline is enforced - see the fixed label allowlist in
[`src/sf2loki/sinks/loki/labels.py`](https://github.com/rknightion/sf2loki/blob/main/src/sf2loki/sinks/loki/labels.py).

#### Per-org Loki routes

Set `orgs[].sink` to change only the Loki push URL, tenant or auth for that org.
For example, `sink: {tenant_id: sandbox-logs}` inside an org reuses the deployment
URL and token. An org without `sink` uses `sink.loki`. Batching, encoding, egress
limits, static labels and the checkpoint store remain shared (in multi-org mode,
`sink.loki.labels` rejects `org`, `environment` and `sf_org_id` because each org
supplies its own identity labels). If two orgs resolve
to the same destination and tenant, they intentionally share that tenant.

- The same origin means the same scheme, host and effective port. An explicit
  default port (`443` for HTTPS) does not change the origin; a different scheme
  or non-default port does. Paths can differ without changing the origin.
- On a different origin, set both `tenant_id` and an auth choice. Set either
  `auth_token_file` for a mounted token, `auth_token` for an inline token, or
  `auth_token: null` to disable Basic auth. Use `tenant_id: null` to choose no
  tenant identity. Without a token, a non-null tenant sends `X-Scope-OrgID`;
  with a token, the tenant is the Basic username instead. Omitting a field is
  not the same as setting it to null.
- In a routed deployment, Loki URLs cannot contain userinfo, and token and token
  file cannot compete. A chosen file must be readable and non-empty. A redirect
  is treated as a failed push and is never followed. The client and its cookie
  jar are separate for each org, even at identical URLs.
- A sink override does not change the telemetry destination or credentials.
  OTLP defaults still come from the deployment's `sink.loki`.

[Doctor and backfill](../reference/cli.md#sf2loki-doctor) use the selected org's
route. See the [multi-org preset](presets.md#multi-org) for an example.

### `state` - checkpoint persistence

Where per-topic replay ids and per-object watermarks are durably stored
between restarts: a local JSON file (default), a batched Kubernetes ConfigMap,
or an S3, GCS or Azure Blob Storage backend for stateless deployments. See [State](../deployment/state.md).

### `coordinate` - active-passive HA

Leadership election for running two replicas safely: `noop` (single
instance, the default), `file_lease`, `k8s_lease`, `s3_lease`, or `gcs_lease`.
See [High availability](../deployment/high-availability.md).

### `service` (+ `telemetry`) - runtime and observability

Log level/format, the health and status server (`/healthz`, `/readyz`,
`/statusz` via `service.status_endpoint`), and the shutdown grace period;
nested under it, `service.telemetry` controls OTLP metrics and opt-in
[stage traces](../observability/traces.md) (`traces_enabled`, `traces_endpoint`,
`trace_sample_ratio`). See [Metrics](../observability/metrics.md).

## Presets

[`examples/presets/`](https://github.com/rknightion/sf2loki/tree/main/examples/presets)
has ready-to-merge config fragments for common setups — multi-org, custom
object polling, Big Object polling, login history, setup audit trail, and
custom platform events / CDC. See [Presets](presets.md) for the full list.
