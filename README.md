# sf2loki - Salesforce Event Monitoring to Grafana Loki

[![Docs](https://img.shields.io/badge/docs-m7kni.io%2Fsf2loki-003f40)](https://m7kni.io/sf2loki/)
[![Release](https://img.shields.io/github/v/release/rknightion/sf2loki)](https://github.com/rknightion/sf2loki/releases)
[![CI](https://github.com/rknightion/sf2loki/actions/workflows/ci.yml/badge.svg)](https://github.com/rknightion/sf2loki/actions/workflows/ci.yml)
[![Container](https://img.shields.io/badge/container-ghcr.io-003f40)](https://github.com/rknightion/sf2loki/pkgs/container/sf2loki)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/rknightion/sf2loki/badge)](https://scorecard.dev/viewer/?uri=github.com/rknightion/sf2loki)
[![Licence](https://img.shields.io/github/license/rknightion/sf2loki)](LICENSE)

`sf2loki` is a long-running Python/asyncio service that ships Salesforce Event Monitoring logs into
Grafana Loki - covering Real-Time Event Monitoring (Pub/Sub API over gRPC + Avro, plus custom
platform events and Change Data Capture), SOQL-polled objects, EventLogFile CSV exports, and opt-in
ApexLog debug logs. It targets Grafana Cloud Loki, self-hosted Loki, and local Grafana Alloy
(`loki.source.api`) with strict label-cardinality discipline, multi-org ingestion, and
active-passive high availability.

Loki is a log store rather than a compliance SIEM archive of record; if you need immutable raw event
retention alongside Loki, enable the opt-in [S3 Object Lock archive](docs/deployment/s3-archive.md).
See [Why This Shipper](docs/comparison.md) for trade-offs and
[Architecture](docs/architecture.md) for the full design.

```mermaid
flowchart LR
  subgraph SF["Salesforce orgs"]
    PS["Pub/Sub API (RTEM, CDC, custom)"]
    ELO["SOQL-polled objects"]
    ELF["EventLogFile CSV"]
    AL["ApexLog (opt-in)"]
  end

  subgraph PIPE["sf2loki pipeline"]
    SL["Streaming lane (bounded queue)"]
    BL["Bulk lane (bounded queue)"]
    EG["PII redaction, sampling, cost controls"]
  end

  subgraph DEST["Destinations and state"]
    LOKI["Grafana Loki (protobuf + snappy)"]
    S3["S3 Object Lock archive (optional)"]
    CP["Checkpoints (file, ConfigMap, S3, GCS, Azure)"]
    OTLP["OTLP metrics and stage traces"]
  end

  PS --> SL
  ELO --> BL
  ELF --> BL
  AL --> BL
  SL --> EG
  BL --> EG
  EG --> S3
  EG --> LOKI
  LOKI --> CP
  PIPE -.-> OTLP
```

## Quick start and install

sf2loki ships as a **container image** and as a **source checkout**. It is deliberately not
published to PyPI, so there is no `pip`, `pipx` or `uvx` route: the container needs no Python on
the host at all, and a source checkout needs **Python 3.15+**, the version the project builds,
tests and ships on.

| Use case | Install | Notes |
| --- | --- | --- |
| **Run the daemon** (recommended) | `docker pull ghcr.io/rknightion/sf2loki:latest` | The long-running service. Multi-arch image, non-root, slim - see [Run with Docker](#run-with-docker--docker-compose). |
| **CLI / setup tooling** | `docker run --rm ghcr.io/rknightion/sf2loki:latest --help` | The image entrypoint *is* the CLI, so `--check`, `doctor`, `backfill`, `state`, `deadletter` and `config` run straight out of it - handy during Salesforce app setup before any infra exists. |
| **As a library / from source** | `git clone` then `uv sync --locked` | See [Development](#development). Optional `s3`, `gcs`, `azure` and `k8s` extras install with `uv sync --extra <name>`. |

```bash
docker run --rm ghcr.io/rknightion/sf2loki:latest --version

# validate config + wiring, no network calls
docker run --rm -v "$PWD/config.yaml:/etc/sf2loki/config.yaml:ro" \
  ghcr.io/rknightion/sf2loki:latest --check --config /etc/sf2loki/config.yaml

# live preflight (auth, entitlements, Loki write)
docker run --rm -v "$PWD/config.yaml:/etc/sf2loki/config.yaml:ro" \
  ghcr.io/rknightion/sf2loki:latest --config /etc/sf2loki/config.yaml doctor
```

The container is the right target for the always-on ingestion daemon and for the one-shot CLI
surfaces (`doctor`, `--check`, `backfill`) you run by hand around setup and troubleshooting. Reach
for the source checkout when you want the package as a library, or when you need one of the
optional extras, which the published image does not carry.

## Capabilities

| Area | What sf2loki provides | Reference |
| --- | --- | --- |
| **Four pluggable sources** | Pub/Sub streaming (RTEM, custom platform events `/event/*__e`, Change Data Capture `/data/*`), SOQL-polled objects, EventLogFile CSV ingestion, and opt-in ApexLog debug logs behind one async-iterator seam. A startup overlap guard prevents double-counting the same event category across sources (`allow_overlap` to bypass). | [Sources](docs/sources/index.md), [Pub/Sub](docs/sources/pubsub.md), [ApexLog](docs/sources/apexlog.md) |
| **Loki cardinality discipline** | Protobuf + snappy push by default (JSON + gzip for debug), fixed startup-checked stream label allowlist, opt-in structured metadata (`UserId`, `SourceIp`, `SessionKey`, `replay_id`), one entry per EventLogFile row, and `batch.max_line_bytes` (default 256 KiB) truncation. | [Label cardinality](docs/sources/index.md#label-cardinality-discipline) |
| **Isolated streaming and bulk lanes** | Realtime Pub/Sub and bulk sources (EventLogFile, big-object polling, ApexLog) run on separate queues, push workers, and byte budgets so a Daily ELF drain never head-of-line-blocks live streams (`2 x queue_max_bytes` worst-case buffer, per-key commit ordering). | [Architecture](docs/architecture.md) |
| **Resumable state and HA** | Per-topic `replay_id` and per-object watermark checkpoints on local JSON, Kubernetes ConfigMap, S3, GCS, or Azure Blob with compare-and-swap writes, structural backpressure, and active-passive HA via file, Kubernetes, S3, or GCS leases. | [State & Checkpoints](docs/deployment/state.md), [High Availability](docs/deployment/high-availability.md) |
| **Multi-org ingestion** | One process ingests multiple Salesforce orgs with shared or per-org Loki routes, per-org API limit tracking, and isolated auth failure recovery. | [Multi-org ingestion](#multi-org-ingestion) |
| **Compliance and cost controls** | Opt-in declarative PII transforms (hash, mask, drop field/row, regex), deterministic sampling, sink rate caps, daily byte budget with lossless pause mode, dead-letter capture/replay, and S3 Object Lock raw archiving. | [PII & Sampling](docs/sources/pii-and-sampling.md), [Cost Controls](docs/sources/cost-controls.md), [Dead-letter](docs/deployment/dead-letter.md) |
| **Operable and OTel-native** | OTLP/HTTP self-metrics, Salesforce org-limit metrics, and stage traces; `/healthz`, `/readyz`, and `/statusz`; `sf2loki doctor` preflight and `sf2loki backfill`; bundled Grafana dashboard-v2 suite, alert/recording rules, and OCI Helm chart (`ghcr.io/rknightion/charts/sf2loki`). | [Dashboards](docs/observability/dashboards.md), [Alerts](docs/observability/alerts.md), [Kubernetes](docs/deployment/kubernetes.md) |

## Documentation

Full documentation is published at **[m7kni.io/sf2loki](https://m7kni.io/sf2loki/)**. Key pages:

- [Getting Started](docs/getting-started.md) - minimal end-to-end Docker Compose setup.
- [Architecture](docs/architecture.md) - composition root, the four frozen seams, data flow,
  label strategy, multi-org, checkpoint stores, and HA model.
- [Sources](docs/sources/index.md) - source model, custom object polling, login history and setup
  audit trail recipes, overlap rule, PII redaction, sampling, and cost controls.
- [Configuration](docs/configuration/index.md) and [Full Reference](docs/config-reference.md) -
  every key, type, default, and environment variable.
- [Observability: Dashboards](docs/observability/dashboards.md) and
  [Alerts](docs/observability/alerts.md) - bundled Grafana dashboard-v2 suite and Grafana-managed
  alert + recording-rule pack in [`deploy/grafana/`](deploy/grafana/).
- [Deployment: Kubernetes](docs/deployment/kubernetes.md) - production Helm chart
  (`ghcr.io/rknightion/charts/sf2loki`) for standalone and active-passive HA deployments.
- [Development: Synthetic Activity Tool](docs/development/generate-activity.md) - synthetic activity
  generator for exercising a dev org's Event Monitoring pipeline.

## Salesforce setup (OAuth)

The service authenticates server-to-server, no interactive login. Pick one flow via
`salesforce.auth_mode`:

- **`jwt_bearer`** (default) — a private key signs a short-lived JWT assertion, Salesforce returns an
  access token. Most secure: no shared secret ever leaves your secret store. Setup is steps 1–5 below.
- **`client_credentials`** — a consumer key + secret; simplest to set up (no keypair, certificate, or
  user pre-authorisation). See [Client Credentials flow](#alternative-client-credentials-flow).

Both reuse the same External Client App shell and the same integration-user permissions (step 4); the
JWT bearer walkthrough follows. See [Getting Started](docs/getting-started.md) for a minimal
end-to-end Compose setup using `client_credentials`.

### 1. Generate the keypair and certificate

JWT bearer uses an asymmetric keypair. You upload the **public certificate** to Salesforce (it uses it
to verify your signed assertions); the **private key** is mounted into the pod (it signs them). The
private key never leaves your secret store; the certificate is not secret.

```bash
# 2048-bit RSA private key  -> stays in your secret store, mounted at salesforce.private_key_file
openssl genrsa -out server.key 2048

# self-signed X.509 public cert (valid 10y) -> uploaded to Salesforce, never deployed
openssl req -new -x509 -key server.key -out server.crt -days 3650 -subj "/CN=sf2loki"
```

| File | Secret? | Where it goes |
|------|---------|---------------|
| `server.key` | **yes** | mounted read-only (e.g. `./secrets`) → `salesforce.private_key_file` (or `salesforce.private_key`). Never upload it. |
| `server.crt` | no | uploaded to the External Client App (OAuth Settings → JWT Bearer Flow). Not deployed with the service. |

The cert is self-signed on purpose — Salesforce only needs the public key to verify signatures; there's
no chain/CA validation in this flow. Rotate by generating a new keypair and uploading the new cert.

### 2. Create the External Client App

Setup → **External Client App Manager** → **New External Client App**. (External Client Apps are the
path Salesforce recommends and, from Spring '26, requires for new apps in place of Connected Apps.)
Field by field:

**Basic Information**
- **External Client App Name** — e.g. `sf2loki`. **API Name** auto-fills; leave it.
- **Contact Email** — your address.
- **Distribution State** — **Local** (this org only; "Packaged" is only for distributing the app).
- **Contact Phone / Info URL / Logo Image URL / Icon URL / Description** — optional, leave blank.

**API (Enable OAuth Settings)**
- **Enable OAuth** - **tick** (turns on everything below).

**App Settings**
- **Callback URL** — required field, but JWT bearer performs no redirect, so it's stored and never
  invoked. Use a placeholder: `https://login.salesforce.com/services/oauth2/callback`.
- **OAuth Scopes** — move into *Selected*: **`Manage user data via APIs (api)`** and **`Perform requests
  at any time (refresh_token, offline_access)`**. Leave **everything else** in *Available*: `Access the
  identity URL service (id…)`, `web`, `Full access (full)`, `chatter_api`, `visualforce`, and all Data
  Cloud / platform scopes (`cdp_segment_api`, `cdp_identityresolution_api`,
  `cdp_calculated_insight_api`, `sfap_api`, `interaction_api`, `cdp_api`). Salesforce requires the
  `refresh_token` / `offline_access` scope to authorise pre-approved JWT bearer requests even though
  this flow never issues or uses a refresh token. `openid`
  is needed only if you leave `salesforce.org_id` unset; set `org_id` in config to avoid needing it.
- **Introspect all Tokens** - leave unticked (authorises introspecting *every* token in the org; the
  app can already introspect its own).
- **Configure ID token** - leave unticked (only relevant when `openid` is requested and an ID token
  is consumed; the connector does neither).

**Flow Enablement** - tick exactly one:
- **Enable JWT Bearer Flow** - **tick**.
- **Enable Client Credentials Flow** - leave unticked. **Enable Authorization Code and Credentials Flow** - leave unticked.
  **Enable Device Flow** - leave unticked. **Enable Token Exchange Flow** - leave unticked.
  (Each disabled flow is one fewer way to mint a token from this app - least privilege.)

**Security** - leave every default as-is (`Require secret for Web Server Flow` / `...Refresh Token Flow`
/ `Require PKCE` ticked; refresh-token rotation/idle-TTL/IP-allowlist and named-user JWT access tokens
unticked). These toggles govern browser and refresh-token flows this connector does not use.

Then: **OAuth Settings → JWT Bearer Flow → upload `server.crt`**, **Save**, and copy the **Consumer
Key** (App Settings) → this is `salesforce.client_id`.

### 3. Pre-authorise the integration user (mandatory)

JWT bearer has no interactive consent, so the user named in the `sub` claim must be pre-authorised.
On the app's **Policies** tab (admin-owned) → OAuth Policies → **Permitted Users = "Admin approved
users are pre-authorized"**, then assign the app to a **Permission Set** that the integration user
holds. Optional hardening: add a **login-IP restriction** here if your pod egress IPs are stable.

### 4. Licences / permissions for the integration user

- **Shield Event Monitoring** add-on (most RTEM streaming channels) and **Threat Detection** (anomaly
  channels such as `ApiAnomalyEvent`).
- **View Real-Time Event Monitoring Data** — subscribe to RTEM streams / query stored event objects
  (Phase 1 & 2).
- **View Event Log Files** — the EventLogFile path (Phase 3). ELF retention is 1 day without Shield,
  30 days (up to 365) with the Event Monitoring add-on.
- **API Enabled** — for the Pub/Sub and REST APIs.

> **No Event Monitoring add-on? Expect a short ELF menu.** Without the Shield/Event Monitoring
> add-on, orgs get only the free EventLogFile subset: Login, Logout, API Total Usage, Apex
> Unexpected Exception, and the CORS/CSP-violation + hostname-redirect types — **Daily interval
> only, 1-day retention**. An `event_types: ["*"]` wildcard on a free org silently yields just
> those (that's discovery working correctly, not a bug), and `interval: Hourly` needs the add-on's
> hourly opt-in. The full ~70-type catalogue and RTEM streaming channels require the add-on.

### 5. Point the service at your org

Set `salesforce.environment` to `production` or `sandbox` (this derives the login URL), or set
`salesforce.login_url` explicitly to a custom My Domain URL (it takes precedence over `environment`).
Then set `salesforce.client_id` to the Consumer Key, `salesforce.username` to the integration user
(jwt_bearer only), and the private key via `salesforce.private_key_file`.

> **Prefer your My Domain URL over the generic hosts.** For `client_credentials` it's mandatory
> (see below). For `jwt_bearer` the generic `login.salesforce.com` still works as the JWT `aud`,
> but Salesforce is tightening this: Spring '26 removed legacy hostname redirects, and External
> Client Apps reject `test.salesforce.com` as an `aud` — so setting `salesforce.login_url` to
> `https://yourorg.my.salesforce.com` (or `...sandbox.my.salesforce.com`) is the future-proof
> choice for both flows.

> Topic availability depends on your Shield/Threat-Detection entitlements. Topic inclusion/exclusion
> is operator config (`sources.pubsub.topics` + `include`/`exclude` globs); defaults stay
> conservative.

### Alternative: Client Credentials flow

Simpler than JWT bearer — no keypair, certificate, or user pre-authorisation. Set
`salesforce.auth_mode: client_credentials` and supply a consumer **secret** instead of a private key.

1. **External Client App** — created as above, but under **Flow Enablement** tick **Enable Client
   Credentials Flow** (instead of JWT Bearer Flow). No certificate upload is needed.
2. **Run As user** — on the app's **Policies** tab → OAuth Policies, set the **Run As** user to your
   integration user; its permissions (step 4) determine what is collected. (Client credentials has no
   `sub` claim and no per-user pre-authorisation — the Run-As user replaces both.)
3. **Scope** — `Manage user data via APIs (api)`; `refresh_token` is **not** required for this flow.
4. **Config** — `salesforce.auth_mode: client_credentials`, `salesforce.client_id` = Consumer Key, and
   the Consumer Secret via `salesforce.client_secret_file` (or `client_secret`). `username` and the
   private key are unused in this mode.
5. **`salesforce.login_url` MUST be your My Domain URL** (e.g.
   `https://yourorg.my.salesforce.com`) — Salesforce rejects the client_credentials grant at the
   generic `login.salesforce.com` / `test.salesforce.com` endpoints, so the `environment`-derived
   default cannot work for this flow. sf2loki fails fast at config load if you leave it generic.

> Trade-off: client credentials transmits a shared secret (symmetric); JWT bearer never sends a secret
> over the wire (asymmetric key). Both yield an access token that works identically for the Pub/Sub,
> REST/SOQL, and EventLogFile paths. See [Configuration](docs/configuration/index.md) for every
> `salesforce` field.

### Token lifetime and reconnect churn (ops note)

Neither flow returns `expires_in` or a refresh token — the access token's real lifetime is your
org's **session timeout** (Setup → Session Settings), which can be as short as 15 minutes. sf2loki
handles expiry reactively (re-mints on 401/UNAUTHENTICATED and resubscribes from the stored
replay_id — no data loss), so a short timeout shows up as periodic reconnect churn, not an outage:
a sawtooth on `sf2loki_pubsub_reconnects` and `sf2loki_auth_refreshes` roughly every
session-timeout interval is your org's timeout at work, not a fault. To reduce the churn, raise the
integration user's session timeout (a profile-level Session Settings override works) and set
`salesforce.token_ttl` to match so proactive re-mints land before Salesforce kills the session.
The minimum is `2m`. If an earlier override was below `2m`, use an explicit duration such as
`15m` when it matches your session timeout, or remove the override if the `1h` default is
appropriate. Check both YAML and `SF2LOKI_SALESFORCE__TOKEN_TTL` in the environment.

## Configuration

Config loads from a YAML file and/or environment (`SF2LOKI_*` with `__` nesting; env overrides YAML
overrides defaults). Secrets are injected from `*_file` paths or `${ENV}` interpolation; a missing or
unreadable secret is fatal at startup. See [`config.example.yaml`](config.example.yaml) for a runnable
annotated example, and [`docs/config-reference.md`](docs/config-reference.md) for the complete
generated reference (every key, type, default, and description).

Both `config.example.yaml` and `docs/config-reference.md` are **generated from the Pydantic config
schema** — do not hand-edit them. Regenerate after changing config models with `just gen-config`, or
run `just gen` for every committed generated artifact. The
[CLI reference](docs/reference/cli.md#sf2loki-config-examplereferenceschemahelm-values) shows how to print any
generated artifact without regenerating it. CI fails the build if any generated file drifts from the schema.

```bash
# run locally against a config file
uv run --locked python -m sf2loki --config config.example.yaml

# validate config + wiring (secrets, label allowlist, source-overlap guard) without
# any network calls - exits 0 (ok) or 2 (invalid config)
uv run --locked python -m sf2loki --config config.example.yaml --check
```

> Note: `config.example.yaml` is a **template** — it references `${ENV}` placeholders (e.g.
> `${SF_CLIENT_ID}`, `${GC_LOKI}`) and `*_file` secret paths that must exist before even `--check`
> passes. Export the referenced env vars and put real files at the secret paths (or point the
> `*_file` keys at your own), then run `--check`.

### Grafana Cloud credentials

What sf2loki needs from your Grafana Cloud stack, and where to find it:

- **Token** — create an **Access Policy** token (Cloud Portal → Access Policies) with the
  `logs:write` scope (add `metrics:write` if you enable OTLP telemetry). One token can serve both
  Loki push and OTLP push. This goes in `sink.loki.auth_token_file` (and is reused for telemetry by
  default).
- **Loki push URL + tenant id** — Cloud Portal → your stack → Loki → **Details**: the push URL is
  `https://logs-prod-<zone>.grafana.net/loki/api/v1/push` (→ `sink.loki.url`) and the numeric
  **User / tenant id** shown there (→ `sink.loki.tenant_id`).
- **OTLP endpoint + instance id** — Cloud Portal → your stack → OpenTelemetry → **Details**: the
  gateway is `https://otlp-gateway-<zone>.grafana.net/otlp` (sf2loki needs the full signal path,
  `.../otlp/v1/metrics` → `service.telemetry.endpoint`) with its own numeric **instance id** (→
  `service.telemetry.basic_auth_user`).
- **Trap:** the OTLP **instance id is NOT the Loki tenant id** — they are different numbers on the
  same stack. `service.telemetry.basic_auth_user` defaults to the Loki `tenant_id` when unset,
  which 401s on Grafana Cloud; set it explicitly (see
  [`config.docker.yaml`](config.docker.yaml)'s `GC_OTLP_USER` vs `GC_LOKI_USER`).

Keep credentials in the separate fields above, not in the URL. See
[Loki and OTLP URL credentials](docs/configuration/index.md#loki-and-otlp-url-credentials).

### Verify your setup

`sf2loki --check` only validates configuration offline (secrets resolve, labels are legal, sources
don't overlap) — it never touches the network. Once you have real credentials in place, run the live
preflight instead:

```console
$ sf2loki --config config.yaml doctor
name                            status  detail
config                          PASS    configuration and wiring valid
auth                            PASS    flow=jwt_bearer instance_url=https://myorg.my.salesforce.com org_id=00D5g000000ABCDEAU
permissions                     PASS    EventLogFile describe OK (View Event Log Files granted)
pubsub:/event/LoginEventStream  PASS    topic reachable
entitlement                     WARN    org produces 42 Hourly EventType(s) total; no Hourly files found for ReportExport — check Event Monitoring entitlement or the type name
loki                            PASS    pushed 1 test line in 87ms (the only write this command performs)
state                           PASS    state directory /var/lib/sf2loki is writable and lockable; /var/lib/sf2loki/state.json does not exist yet; /var/lib/sf2loki/state.json.lock does not exist yet
limits                          PASS    DailyApiRequests 14312/15000 remaining

7 passed, 1 warnings, 0 failed, 0 skipped
```

It authenticates for real, checks the integration user's permissions, probes Pub/Sub topic
reachability, reports which configured EventLogFile types the org has actually produced files for,
and pushes exactly **one** test log line to Loki (labelled `source=sf2loki-doctor`) to confirm the
write path end-to-end. It also checks [access to state and lease files](docs/reference/cli.md#sf2loki-doctor)
without changing them. Exits `0` if nothing FAILed (WARNs are fine, for example when the org
hasn't produced a configured EventType), `1` if anything FAILed, or `2` on invalid config or org
selection. Add `--json` for machine-readable output in CI (and `--all-orgs` for multi-org configs).

Checks run in order, and later checks that depend on an earlier one SKIP automatically instead of
failing confusingly — e.g. if `auth` FAILs, `permissions`/`pubsub`/`entitlement`/`limits` all report
SKIP (they need a token), but `loki` and `state` still run since they don't depend on Salesforce
auth at all.

### Source recipes

See [the sources guide](docs/sources/index.md) for recipes — polling arbitrary
custom objects, ingesting login history / setup audit trail, the either/or-per-category rule,
PII redaction & sampling, and cost controls (rate caps + the daily byte budget).

### Multi-org ingestion

One sf2loki process can ingest several Salesforce orgs through a shared pipeline. Replace the
top-level `salesforce:`/`sources:` with an `orgs:` list. The state store, coordinator and service
settings are shared. Each org uses the deployment's Loki destination unless it needs its own
[Loki route](docs/configuration/index.md#per-org-loki-routes):

```yaml
orgs:
  - name: prod                    # becomes the `org` label + checkpoint key prefix (org=prod:)
    salesforce: { ... }           # exactly today's salesforce block, per org
    sources: { ... }              # per-org source selection
  - name: emea
    salesforce: { ... }
    sources: { ... }
    sink: { tenant_id: emea-logs } # optional route override
sink: { ... }                     # default destination and shared delivery settings
state: { ... }                    # shared store; keys are namespaced org=<name>:
service: { ... }                  # shared
```

Set **either** top-level `salesforce:` (single-org) **or** `orgs:` (multi-org), never both — and org
names must be unique (letters, digits, `_`, `-`). Every entry gets an `org` stream label plus its own
`sf_org_id` and `environment` labels (they can differ per org); the overlap guard runs per org, so the
same category on two *different* orgs is fine. Single-org configs are unchanged and bit-identical.

Before upgrading an existing `orgs:` deployment or switching from `salesforce:` to `orgs:`, remove
`org`, `environment` and `sf_org_id` from `sink.loki.labels`, including values supplied by
`SF2LOKI_SINK__LOKI__LABELS` or its nested environment variables. The config now rejects them
rather than assigning the same identity to every org. Use `orgs[].name` for `org` (this also names
the checkpoint prefix). Set `orgs[].salesforce.environment` to
`production` or `sandbox` as appropriate. `sf_org_id` comes from `orgs[].salesforce.org_id` when
set, or from Salesforce userinfo using that org's token. Use `job` or `service_name` for shared
labels. A custom single-org `environment` label such as `prod-eu` is not a per-org Salesforce
environment. Update queries that relied on such an override; the fix does not relabel existing Loki
streams.

Operational notes:

- **Per-org API limits/allocations apply automatically** — each org has its own `TokenProvider` and
  Salesforce clients, so the existing rate/throttle guardrails and (optional) org-limit metrics apply
  per org. Set `salesforce.limits.enabled: true` under an org to poll that org's limits.
- **One org's Salesforce auth outage doesn't stop the others.** Startup fails fast only if *every* org's auth fails;
  if some fail, the healthy orgs stream while each failing org is logged at ERROR, surfaces a
  `degraded: org <name> auth failing` readiness reason, and retries auth reactively — recovering on its
  own without a restart.
- **Checkpoint migration is transparent.** Keys are namespaced `org=<name>:`; the **first** configured
  org also falls back to the old unprefixed keys on load, so a deployment upgraded from single-org to
  multi-org resumes from its existing state file and migrates forward with no manual step.
- **`doctor` and `backfill` default to the first org.** Pass `--org <name>` to pick another.
  Use [`doctor --all-orgs`](docs/reference/cli.md#sf2loki-doctor) to check the whole deployment.

See [`examples/presets/multi-org.yaml`](examples/presets/multi-org.yaml) for a full two-org example.

### Presets

[`examples/presets/`](examples/presets/) has ready-to-merge config fragments for common setups (merge
the relevant keys into your `config.yaml` alongside sink/state/service — see
[`config.example.yaml`](config.example.yaml) for the full schema):

- [`multi-org.yaml`](examples/presets/multi-org.yaml) — ingest two Salesforce orgs (prod + emea) from
  one process, with an optional separate Loki route for emea.
- [`custom-object-polling.yaml`](examples/presets/custom-object-polling.yaml) — SOQL-poll an
  arbitrary custom object (e.g. `MyAudit__c`), its field history (`MyAudit__History`) and a standard
  history object via `sources.eventlog_objects`. Each object needs its own entry, and Salesforce only
  records history for fields with tracking on - see
  [Custom objects and field history](docs/sources/eventlog-objects.md#custom-objects-and-field-history).
- [`event-log-objects.yaml`](examples/presets/event-log-objects.yaml) — SOQL-poll Salesforce Big
  Objects (the stored RTEM `*Event`/`*EventStore` family, e.g. `LoginEvent`, `ApiEvent`) via
  `sources.eventlog_objects` with `big_object: true`. Big Objects reject `ORDER BY ASC`, so this flag
  is required for them; standard/custom objects (`LoginHistory`, `MyAudit__c`) must leave it unset.
  Same either/or-per-category overlap rule applies — don't also stream or ELF-ingest the same
  category unless `sources.allow_overlap` is set.
- [`login-history.yaml`](examples/presets/login-history.yaml) — ingest login activity via
  `LoginHistory` polling, with the `LoginEvent`/`/event/LoginEventStream`/ELF `Login` alternatives
  shown as commented blocks (pick exactly one — they're the same overlap-guard category).
- [`setup-audit-trail.yaml`](examples/presets/setup-audit-trail.yaml) — ingest admin/config change
  history via `SetupAuditTrail` polling.
- [`custom-platform-events.yaml`](examples/presets/custom-platform-events.yaml) — stream your own
  custom platform events (`/event/My_Event__e`) and Change Data Capture channels
  (`/data/AccountChangeEvent`, `/data/MyChannel__chn`) via `sources.pubsub`. No engine change —
  the source subscribes to any explicit topic. Note custom/CDC events count against event-delivery
  allocations (RTEM streams don't), and CDC bitmap fields ship unexpanded — see
  [the sources guide](docs/sources/index.md).

### Metrics (OTLP)

All metrics push via OTLP/HTTP. Set `service.telemetry.enabled: true` and `service.telemetry.endpoint`
(a Grafana Cloud OTLP gateway, e.g. `https://otlp-gateway-<zone>.grafana.net/otlp/v1/metrics`, or a
local Alloy `http://alloy:4318/v1/metrics`). Basic auth defaults to the Loki sink's
`tenant_id`/`auth_token` (Grafana Cloud uses one stack credential for Loki and OTLP); use
`service.telemetry.auth: none` for an unauthenticated in-cluster Alloy. Enable Salesforce org-limit
metrics (API usage, storage, streaming events, …) with `salesforce.limits.enabled: true`.

**Metric-name suffixes.** Instruments are created unsuffixed in code (e.g.
`sf2loki_events_ingested`), but appear in Prometheus/Grafana with the OpenTelemetry→Prometheus
suffixes `_total` / `_bucket` / `_count` / `_sum` (e.g. `sf2loki_events_ingested_total`,
`sf2loki_ingest_lag_seconds_bucket`). Grafana Cloud's OTLP endpoint adds these by default. **If you
route metrics through your own OpenTelemetry Collector or Grafana Alloy, keep `add_metric_suffixes`
(a.k.a. `AddMetricSuffixes`) enabled on the Prometheus exporter** — the connector-health dashboard
and the connector alert rules query the suffixed names and go silently blank otherwise.

A set of hand-authored **Grafana dashboard-schema-v2 dashboards** (Salesforce security, API,
Apex/performance, an overview, and the connector's own health) plus a **Grafana-managed alert +
recording-rule pack** live in [`deploy/grafana/`](deploy/grafana/) — apply them with `gcx`; see
[deploy/grafana/README.md](deploy/grafana/README.md) and [docs/observability/alerts.md](docs/observability/alerts.md).

### Stateless deployments (remote checkpoint stores)

By default sf2loki persists checkpoints to a local JSON file, which needs a mounted volume that
survives restarts. For stateless deployments (Fargate, Cloud Run, ECS with ephemeral storage) point
sf2loki at an S3-compatible object store instead — no volume needed:

```yaml
state:
  store: s3
  s3:
    bucket: my-sf2loki-checkpoints
    key: sf2loki/state.json       # default; one object per sf2loki instance
    region: us-east-1             # omit to use the AWS default-chain region
    # endpoint_url: http://minio:9000   # any S3-compatible provider (MinIO/R2/Ceph)
```

Requires the `s3` extra, which the **published image does not carry** (its build runs a plain
`uv sync`, so no optional dependency is installed): get it from a source checkout with
`uv sync --extra s3`, or build a derived image that adds it. Credentials come from the standard AWS
default chain (env vars, task role, shared config). Commits are **conditional writes** (ETag
compare-and-swap): if a second instance is pointed at the same bucket/key and races a commit, it
fails fast with a conflict error instead of silently clobbering the other's checkpoints — the
object-store analogue of the file store's flock. Two instances must not share a checkpoint object,
with one exception: an active-passive HA pair (below), where commit fencing guarantees only the
leader writes. Write rate is one full-object GET+conditional-PUT per checkpoint flush (~= flush
rate, not event rate).

**Google Cloud Storage** works the same way (Cloud Run with no volume) — set `state.store: gcs` and
the `gcs` extra (`uv sync --extra gcs` from a source checkout; not in the published image):

```yaml
state:
  store: gcs
  gcs:
    bucket: my-sf2loki-checkpoints
    object_name: sf2loki/state.json    # default; one object per sf2loki instance
    # service_file: /etc/sf2loki/secrets/gcs-sa.json   # omit to use Application Default Credentials
```

Auth is Application Default Credentials by default (workload identity / metadata server / `GOOGLE_APPLICATION_CREDENTIALS`);
set `service_file` only for an explicit key. The compare-and-swap uses GCS **generation preconditions**
(`ifGenerationMatch`) instead of an ETag, so the same fail-fast split-brain protection applies.

**Azure Blob Storage** also uses conditional ETag writes. For AKS or Azure Container Apps, see
[Azure Blob Storage](docs/deployment/state.md#azure-blob-storage) for the `azure` extra,
workload identity and secret mount setup.

**Kubernetes ConfigMap** (`state.store: configmap`, `sf2loki[k8s]` extra) stores checkpoints in
one ConfigMap (`data["state.json"]`) with `resourceVersion` compare-and-swap, bounded write
batching (`batch_interval`, default `750ms`) to limit API and etcd load across many orgs, and a
900 KiB cap under the 1 MiB ConfigMap limit. See
[Kubernetes ConfigMap](docs/deployment/state.md#kubernetes-configmap) for RBAC and tuning.

## Backfilling history

`sf2loki backfill` is a one-shot CLI for pushing historical EventLogFile data into Loki — useful
when you enable ingestion on an org that already has weeks of ELF history you want in Grafana, or
to refill a gap after an outage. It reads the same config file as the daemon but keeps its own
checkpoint document in the configured state store (`-backfill` appended to the file, ConfigMap,
S3, GCS or Azure target; see [Backfill checkpoints](docs/deployment/state.md#backfill-checkpoints)), so it's
safe to run alongside the running service and is resumable if interrupted.

```bash
sf2loki --config config.yaml backfill --since 2026-05-01 --until 2026-06-01 \
  --event-types Login,API --interval Daily
```

`--since`/`--until` are `YYYY-MM-DD` (UTC); `--until` defaults to now. Pass comma-separated bare
EventType names (ASCII letters, digits and underscores), or pass `--event-types '*'` on its own
to discover all types for the selected interval, even if the config names specific types. Without
the flag, backfill uses the named types in `sources.eventlogfile.event_types` and falls back to
discovery if there are none. See the [CLI reference](docs/reference/cli.md#sf2loki-backfill).
`--concurrency` (default 2) bounds concurrent file downloads. Configured
`sources.eventlogfile.transforms` (PII redaction) apply to backfilled rows too; sampling does not.

Loki rejects samples with timestamps older than its out-of-order window
(`reject_old_samples_max_age`, default 168h/7d), so there are two strategies for pushing history:

**Default (label) strategy** — pushes the true event timestamps and tags every backfilled stream
with `backfill="true"`, giving backfilled data its own set of Loki streams so old timestamps don't
collide with the daemon's live streams. Raise Loki's `reject_old_samples_max_age` (or your Grafana
Cloud stack's out-of-order window) to cover the `--since` date, or use `--ingest-timestamps`
instead. The extra cardinality is one bit per stream — avoid stacking more per-run labels on top.

**`--ingest-timestamps`** — pushes at ingest time (now) instead, so it always lands inside Loki's
out-of-order window with no config changes needed. The true event time is preserved in structured
metadata (`event_time`, ISO-8601) so it's still queryable, and no `backfill` label is added. Use
this when you can't or don't want to touch Loki's ingestion limits.

Resume semantics: progress checkpoints after every fully-pushed file, keyed per
`(interval, event_type)`. Re-running the same command after an interruption picks up from the last
successfully pushed file — already-pushed files are not re-downloaded. If a run does re-push a file
(e.g. a retry landed some but not all of its batches), duplicate rows are harmless in the default
label strategy (byte-identical lines dedup in Loki); in `--ingest-timestamps` mode a rare
retry-related duplicate won't dedup — acceptable for a one-shot backfill tool.

The command prints a summary on exit (files processed, rows attempted/pushed/dropped/delivery-unknown,
bytes pushed, API calls used, elapsed time) and exits `0` on completion, `1` on persistent Loki push
failures (10 consecutive failures), org-ID resolution failure, or `--dry-run` preview failure, and `2`
on invalid config or arguments - transient Salesforce or Loki hiccups are retried automatically.

## Run with Docker / docker-compose

The container is the primary run target (alongside ECS). The image is slim, runs as a non-root user
(uid `10001`, with root-owned `/app`), and exposes `:8080` (`/healthz`, `/readyz`, `/statusz`).
Metrics and stage traces push via OTLP, so there is no scrape port. `docker-compose.yml` ships
hardened defaults (`read_only: true`, `cap_drop: [ALL]`, `no-new-privileges:true`, and a `/tmp`
`tmpfs` for EventLogFile spools over 8 MiB) - see
[Deployment & Operations](docs/deployment/index.md#docker-docker-compose) for spool sizing and
2.0.0 migration notes.

Every push to `main` publishes a multi-arch image to GHCR (`ghcr.io/rknightion/sf2loki:main`, plus
`:main-<sha>`); releases add semver + `:latest`. The compose file pulls **`:latest`** by default, so
an out-of-the-box deploy tracks releases, not the edge build:

```bash
# run the published :latest release image — non-secret values from .env.dev, secrets from ./secrets
docker compose --env-file .env.dev pull
docker compose --env-file .env.dev up -d

# …or build from local source instead (dev iteration):
docker compose -f docker-compose.yml -f docker-compose.build.yml up --build
```

Set `SF2LOKI_TAG=main` (documented dev/staging override, e.g. in `.env.dev`) to track the rolling
edge image instead — it can carry unreleased and breaking changes, so it's opt-in, never the
default. `SF2LOKI_TAG=main-<sha>` pins a specific edge build.

**Upgrades.** Releases are semver'd by [release-please](https://github.com/googleapis/release-please)
from conventional commits - check the [CHANGELOG](CHANGELOG.md) and the
[2.0.0 upgrade guide](docs/changelog.md#upgrading-to-200) for breaking changes before bumping
`:latest`.

[`docker-compose.yml`](docker-compose.yml) mounts [`config.docker.yaml`](config.docker.yaml) (no
secrets — env-driven via `${VAR}` + `*_file`) at `/etc/sf2loki/config.yaml` and `./secrets` (the
private key + Loki token) read-only at `/etc/sf2loki/secrets`. The env file is named **`.env.dev`**
(that exact filename is what the documented `--env-file .env.dev` commands expect) — create it from
the values the config interpolates (Salesforce login URL / consumer key / username, Loki URL +
tenant); `.env*`, `*.key`, `*.crt`, and `secrets/` are gitignored **and** `.dockerignore`d so they
can never be baked into a locally built image. Checkpoint state persists to `./state` (bind-mounted
at `/var/lib/sf2loki`) so resume survives container recreation — the container runs as uid 10001,
so make it writable first: `mkdir -p state && chmod 770 state && chown 10001 state` (770 + chown,
not a permissive 777 — `sf2loki doctor`'s own FAIL hint recommends the same).

Enable optional [dead-letter capture](docs/deployment/dead-letter.md) to keep permanently dropped
Loki rows on a private persistent volume and replay them without rewinding checkpoints.
To retain daemon events beyond Loki's retention window, use the optional
[S3 Object Lock archive](docs/deployment/s3-archive.md).

**Secret file permissions — same uid-10001 rule.** The files in `./secrets` must be *readable* by
uid 10001 or the service crash-loops at startup with an actionable "permission denied" error. A
root-owned `chmod 0600` key file (the natural way to store one) is exactly the trap: use
`chmod 640` plus a group the container user can read, e.g.

```bash
chmod 640 secrets/*        # or chown the files to uid 10001
```

**Health check target — use `/readyz`, not `/healthz`.** `/healthz` is *liveness* (200 whenever the
process is up, even mid-startup before Salesforce auth); `/readyz` is *readiness* (200 only once auth
resolved and the pipeline is running). `/readyz` also degrades to 503 (with a reason in the body)
when Loki pushes have been failing continuously for longer than
`service.unready_after_sink_failing` (default 15m; 0 disables) — data is checkpointed and retried,
so this signals "degraded, surface me", not "restart me"; `/healthz` deliberately stays 200 through
a Loki outage. Docker/ECS collapse container health into a single signal for a **standalone**
instance, so they should probe `/readyz` - the Dockerfile `HEALTHCHECK` already does. For **ECS**,
the `python:3.15-slim` image does not ship `curl`, so use Python in the task definition `healthCheck`:
`CMD-SHELL python -c "import urllib.request, sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/readyz', timeout=2).status == 200 else 1)"`
(or `/healthz` on an HA replica; see below) with a `startPeriod` (~20s) covering normal startup, and mark the container `essential: true` so a
fast-fail (e.g. bad Salesforce credentials → process exits) restarts the task. Also set `stopTimeout`
to cover the shutdown drain — ECS's default (30s) is borderline against `service.shutdown_grace`
(25s) plus the app's own ~5s closer budget; raise `stopTimeout` to at least 35s (mirroring the
compose `stop_grace_period`) if you raise `shutdown_grace`.

> **Sharp edge — `/readyz` on an HA standby is 503 forever, by design.** In the active-passive
> topology below, the standby never becomes ready, so an ECS task-definition `healthCheck` (which
> triggers ECS to kill and replace the "unhealthy" task) pointed at `/readyz` restart-loops the
> standby forever and defeats failover. `/readyz` is only ever safe as a **target-group** health
> check (controls traffic routing, not task lifecycle) — for the ECS task-level `healthCheck` (and
> the Docker `HEALTHCHECK` on an HA replica) use `/healthz` instead, exactly the same trap the
> Kubernetes readinessProbe-vs-livenessProbe warning below describes.

For diagnostics rather than probes, use [`/statusz`](docs/troubleshooting.md#dashboards-are-dark-but-the-daemon-is-running)
on the same listener.

**Run exactly one ACTIVE replica** (stop-then-start rollout, not overlapping) — the Pub/Sub API
delivers events independently per subscriber connection, so a second active instance
double-delivers. For automatic failover, choose a [file, Kubernetes or object-store
lease](docs/deployment/high-availability.md) and run an active-passive pair.

> **Loki requirement**: structured metadata needs schema **v13 + TSDB + `allow_structured_metadata:
> true`** (default on Grafana Cloud; must be enabled self-hosted / in Alloy's Loki).

## High availability (active-passive)

By default sf2loki runs standalone. For automatic failover, run **two replicas** with a
shared lease and shared checkpoints. Pick a file lease on shared storage, a Kubernetes
Lease on Kubernetes, or an S3 or GCS lease on a stateless platform. Delivery is
[at-least-once](docs/deployment/high-availability.md#fencing): in-flight work can overlap
or be replayed when the standby takes over.

### Shared-file lease

Use a file lease when both replicas mount the same writable storage. The standby
polls the lease file and takes over once it goes stale.

```yaml
coordinate:
  type: file_lease
  file_lease:
    path: /var/lib/sf2loki/leader.lease   # on shared storage, same for both replicas
    ttl: 30s              # failover time: standby takes over this long after renewals stop
    renew_interval: 10s   # must be < ttl/2, so one missed renewal never costs leadership
    holder_id: ""         # blank -> hostname-pid; set explicitly if hostnames aren't unique
```

Both replicas run the same config; the **checkpoint state store must also be shared** (the same
volume, or the S3 store above) so the standby resumes exactly where the leader left off. For a
compose pair, mount one shared volume at `/var/lib/sf2loki` in both services; for VMs, mount the
same NFS/EFS export on both hosts.

Operational caveats:

- **Shared storage is required** for the lease file AND the checkpoints — a local disk per replica
  gives you two independent leaders, not a failover pair.
- **Keep the hosts NTP-synced.** Lease expiry compares wall-clock time across hosts, so `ttl` must
  comfortably exceed worst-case inter-host clock skew.
- **Failover time = `ttl`.** Lower it for faster takeover, at the cost of tighter clock-skew and
  renew-latency margins (`renew_interval` must stay below `ttl/2`).

Observability: `sf2loki_leader` is `1` on the active leader (and on any standalone
instance), `0` on the standby. The standby reports `503 standby` on `/readyz` while
staying `200` on `/healthz`.

> **Sharp edge — `/readyz` on the standby is 503 forever, by design.** That's correct for a load
> balancer / target-group health check (routes traffic only to the leader), but it is **never**
> safe as a liveness/instance-restart check on an HA replica — a restart-on-`/readyz`-failure
> policy restart-loops the standby forever and defeats failover. See the ECS paragraph above and
> the Kubernetes probes below for the concrete readiness-vs-liveness split.

### Stateless HA (object lease)

For example, run both ECS Fargate tasks with the `sf2loki[s3]` extra and these
settings. They share one checkpoint key and compete for a different lease key:

```yaml
state:
  store: s3
  s3:
    bucket: example-checkpoints
    key: connector/state.json
coordinate:
  type: s3_lease
  s3_lease:
    bucket: example-checkpoints
    key: connector/leader.lease
```

For GCS, use `gcs_lease` and `sf2loki[gcs]`. See [High Availability](docs/deployment/high-availability.md#operating-an-object-lease)
for provider permissions, `doctor` probes and lifecycle rules. A lease change is not
an atomic fence for a separate checkpoint object or a Loki push.

### Kubernetes-native (Lease coordinator)

On Kubernetes, use a `coordination.k8s.io/v1` **Lease** instead of a shared file — no shared volume
needed. Set `coordinate.type: k8s_lease` and the `k8s` extra (`uv sync --extra k8s` from a source
checkout; not in the published image):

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

The leader renews the Lease's `holderIdentity` + `renewTime`; a standby takes over once it is stale.
Optimistic concurrency uses the Lease `resourceVersion` (a lost update returns HTTP 409, so — unlike
the file lease — no pause-then-verify is needed), and the same fencing gates checkpoint commits on
still holding the lease. In-cluster config is used by default (works with a workload-identity
`ServiceAccount`); **no NTP concern** — staleness is judged by each replica's own **observedTime**
(client-go's leaderelection pattern): a replica tracks, on its own monotonic clock, how long it's
been since it last saw the Lease's `resourceVersion` change, and only takes over once `lease_duration`
has elapsed on *that* clock. The leader's `renewTime` (a wall-clock value) is written for
observability/`kubectl describe` but never read back for staleness math, so cross-host wall-clock
skew cannot cause a premature (or delayed) takeover. The state store must still be shared
(`configmap`, `s3`, `gcs`, or `azure` above) so the standby resumes from the leader's checkpoints.

The pod's dedicated ServiceAccount needs `get` and `update` scoped to the Lease name plus `create`
on `leases` in the coordinator's namespace (the Helm chart refuses to bind HA lease RBAC to the
shared `default` ServiceAccount):

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: sf2loki-lease
  namespace: sf2loki
rules:
  - apiGroups: ["coordination.k8s.io"]
    resources: ["leases"]
    resourceNames: ["sf2loki-leader"]
    verbs: ["get", "update"]
  - apiGroups: ["coordination.k8s.io"]
    resources: ["leases"]
    verbs: ["create"]
```

Bind it to the pod's dedicated ServiceAccount with a `RoleBinding`, and set `identity` (or rely on
the default `$HOSTNAME` = pod name) so each replica writes a distinct `holderIdentity`. If you pair
`k8s_lease` with a shared `state.store: file`, pre-provision an unheld Lease with
`spec.leaseTransitions: 0` so epoch fencing can verify leadership; see
[Kubernetes Lease recovery with file checkpoints](docs/deployment/high-availability.md#kubernetes-lease-recovery-with-file-checkpoints).

A production Helm chart (Deployment, ServiceAccount + the Role/RoleBinding above, probes, PDB,
resource requests/limits, optional NetworkPolicy/External-Secrets) lives in
[`deploy/helm/`](deploy/helm/) and is published as an OCI chart to
`ghcr.io/rknightion/charts/sf2loki`. Set `ha.enabled: true` + `replicaCount: 2` for the pair —
see [`deploy/helm/README.md`](deploy/helm/README.md) and the
[Kubernetes deployment docs](docs/deployment/kubernetes.md).

> **Sharp edge — `readinessProbe` vs `livenessProbe`, same trap as ECS above.** Point
> `readinessProbe` at `/readyz` (correct: the Service should only route traffic to the leader) and
> `livenessProbe` at `/healthz` (the process is alive and its event loop is responsive even while
> standing by). **Never** point `livenessProbe` at `/readyz` — the standby returns `503 standby`
> forever by design, so kubelet restart-loops it continuously and defeats failover entirely. Set
> `terminationGracePeriodSeconds` to at least `service.shutdown_grace` (default 25s) plus the app's
> own ~5s closer budget, with margin — the [Helm chart](deploy/helm/) defaults to 40s
> (`terminationGracePeriodSeconds`); raise it if you raise `shutdown_grace`.

## Development

```bash
just setup         # create the venv from the locked lockfile
just check         # full daemon-free gate
just gen           # regenerate every committed generated artifact
just image         # build the container image (requires a Docker daemon)
```

Python 3.15, managed by uv. `just check` runs the locked Ruff, ty, ast-grep and pytest checks,
plus generated-artifact drift, Helm validation and a distribution check. `just ci` adds Docker.

See [CONTRIBUTING.md](CONTRIBUTING.md) for the contribution workflow and
[SECURITY.md](SECURITY.md) for reporting vulnerabilities (privately, please).

## License

[AGPL-3.0-only](LICENSE) — free to use, modify, and self-host; if you run a modified version
as a network service, the AGPL requires you to offer its source to those users.
