# Security

## Reporting a vulnerability

Report vulnerabilities **privately** via GitHub Security Advisories:
[Report a vulnerability](https://github.com/rknightion/sf2loki/security/advisories/new)
("Security" tab → "Report a vulnerability"). Do **not** open a public issue for anything
security-sensitive.

You should get an acknowledgement within a few days. Include enough detail to reproduce — config
shape, versions, logs with secrets redacted.

## Supported versions

| Version | Supported |
|---|---|
| Latest release | yes |
| `main` (edge container tag, `:main`) | yes — fixes land here first |
| Older releases | no — upgrade to the latest release |

## Container runtime privileges

The shipped Compose service and Helm chart run as non-root UID `10001`, with a
read-only root filesystem, all Linux capabilities dropped and privilege escalation
disabled. The image also keeps `/app` root-owned, independently of those runtime
settings. In both deployments, checkpoint state and `/tmp` need writable mounts;
config and secrets do not. See [deployment guidance](deployment/index.md#docker-docker-compose)
for spool sizing and migration. Removing these protections is an operator decision,
not a requirement for EventLogFile ingestion.

## Data handling

### Credentials and tokens

sf2loki handles Salesforce credentials (a JWT-bearer private key or a client-credentials consumer
secret), Loki and OTLP tokens (including per-org `orgs[].sink.auth_token_file` entries), and
optional storage or transform secrets (`sources.transform_salt_file`, `state.gcs.service_file`,
`coordinate.gcs_lease.service_file`, `state.azure.connection_string_file`). All of these are
secrets in scope for the reporting process above:

- Credentials are injected from `*_file` paths (mounted read-only, e.g. `salesforce.private_key_file`,
  `sink.loki.auth_token_file`) or `${ENV}` interpolation at config load — never inlined as plain
  config values by convention, and a missing or unreadable secret is fatal at startup rather than
  silently skipped.
- Secrets are never written to logs, error messages, or generated config artifacts
  (`config.example.yaml`, `docs/config-reference.md`, the JSON schema) — those describe shapes and
  keys, never values.
- The container mounts secret files read-only and runs as a non-root user (uid `10001`); the
  secret files themselves must be readable by that uid — see
  [Troubleshooting](troubleshooting.md#the-container-crash-loops-with-a-permission-error-on-startup).
- `.env*`, `*.key`, `*.crt`, and `secrets/` are gitignored **and** `.dockerignore`d so they can
  never be baked into a locally built image.

### Health endpoints

`/healthz`, `/readyz` and `/statusz` share an unauthenticated listener. The status endpoint
is enabled by default. It reports operational counts but no credentials, endpoint addresses,
org names, checkpoint keys or checkpoint values. Keep the listener on a trusted network and
out of public ingress. The shipped `docker-compose.yml` publishes the port on loopback. Set
`service.status_endpoint: false` if callers of the probe port should not see runtime status;
liveness and readiness are unchanged.

### PII in ingested data

sf2loki ships **opt-in** compliance controls for the Salesforce data it forwards to Loki:
declarative PII transforms (hash / mask / drop field / drop row / regex) and deterministic
per-type sampling. These are off by default — enabling them is the operator's responsibility based
on what event types and fields are in scope for their org. See
[PII Redaction & Sampling](sources/pii-and-sampling.md) for the full transform reference and
recipes.

## License obligations

sf2loki is licensed [AGPL-3.0-only](https://github.com/rknightion/sf2loki/blob/main/LICENSE) — free
to use, modify, and self-host. The AGPL's network-use clause applies: if you run a **modified**
version of sf2loki as a network service (including as a hosted/managed offering), you must offer
the modified source to the users of that service. Running an unmodified build (including the
published container image) carries no source-offer obligation beyond the license text itself.
