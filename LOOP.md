# Loop: sf2loki
tier: guarded
gate: just check
ci-required: ci-success
ci-budget: 5m
grafana-stack: rkaidev
tracker: github
landing: pr

Issues are public: no org ID, instance URL, tenant ID, email address or token in any issue, pull request or
doc. Write the shape, not the instance. Run `just` with stdin from `/dev/null`.

The tracker working model is `~/repos/agent-docs/docs/github-tracker.md` (maintainers only).

## Focused proof

Dispatch once for the pushed test-only comparator and once for the fix, with the same
selector. `run_pattern` takes a pytest `-k` expression. Check that the comparator
failed for the expected reason and the fix passed.

```sh
gh workflow run red-proof.yml -f ref="$sha" -f package=tests/test_deadletter.py -f run_pattern=test_round_trip_keeps_the_shaped_entry
```

## Queue

- A charter selects among ready issues by kind, area, milestone and priority (`p1` to `p3`).
  Never queue a `needs-owner` or `needs-triage` issue, or the Renovate Dependency
  Dashboard (#10).
- A queue row names the issue as `#N`. A legacy board id (`SFL-0001`) resolves with `just issue <ID>`;
  `.github/tracker/id-map.json` is the map.

## Credentials

- The DEV Salesforce org credentials sit in the gitignored `.env.dev`, with `secrets/` (`server.key`,
  `client-secret`, `loki-token`, group 10001, mode 640) and `state/` (owner uid 10001, mode 770). The
  source of truth is the owner's credentials tree under `salesforce/sf2loki-dev/`: `admin.env` (the UI
  admin login), `eca.env` (consumer key and secret, integration username, org id), `server.key` /
  `server.crt`, and `config.all-sources.yaml`. The Grafana dev stack is gcx context `rkaidev`; the push
  token is scoped to `logs:write` and `metrics:write` on that stack only. All of this belongs to the
  root: a lane does no live validation.
- The org is a Developer Edition (production org type, not a sandbox) with a My Domain login URL. It has
  Real-Time Event Monitoring: every Event Manager stream and its storage are on, Event Log File
  generation, Login Forensics, Transaction Security, Lightning Logger events and Test Threat Detection
  (beta) are on. It has no "View Real-Time Event Monitoring Data" permission; the integration user reads
  the stored events through View All Data. The DEV org produces both Hourly and Daily Event Log Files.
  Before a live check, verify rows exist for the interval and event types under test.
- Auth: one External Client App, `sf2loki`, with JWT bearer (certificate uploaded) and client
  credentials both enabled, scopes `api`, `refresh_token` and `openid`, permitted users "admin
  approved" through the `sf2loki_Integration` permission set, client credentials Run As the integration
  user, and a 12-hour session timeout on the app policy. The integration user has a full Salesforce
  licence on the Minimum Access profile plus `sf2loki_Integration`. Re-authenticate by minting a token
  with either flow from `eca.env`; nothing interactive is needed. To change the app, edit it through the
  Metadata API (`ExtlClntApp*` types) or the admin UI login.
- Fixtures for every source: custom object `sf2loki_Audit__c` (polled on `CreatedDate`, CDC on), custom
  platform event `/event/sf2loki_Test__e`, CDC on Account, Contact, Opportunity, Case and the custom
  object, custom channel `/data/sf2loki_Channel__chn` (Account and Case), the `sf2loki` report and
  dashboard folders, and Apex class `Sf2lokiActivity` scheduled at :02, :17, :32 and :47 each hour. Each
  run writes an audit row, publishes the platform event, touches an Account and logs debug lines. The
  `sf2loki` debug level has TraceFlags on the integration and admin users that expire after about 24
  hours; renew them before an ApexLog test.
- `SF2LOKI_TAG=main docker compose --env-file .env.dev up` runs the committed `config.docker.yaml`
  (JWT, Pub/Sub `"*"`, Hourly ELF). `config.all-sources.yaml` adds client credentials, the custom
  channels, every polled object and ApexLog; mount it with its own state directory. Run `doctor` as
  `--config <path> doctor` (#466). `just activity` writes to the org, so ask first.

## Live validation

- The root may prove a fix live whenever an acceptance criterion needs it, without asking: run
  `ghcr.io/rknightion/sf2loki:main` or an image built from a lane branch (`just image`) against
  the DEV org, pushing to rkaidev, and read the result back from Loki and Prometheus there.
- Each run starts clean: its own state directory under its run folder (owner uid 10001, like `state/`) and its own
  `environment` label (`loop-<run folder>`), so its checkpoints and Loki streams never mix with
  an earlier run's. A fresh state directory starts every source from its `lookback`. Stop and
  remove the run's containers at closeout.
- The scheduled Apex job is the baseline traffic; leave it running. Renew the TraceFlags before an
  ApexLog check, and confirm EventLogFile rows exist before an EventLogFile check.
- Live evidence in a pull request or issue is counts, query shapes and log lines with identifiers
  removed, never the org, instance or stack.

## Traps

- Never pin a bug: a test pins current intended behaviour. If writing one shows production code is
  wrong, land the fix first, then pin post-fix behaviour.
- Tests use deterministic synchronization (the fake-clock and event patterns in `tests/conftest.py`),
  never real-time sleeps.
- Validate a task's premise against current code before implementing; its `file:line` references
  drift. If the work already landed or the premise is wrong, say so in the task notes and close it.
- No breaking default change (compose `read_only`, a ServiceAccount automount flip, a Helm default)
  without a recorded decision and the changelog line spelled out.
- Coverage numbers are evidence, not the goal: a task closes on named behaviours pinned. A security
  task is not fixed by re-running a scanner (zizmor, CodeQL, actionlint, Scorecard already run in CI).
- A feature is not done without its docs page and, for an operator-visible failure mode, `doctor`
  support.
- Commit-after-push is the invariant: any path that advances a checkpoint without having pushed is
  guilty until proven otherwise (Loki ingest is not correctable after the fact). Readiness can report
  ready through a silent stall, and a check that cannot go red is a defect.
- Static labels take precedence over per-entry labels, so a deployment-wide label in multi-org mode
  overwrites the per-org identity from `OrgSource`, permanently once Loki bakes it into the stream.
- Config accepts nonsense and fails late: a blank secret counts as present and shadows `*_file`;
  `token_ttl` below the refresh skew re-mints on every API call.
- Frozen seams: the `Source`, `Sink`, `CheckpointStore` and `Coordinator` protocols in
  `src/sf2loki/*/base.py`, and the Loki label allowlist (`ALLOWED_LABELS`, where structured metadata
  is the escape hatch). Single-instance-by-default stands.
- A `#NN` below 156 in older history is a deleted GitHub issue from before the board; resolve it with
  `jq '.[] | select(.number == 86)' archive/issues-dump.json`, never by guessing. Issues numbered 248 and
  up are live. A legacy `SFL-NNNN` id resolves with `just issue`.

## Mutexes

- `src/sf2loki/app.py` and `src/sf2loki/config.py` are the contention points: one owning lane each,
  never two `config.py` lanes at once, and the `app.py` lane goes last so it absorbs seam changes.
- `just gen-config` rewrites `config.example.yaml`, `docs/config-reference.md` and the Helm values
  block together (`tests/test_config_artifacts_drift.py` gates it): one lane regenerates, at the end.
- The DEV Salesforce org (one API budget, one set of Pub/Sub replay positions), the Grafana dev stack
  and `deploy/grafana/**` (hand-authored, no drift gate) are exclusive, root only.
