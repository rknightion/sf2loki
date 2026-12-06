# src/sf2loki/sources

Producers implementing the `Source` protocol (`base.py`). `docs/sources/index.md` carries the
per-source design.

## Category normalisation lives in `overlap.py`

Salesforce exposes one category through up to three channel names (`/event/LoginEventStream`,
`LoginEvent`, EventLogFile `Login`). An identifier normalises to its canonical category by stripping
the channel suffix (`EventStream` / `EventStore` / `Event`, longest first) and lowercasing, and
`_basename` takes the last path segment first. `_CATEGORY_ALIASES` holds the exceptions
where the stem does not already match (`LoginHistory` -> `login`). A new object or topic that does
not auto-normalise gets an alias there, never a special case elsewhere: an identifier that
normalises to a category of its own silently bypasses the guard and double-ingests.

## The startup guard and the discovery filter are two separate mechanisms

`check_overlap` sees only EXPLICIT entries. `PubSubSource.resolve_topics()` drops the `"*"` marker,
and wildcard-discovered channels do not exist at startup.

Wildcards (`pubsub.topics: ["*"]`, `eventlogfile.event_types: ["*"]`) discover channels at runtime
(`MetadataClient.list_event_stream_topics`; a `GROUP BY EventType` SOQL for EventLogFile),
re-checked each poll or reconnect, so new Salesforce-side channels appear with no config change.
Discovery failure is non-fatal and falls back to the explicit entries.

`app.py` hands each wildcard source the categories the OTHER enabled sources own
(`owned_categories` on Pub/Sub, `exclude_categories` on EventLogFile), and discovered channels in
those categories are dropped at discovery time. Explicit entries are never filtered this way, since
the startup guard already validated them and the operator was explicit. `sources.allow_overlap:
true` empties both sets as well as bypassing the guard. Both log each skip at INFO with the
category that another source owns; EventLogFile logs once per type per process (not per poll).

## Multi-org wrapping (`org_adapter.py`)

Under `orgs:`, each inner source is wrapped in `OrgSource`, which merges the `org` label plus that
org's `sf_org_id` and `environment` into every entry and rewrites checkpoint keys to
`org=<name>:<key>` through `state/org_view.py`. Two parts are deliberate: the inner source's `name`
stays unprefixed so `source` and `org` remain orthogonal label dimensions for dashboards, and a
single-org config never constructs an `OrgSource` at all, keeping that path bit-identical to the
single-org behaviour.

## Managed Pub/Sub cursors (`managed_cursor.py`)

Only a record delivered to Loki or archived advances a managed cursor, and a commit never passes
an earlier undelivered record. The prefix rule in `ManagedCursor.acknowledge` enforces the
second half, so a keepalive (checkpoint-only token) is acknowledged whatever its flush's outcome:
it has no record to lose, and the prefix keeps it behind a held one. A held cursor never clears
on its own connection; `PubSubSource` ends that connection after a bounded wait so Salesforce
replays from the last commit.
