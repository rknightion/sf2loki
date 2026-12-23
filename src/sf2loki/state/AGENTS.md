# src/sf2loki/state

The `CheckpointStore` seam (`base.py`: `load` / `commit`, keyed per source stream) with five
backends, plus `org_view.py` for multi-org key namespacing.

## Every backend is a compare-and-swap, by a different primitive

- `file_store.py` (the default): atomic tmp-then-rename, plus an exclusive `flock` on a
  `<state file>.lock` sidecar held for the process's lifetime, so a second instance pointed at the
  same file fails fast with `StateFileLockError` instead of double-ingesting. `build_store` passes
  `exclusive_lock=False` when a real coordinator is configured: the lease is the exclusivity
  mechanism there, cross-host flock is meaningless, and an old leader that is dead to the lease but
  still alive on the box would crash-loop the newly promoted one. A corrupt or truncated file
  raises `StateFileCorruptError` naming the recovery step, never silently discarded.
- `s3_store.py` (needs the `sf2loki[s3]` extra): the whole document at one bucket/key, committed
  with `If-Match` on the ETag (`If-None-Match: *` for the first write), so a concurrent writer gets
  `StateStoreConflictError` rather than clobbering.
- `gcs_store.py` (needs the `sf2loki[gcs]` extra): same whole-document shape, but the CAS is a GCS
  generation precondition (`ifGenerationMatch: "0"` first, then the current generation). It imports
  `StateStoreConflictError` from `_object_store` rather than redefining it. Load is `download_metadata`
  (for the generation) then `download` (for the body), and the `upload` kwarg is `parameters=`, not
  `params=`.
- `azure_store.py` (needs the `sf2loki[azure]` extra): same whole-document shape on a single block
  blob with `If-None-Match: *` / `If-Match` ETag preconditions and a `sf2loki_write_id` metadata
  tag to reconcile lost acknowledgements after transient errors.
- `configmap_store.py` (needs the `sf2loki[k8s]` extra): whole JSON document under
  `data["state.json"]` of one Kubernetes ConfigMap, using `create` then `replace` with
  `metadata.resourceVersion` CAS and a `sf2loki.io/write-id` annotation for lost-ack
  reconciliation. Concurrent commits are coalesced over `batch_interval` (default `750ms`, `0s`
  for immediate writes) so multi-org deployments do not hammer the API server and etcd; every
  caller still waits for API acknowledgement. Same-key updates serialize across batches, per-entry
  checks enforce the 900 KiB cap under the 1 MiB ConfigMap limit without failing sibling entries,
  and ConfigMaps with unexpected keys or `binaryData` are refused rather than overwritten.

All remote stores import their client library lazily inside the default client/adapter factory, so
the modules stay importable and unit-testable with an injected fake and no extra installed.
`build_store` therefore has to check the extra itself, and for GCS it checks the bare top-level
name `find_spec("gcloud")`: `find_spec("gcloud.aio.storage")` imports the parent and RAISES when
the extra is absent, bypassing the friendly error.

## Fencing hooks are duck-typed, not on the protocol

All five stores implement `set_fence(...)`; only `file_store.py` implements `set_epoch(...)`, the
durable epoch fence that gives the CAS-less shared file store what the remote stores get from an
ETag, generation, or `resourceVersion`. `app.py` wires whichever the active coordinator offers via
`getattr`. Neither is declared on the `CheckpointStore` protocol. `../coordinate/AGENTS.md` owns
the leadership contract behind them.

## Multi-org key namespacing (`org_view.py`)

`OrgCheckpointView` prefixes every key with `org=<name>:` so two orgs sharing one store never
collide. The FIRST configured org additionally falls back to the unprefixed legacy key on a load
miss, so a deployment upgraded from single-org to multi-org resumes from its existing state and
migrates forward on the next commit. That fallback is the migration path, not dead code.
