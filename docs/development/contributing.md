# Contributing

sf2loki is a small project with a strict green bar — the workflow below keeps it that way.

## Dev setup

Requirements: Python 3.15, [uv](https://docs.astral.sh/uv/),
[just](https://github.com/casey/just), Helm, and kubeconform.

```bash
just setup   # uv sync --locked — create the venv from the lockfile
just check   # full daemon-free gate; CI enforces the same checks
```

Useful extras:

```bash
just fmt         # format Python sources and the justfile in place
just fmt-check   # check Python and justfile formatting
just test        # pytest only
just lint        # Ruff and repository conventions (just fmt-check covers formatting)
just proto       # regenerate gRPC/protobuf stubs (only when proto/ changes)
just gen-config  # regenerate config.example.yaml + docs/config-reference.md
```

## Ground rules

- **Tests first.** Bug fixes and features come with tests, strict TDD: write a failing test, watch
  it fail for the right reason, write the minimal code to pass, then refactor. The repo is
  test-driven and CI fails on any red.
- **`just check` must be green before a commit.** CI runs the same checks, with test coverage
  reporting. Type checking installs the optional backend SDKs in an isolated environment so it
  can resolve their types without changing what the default test environment installs.
- **Generated files are generated.** `config.example.yaml`, `docs/config-reference.md`, and the
  proto stubs under `src/sf2loki/**/_generated/` are produced from source (`just gen`) — never
  hand-edit them. CI has drift gates that fail the build if a generated file is out of sync with its
  source (the Pydantic config model, or `proto/`).
- **Conventional commits.** Releases are cut by
  [release-please](https://github.com/googleapis/release-please) from commit messages, so use
  `feat:`, `fix:`, `docs:`, `chore:`, `perf:`, etc. (`feat!:` or a `BREAKING CHANGE:` footer for
  majors). PR titles should follow the same convention — squash merges use them. See
  [Release Process](release-process.md) for how these map to changelog sections and version bumps.
- **No DCO / CLA.** No sign-off dance — by contributing you agree your work is licensed under the
  project license (AGPL-3.0-only).
- **Label discipline is a feature.** Anything that adds Loki stream labels or otherwise touches
  cardinality gets extra review scrutiny — see the [architecture docs](../architecture.md).

## Reporting issues

Use [GitHub issues](https://github.com/rknightion/sf2loki/issues) for bugs and feature requests.
For security problems, use the private process in [Security](../security.md) instead — never a
public issue.

Work is tracked in the repository's GitHub issues; a pull request says how it relates to one (`Closes #N`
with the acceptance evidence table, `Refs #N`, or `Task: none, <reason>`).
