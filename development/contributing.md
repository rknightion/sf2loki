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
just fmt              # format Python sources and the justfile in place
just fmt-check        # check Python and justfile formatting
just lint             # Ruff and ast-grep repository rules (no autofix)
just typecheck        # isolated ty type check across all optional extras
just test             # ast-grep rule tests + pytest (accepts an optional -k filter)
just helm-lint        # Helm render guards, helm lint and kubeconform
just dist-check       # build and verify sdist and wheel contents
just ci               # full gate plus Docker image build and smoke check (needs Docker)
just proto            # regenerate gRPC/protobuf stubs (only when proto/ changes)
just gen-config       # regenerate config.example.yaml, docs/config-reference.md and deploy/helm/values.yaml
just gen-helm-values  # regenerate only the spliced config: block in deploy/helm/values.yaml
```

For fresh cloud dev machines, `scripts/cloud-environment-setup.sh` installs the system tools.

## Ground rules

- **Tests first.** Bug fixes and features come with tests, strict TDD: write a failing test, watch
  it fail for the right reason, write the minimal code to pass, then refactor. The repo is
  test-driven and CI fails on any red.
- **`just check` must be green before a commit.** CI runs the same checks, with test coverage
  reporting. Type checking installs the optional backend SDKs in an isolated environment so it
  can resolve their types without changing what the default test environment installs.
- **Generated files are generated.** `config.example.yaml`, `docs/config-reference.md`, the
  spliced `config:` block in `deploy/helm/values.yaml`, and the proto stubs under
  `src/sf2loki/**/_generated/` are produced from source (`just gen`) - never hand-edit them.
  CI has drift gates (`just gen-check` and `tests/test_config_artifacts_drift.py`) that fail
  the build if any generated artifact is out of sync with its source.
- **No personal data or real identifiers.** Never commit credentials, org IDs, instance URLs,
  tenant IDs or email addresses. Run `python3 .github/privacy/sweep --staged` before committing
  (CI enforces the same sweep).
- **Conventional commits.** Releases are cut by
  [release-please](https://github.com/googleapis/release-please) from commit messages, so use
  `feat:`, `fix:`, `docs:`, `chore:`, `perf:`, etc. (`feat!:` or a `BREAKING CHANGE:` footer for
  majors). PR titles should follow the same convention — squash merges use them. See
  [Release Process](release-process.md) for how these map to changelog sections and version bumps.
- **No DCO / CLA.** No sign-off dance - by contributing you agree your work is licensed under the
  project licence (Apache-2.0).
- **Label discipline is a feature.** Anything that adds Loki stream labels or otherwise touches
  cardinality gets extra review scrutiny — see the [architecture docs](../docs/architecture.md).

## Reporting issues

Use [GitHub issues](https://github.com/rknightion/sf2loki/issues) for bugs and feature requests.
For security problems, use the private process in [Security](../docs/security.md) instead — never a
public issue.

Work is tracked in the repository's GitHub issues. Contributors link a pull request with
`Refs #N` (or `Task: none, <reason>` on a line of its own when there is no issue) and say how
the change was verified; never include a closing keyword such as `Closes #N` in a contributor PR
(maintainers add the closing keyword and acceptance evidence, and PRs touching `.github/workflows/`
or `.github/actions/` never carry a closing keyword). See
[`CONTRIBUTING.md`](https://github.com/rknightion/sf2loki/blob/main/CONTRIBUTING.md) for the full
rules.
