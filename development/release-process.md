# Release Process

Releases are automated with **release-please** and GitHub Actions — there is no manual version
bump or tag step.

## How releases work

1. **release-please runs on pushes to `main`** (workflow:
   [`.github/workflows/release-please.yml`](https://github.com/rknightion/sf2loki/blob/main/.github/workflows/release-please.yml),
   ignoring `.github/**` and Renovate config files) and opens/updates a release PR based on
   Conventional Commits since the last release.
2. The release PR updates:
   - `CHANGELOG.md`
   - `pyproject.toml` and `src/sf2loki/__init__.py` (version bump)
   - `deploy/helm/Chart.yaml` (`version` and `appVersion`)
   - `docs/deployment/kubernetes.md` (Helm chart `--version` pins)
   - `uv.lock` (matching project version so locked CI can run)
   - `.release-please-manifest.json` (current released version)
3. **Merging the release PR** creates a Git tag (format `vX.Y.Z` - `include-v-in-tag: true`) and a
   GitHub Release.
4. A release (`release_created`) then runs **`publish.yml`**, which builds, Trivy-scans across
   `linux/amd64` and `linux/arm64` (uploading SARIF), cosign-signs, generates SBOMs and SLSA
   build-provenance attestations, and publishes:
   - the multi-arch container image to `ghcr.io/rknightion/sf2loki` with the semver tag plus
     `:latest`, and
   - the cosign-signed Helm OCI chart to `ghcr.io/rknightion/charts/sf2loki` at the semver tag
     (attached to the GitHub Release).

   An ordinary push to `main` that does not trigger a release publishes a rolling `:main` edge
   image and a `0.0.0-main.<ts>.<sha>` Helm chart snapshot instead (see
   [Installation](../docs/installation.md#docker-docker-compose)); `merge_group` runs build-only
   validation. Nothing is published to PyPI.

5. **Release candidates are automatic.** Every push to `main` that passes `ci-success` also cuts a
   `vX.Y.Z-rc.N` prerelease via `auto-rc.yml`, where `X.Y.Z` is the version release-please is
   already staging in its open release PR. It publishes the same image and chart as a stable
   release, tagged with the RC version. It never writes to the changelog and never touches the
   release PR — release-please stays the single owner of both.

   RC images never take `:latest`; `container-publish` suppresses it for any tag containing `-`.
   `helm` only offers an RC under `--devel`.

6. **`release: ready`** on the release PR arms GitHub auto-merge, so it merges itself once
   `ci-success` goes green rather than sitting red unnoticed.

## Conventional commit types → changelog sections

Configured in [`release-please-config.json`](https://github.com/rknightion/sf2loki/blob/main/release-please-config.json):

| Commit type | Changelog section | Visible? |
|---|---|---|
| `feat` | Features | yes |
| `fix` | Bug Fixes | yes |
| `perf` | Performance Improvements | yes |
| `refactor` | Code Refactoring | yes |
| `deps` | Dependencies | yes |
| `docs` | Documentation | yes |
| `build` | Build & CI | yes |
| `chore` | Miscellaneous | hidden |
| `ci` | CI/CD | hidden |
| `test` | Tests | hidden |
| `style` | Styles | hidden |

A `feat!:` prefix or a `BREAKING CHANGE:` footer on any commit type triggers a major version bump
regardless of the type's normal section.

## Manual trigger

The **Release Please** workflow also runs on `workflow_dispatch`, so you can open or refresh the
release PR by hand from the Actions tab without waiting for the next push to `main`.

## Documentation sync

Pushes to `main` that touch `docs/**` or `docs.toml` (or manual `workflow_dispatch`) run
[`.github/workflows/trigger-docs-sync.yml`](https://github.com/rknightion/sf2loki/blob/main/.github/workflows/trigger-docs-sync.yml),
which mints a short-lived GitHub App token from the OpenBao broker (`permission-set: docs-sync`,
`role: docs-sync-sf2loki`) and dispatches a `docs-update` event to `m7kni/m7kni-net-site` to
rebuild and deploy `https://m7kni.io/sf2loki/`. A daily 06:00 UTC hub rebuild acts as a backstop.

## Notes

- Release-please authenticates with a short-lived, repo-scoped GitHub App installation token minted
  from the OpenBao broker (`rknightion/.github/.github/actions/broker-token`,
  `permission-set: release-please-sf2loki` via OIDC + Tailscale WIF) rather than `GITHUB_TOKEN` or
  a stored PAT, so release PRs trigger CI without manual approval.
- Configuration lives in `release-please-config.json`; the manifest tracking the current released
  version is `.release-please-manifest.json`. Avoid hand-editing either — let the release-please
  flow keep tags, the manifest, and the changelog consistent.
- See [Security](../docs/security.md) for how release artifacts (container image) relate
  to the project's supported-versions policy.
