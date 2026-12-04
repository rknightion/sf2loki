# Release Process

Releases are automated with **release-please** and GitHub Actions — there is no manual version
bump or tag step.

## How releases work

1. **release-please runs on every push to `main`** (workflow:
   [`.github/workflows/release-please.yml`](https://github.com/rknightion/sf2loki/blob/main/.github/workflows/release-please.yml))
   and opens/updates a release PR based on Conventional Commits since the last release.
2. The release PR updates:
   - `CHANGELOG.md`
   - `pyproject.toml` (version bump)
   - `uv.lock` (matching project version so locked CI can run)
   - `.release-please-manifest.json` (current released version)
3. **Merging the release PR** creates a Git tag (format `vX.Y.Z` — `include-v-in-tag: true`) and a
   GitHub Release.
4. A release (`release_created`) then runs **`docker-release`**, which builds, signs and publishes
   the multi-arch container image to `ghcr.io/rknightion/sf2loki` with the new semver tag plus
   `:latest`, through the local reusable `publish.yml` workflow. An ordinary push to `main` that
   doesn't trigger a release publishes a rolling `:main` edge image instead (see
   [Installation](../installation.md#docker-docker-compose)). Nothing is published to PyPI.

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

## Notes

- Release-please's own commit/PR author needs a PAT (`RELEASE_PLEASE_TOKEN`), not the default
  `GITHUB_TOKEN` — a bot-authored release PR needs a non-default-token author for CI to run without
  manual approval.
- Configuration lives in `release-please-config.json`; the manifest tracking the current released
  version is `.release-please-manifest.json`. Avoid hand-editing either — let the release-please
  flow keep tags, the manifest, and the changelog consistent.
- See [Security](../security.md) for how release artifacts (container image) relate
  to the project's supported-versions policy.
