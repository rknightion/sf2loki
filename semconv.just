# OpenTelemetry Weaver recipes, after docs/weaver-go in rknightion/.github. They generate Python
# and no Markdown: docs/observability/metrics.md is the metric reference.

# renovate: datasource=docker depName=otel/weaver
weaver_version := "v0.30.0@sha256:1a9837faa7794f8a69f2bfe1f79be5cf5bd0055a07d4b38b8b4ec4cb961070e2"
weaver := 'docker run --rm -u "$(id -u):$(id -g)" -e HOME=/tmp -v "' + justfile_directory() + ':/src" -w /src/telemetry "otel/weaver:' + weaver_version + '"'

# Check the telemetry registry and regenerate src/sf2loki/obs/_generated.
[group('gen')]
semconv:
    mkdir -p "{{ justfile_directory() }}/src/sf2loki/obs/_generated"
    {{ weaver }} registry check -r registry
    {{ weaver }} registry generate -r registry -t templates python /src/src/sf2loki/obs/_generated

# Fail if the telemetry registry is invalid or the generated Python constants drifted from it.
[group('check')]
[no-exit-message]
semconv-check:
    #!/usr/bin/env bash
    set -euo pipefail
    tools_dir="{{ justfile_directory() }}/.tools"
    mkdir -p "$tools_dir"
    out=$(mktemp -d "${tools_dir}/semconv-check.XXXXXX")
    trap 'rm -rf "$out"' EXIT
    {{ weaver }} registry check -r registry
    {{ weaver }} registry generate -r registry -t templates python "/src/.tools/$(basename "$out")/python"
    diff -u "{{ justfile_directory() }}/src/sf2loki/obs/_generated/semconv.py" "$out/python/semconv.py"
    echo "semconv: generated files are current"