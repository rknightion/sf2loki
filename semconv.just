# OpenTelemetry Weaver recipes, after docs/weaver-go in rknightion/.github. They generate Python
# and no Markdown: docs/observability/metrics.md is the metric reference.

# renovate: datasource=docker depName=otel/weaver
weaver_version := "v0.30.0@sha256:1a9837faa7794f8a69f2bfe1f79be5cf5bd0055a07d4b38b8b4ec4cb961070e2"
weaver := 'docker run --rm -u "$(id -u):$(id -g)" -e HOME=/tmp -v "' + justfile_directory() + ':/src" -w /src/telemetry "otel/weaver:' + weaver_version + '"'

# Weaver uses the same clone error heading for bad refs and transport failures,
# and can wrap the heading and cause onto different lines. Retry only the latter.
weaver_retry := '''
weaver_retry() (
    log=$(mktemp)
    trap 'rm -f "$log"' EXIT
    for attempt in 1 2 3; do
        if "$@" > "$log" 2>&1; then
            cat "$log"
            exit
        else
            status=$?
        fi
        cat "$log" >&2
        if [ "$attempt" -eq 3 ] ||
            ! grep -Fq 'Git error occurred while cloning' "$log" ||
            ! grep -Eq 'An I/?O error occurred when talking to the server' "$log"; then
            exit "$status"
        fi
        printf 'Weaver registry clone failed (attempt %s/3); retrying in %ss\n' "$attempt" "$attempt" >&2
        sleep "$attempt"
    done
)
'''

# Check the telemetry registry and regenerate src/sf2loki/obs/_generated.
[group('gen')]
semconv:
    #!/usr/bin/env bash
    set -euo pipefail
    {{ weaver_retry }}
    mkdir -p "{{ justfile_directory() }}/src/sf2loki/obs/_generated"
    weaver_retry {{ weaver }} registry check -r registry
    weaver_retry {{ weaver }} registry generate -r registry -t templates python /src/src/sf2loki/obs/_generated

# Fail if the telemetry registry is invalid or the generated Python constants drifted from it.
[group('check')]
[no-exit-message]
semconv-check:
    #!/usr/bin/env bash
    set -euo pipefail
    {{ weaver_retry }}
    tools_dir="{{ justfile_directory() }}/.tools"
    mkdir -p "$tools_dir"
    out=$(mktemp -d "${tools_dir}/semconv-check.XXXXXX")
    trap 'rm -rf "$out"' EXIT
    weaver_retry {{ weaver }} registry check -r registry
    weaver_retry {{ weaver }} registry generate -r registry -t templates python "/src/.tools/$(basename "$out")/python"
    diff -u "{{ justfile_directory() }}/src/sf2loki/obs/_generated/semconv.py" "$out/python/semconv.py"
    echo "semconv: generated files are current"
