set shell := ["bash", "-euo", "pipefail", "-c"]
set positional-arguments

import 'semconv.just'

# Committed generated artifacts. `gen-check` compares exactly these paths.
generated := "src/sf2loki/salesforce/_generated src/sf2loki/sinks/loki/_generated config.example.yaml docs/config-reference.md deploy/helm/values.yaml"
sf_gen := "src/sf2loki/salesforce/_generated"
loki_gen := "src/sf2loki/sinks/loki/_generated"

# show the task surface
default:
    @just --list

# create/refresh .venv from the lockfile (idempotent; fails if uv.lock is stale)
setup:
    uv sync --locked

# format Python sources and this justfile in place
[group('check')]
fmt:
    uv run --locked ruff format .
    uv run --locked ruff check --fix .
    just --fmt

# verify formatting of Python sources and this justfile; never mutates
[group('check')]
[no-exit-message]
fmt-check:
    uv run --locked ruff format --check .
    just --fmt --check

# lint Python and repo conventions, no autofix
[group('check')]
[no-exit-message]
lint:
    uv run --locked ruff check --no-fix .
    uv run --locked ast-grep scan

# Resolve optional backend types without installing extras into the normal test environment.
[group('check')]
[no-exit-message]
typecheck:
    uv run --locked --all-extras --isolated ty check --error-on-warning

# run the test suite; `just test <expr>` narrows with pytest -k
[group('check')]
[no-exit-message]
test filter="":
    uv run --locked ast-grep test --skip-snapshot-tests
    uv run --locked pytest -q {{ if filter == "" { "" } else { "-k " + quote(filter) } }}

# run the same tests and write coverage.xml
[group('check')]
[no-exit-message]
test-cov:
    PYTEST_ADDOPTS="${PYTEST_ADDOPTS:+$PYTEST_ADDOPTS }--cov=sf2loki --cov-report=xml" just test

# THE GATE — everything that needs no Docker daemon. Must be green before any commit.
[group('check')]
check: fmt-check lint typecheck test gen-check helm-lint dist-check

# CI superset: check plus the image, smoke and registry drift legs, which require a Docker daemon.
[group('check')]
ci: check image smoke semconv-check

# regenerate the committed gRPC/protobuf stubs from proto/
[group('gen')]
proto:
    mkdir -p {{ sf_gen }} {{ loki_gen }}
    touch {{ sf_gen }}/__init__.py {{ loki_gen }}/__init__.py
    uv run --locked python -m grpc_tools.protoc -Iproto --python_out={{ sf_gen }} --grpc_python_out={{ sf_gen }} proto/pubsub_api.proto
    uv run --locked python -m grpc_tools.protoc -Iproto --python_out={{ loki_gen }} proto/loki_push.proto
    sed -i.bak 's/^import pubsub_api_pb2/from . import pubsub_api_pb2/' {{ sf_gen }}/pubsub_api_pb2_grpc.py
    rm -f {{ sf_gen }}/*.bak

# regenerate config.example.yaml, docs/config-reference.md and the Helm values block
[group('gen')]
gen-config:
    uv run --locked python -m sf2loki config example > config.example.yaml
    uv run --locked python -m sf2loki config reference > docs/config-reference.md
    uv run --locked python scripts/gen_helm_values.py

# regenerate ONLY the Helm chart's generated config block (subset of gen-config)
[group('gen')]
gen-helm-values:
    uv run --locked python scripts/gen_helm_values.py

# regenerate every committed generated artifact (idempotent)
[group('gen')]
gen: proto gen-config

# THE DRIFT GATE — fail if any committed generated artifact is stale
[group('gen')]
[script('bash')]
gen-check:
    set -euo pipefail
    scratch="$(mktemp -d)"
    trap 'rm -rf "$scratch"' EXIT
    mkdir -p "$scratch"/{docs,deploy/helm,scripts,"$(dirname {{ sf_gen }})","$(dirname {{ loki_gen }})"}
    cp -R proto "$scratch/proto"
    cp -R {{ sf_gen }} "$scratch/{{ sf_gen }}"
    cp -R {{ loki_gen }} "$scratch/{{ loki_gen }}"
    cp deploy/helm/values.yaml "$scratch/deploy/helm/values.yaml"
    cp scripts/gen_helm_values.py "$scratch/scripts/gen_helm_values.py"
    UV_PROJECT="$PWD" PYTHONDONTWRITEBYTECODE=1 just --justfile "$PWD/justfile" --working-directory "$scratch" gen
    for path in {{ generated }}; do
        if ! diff -qr "$path" "$scratch/$path" >/dev/null; then
            echo "$path has stale generated artifacts - run 'just gen' and commit the result" >&2
            exit 1
        fi
    done
    echo "generated artifacts are up to date"

# check the Helm chart's replica, security context and ServiceAccount contracts
[group('infra')]
[script('bash')]
helm-render-guard:
    set -euo pipefail
    # Check each security-context diagnostic without emitting the rendered manifests.
    opt_out=unsafeAllowPrivilegedSecurityContext
    failed=0
    for override in securityContext.privileged=true securityContext.allowPrivilegeEscalation=true \
        podSecurityContext.runAsNonRoot=false podSecurityContext.runAsUser=0; do
        if diagnostic=$(helm template sf2loki deploy/helm --set "$override" 2>&1 >/dev/null); then
            echo "security-context render guard did not reject $override" >&2
            failed=1
        elif [[ "$diagnostic" != *"$override"*"$opt_out=true"* ]]; then
            printf 'Expected the security-context diagnostic for %s, got:\n%s\n' "$override" "$diagnostic" >&2
            failed=1
        else
            grep -F "$override" <<< "$diagnostic"
            helm template sf2loki deploy/helm --set "$override" --set "$opt_out=true" >/dev/null
        fi
    done
    (( failed == 0 ))

    helm template sf2loki deploy/helm --set securityContext.readOnlyRootFilesystem=false >/dev/null
    helm template sf2loki deploy/helm --set podSecurityContext.runAsUser=10002 \
        --set 'securityContext.capabilities.add={NET_BIND_SERVICE}' >/dev/null
    echo "security-context render checks passed"

    if helm template sf2loki deploy/helm --set replicaCount=2 >/dev/null 2>&1; then
        echo "render guard did not fire: replicaCount>1 without ha.enabled must fail" >&2
        exit 1
    fi
    echo "render guard fired as expected"

    ha=(--set ha.enabled=true --set replicaCount=2)
    reject_default_sa() {
        local output
        if output=$(helm template sf2loki deploy/helm "${ha[@]}" "$@" 2>&1); then
            echo "HA ServiceAccount guard did not fire: $*" >&2
            return 1
        fi
        if [[ "$output" != *serviceAccount.name* || "$output" != *'shared default ServiceAccount'* ]]; then
            printf 'Expected the HA ServiceAccount diagnostic for %s, got:\n%s\n' "$*" "$output" >&2
            return 1
        fi
    }
    reject_default_sa --set serviceAccount.create=false
    reject_default_sa --set serviceAccount.create=false --set serviceAccount.name=default
    reject_default_sa --set serviceAccount.name=default
    reject_default_sa --set fullnameOverride=default

    assert_ha_sa() {
        local expected=$1 manifest subjects
        shift
        manifest=$(helm template sf2loki deploy/helm "${ha[@]}" "$@")
        subjects=$(grep -A2 -Fx 'subjects:' <<< "$manifest")
        if ! grep -Fxq -e "    name: $expected" -e "    name: \"$expected\"" <<< "$subjects" ||
            ! grep -Fxq -e "      serviceAccountName: $expected" -e "      serviceAccountName: \"$expected\"" <<< "$manifest"; then
            echo "expected the HA lease RoleBinding and Deployment to use $expected" >&2
            return 1
        fi
    }
    assert_ha_sa sf2loki
    assert_ha_sa sf2loki-external --set serviceAccount.create=false --set serviceAccount.name=sf2loki-external

    standalone=$(helm template sf2loki deploy/helm --set serviceAccount.create=false)
    if ! grep -Fxq -e '      serviceAccountName: default' -e '      serviceAccountName: "default"' <<< "$standalone" ||
        grep -Exq 'kind: (Role|RoleBinding)' <<< "$standalone"; then
        echo "expected the standalone default ServiceAccount fallback without lease RBAC" >&2
        exit 1
    fi
    echo "HA ServiceAccount render checks passed"

    assert_automount() {
        local expected=$1 account=$2 manifest
        shift 2
        manifest=$(helm template sf2loki deploy/helm "$@")
        if ! grep -Fxq "      automountServiceAccountToken: $expected" <<< "$manifest"; then
            echo "expected automountServiceAccountToken: $expected in the pod spec ($*)" >&2
            return 1
        fi
        if [[ "$account" == created ]]; then
            if ! grep -Fxq "automountServiceAccountToken: $expected" <<< "$manifest"; then
                echo "expected automountServiceAccountToken: $expected on the ServiceAccount ($*)" >&2
                return 1
            fi
        elif grep -Fxq 'kind: ServiceAccount' <<< "$manifest"; then
            echo "expected no chart-managed ServiceAccount ($*)" >&2
            return 1
        fi
    }
    assert_automount false created
    assert_automount true created "${ha[@]}"
    assert_automount true created --set config.coordinate.type=k8s_lease
    assert_automount true created --set config.state.store=configmap
    assert_automount true external --set config.coordinate.type=k8s_lease \
        --set serviceAccount.create=false --set serviceAccount.name=sf2loki-external
    assert_automount true created --set-string 'configOverride=service: {}'
    assert_automount true created --set serviceAccount.automount=true
    assert_automount false created "${ha[@]}" --set serviceAccount.automount=false
    assert_automount false created --set config.state.store=configmap --set serviceAccount.automount=false
    assert_automount false created --set-string 'configOverride=service: {}' --set serviceAccount.automount=false
    assert_automount false external --set serviceAccount.create=false --set serviceAccount.name=sf2loki-external
    assert_automount false created --set serviceAccount.automount=null

    if diagnostic=$(helm template sf2loki deploy/helm --set-string serviceAccount.automount=false 2>&1 >/dev/null); then
        echo "expected a string serviceAccount.automount to be rejected" >&2
        exit 1
    elif [[ "$diagnostic" != *'serviceAccount.automount must be a boolean or null'* ]]; then
        printf 'Expected the ServiceAccount automount diagnostic, got:\n%s\n' "$diagnostic" >&2
        exit 1
    fi
    echo "ServiceAccount automount render checks passed"

    ha_only=$(helm template sf2loki deploy/helm "${ha[@]}")
    if grep -Fq 'resources: ["configmaps"]' <<< "$ha_only"; then
        echo "expected no configmaps RBAC when state.store is not configmap" >&2
        exit 1
    fi

    cm_ha=$(helm template sf2loki deploy/helm "${ha[@]}" --set config.state.store=configmap)
    if ! grep -Fq 'resources: ["leases"]' <<< "$cm_ha" ||
        ! grep -Fq 'resources: ["configmaps"]' <<< "$cm_ha" ||
        ! grep -Fq 'resourceNames: ["sf2loki-checkpoints"]' <<< "$cm_ha" ||
        grep -Fq '"delete"' <<< "$cm_ha"; then
        echo "expected HA + configmap to render least-privilege leases and configmaps RBAC" >&2
        exit 1
    fi

    cm_standalone=$(helm template sf2loki deploy/helm --set config.state.store=configmap)
    if grep -Fq 'resources: ["leases"]' <<< "$cm_standalone" ||
        ! grep -Fq 'resources: ["configmaps"]' <<< "$cm_standalone" ||
        ! grep -Fq 'resourceNames: ["sf2loki-checkpoints"]' <<< "$cm_standalone"; then
        echo "expected standalone configmap to render configmaps-only RBAC" >&2
        exit 1
    fi

    cm_override=$(helm template sf2loki deploy/helm --set-string 'configOverride=service: {}' --set ha.checkpointConfigMapName=sf2loki-state)
    if ! grep -Fq 'resourceNames: ["sf2loki-state"]' <<< "$cm_override"; then
        echo "expected configOverride + ha.checkpointConfigMapName to scope configmaps RBAC" >&2
        exit 1
    fi

    for bad_cm in sf2loki-config sf2loki-env; do
        if helm template sf2loki deploy/helm --set config.state.store=configmap --set config.state.configmap.name="$bad_cm" >/dev/null 2>&1; then
            echo "checkpoint ConfigMap collision guard did not reject $bad_cm" >&2
            exit 1
        fi
    done
    if helm template sf2loki deploy/helm --set config.state.store=configmap --set serviceAccount.create=false >/dev/null 2>&1; then
        echo "standalone configmap RBAC did not reject shared default ServiceAccount" >&2
        exit 1
    fi
    if helm template sf2loki deploy/helm --set config.state.store=configmap --set config.state.configmap.name=cm-a --set ha.checkpointConfigMapName=cm-b >/dev/null 2>&1; then
        echo "checkpoint ConfigMap mismatch guard did not fire" >&2
        exit 1
    fi
    echo "ConfigMap checkpoint RBAC render checks passed"

# lint the Helm chart and kubeconform-validate every CI permutation with CRD schemas
[group('infra')]
[script('bash')]
helm-lint: helm-render-guard
    set -euo pipefail
    open_brace='{'
    close_brace='}'
    crd_schema="https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/${open_brace}${open_brace}.Group${close_brace}${close_brace}/${open_brace}${open_brace}.ResourceKind${close_brace}${close_brace}_${open_brace}${open_brace}.ResourceAPIVersion${close_brace}${close_brace}.json"
    helm lint deploy/helm
    validate() {
        local rendered version
        echo "helm template $*"
        rendered=$(helm template sf2loki deploy/helm "$@")
        for version in 1.21.0 1.29.0; do
            echo "kubeconform @ k8s ${version}"
            kubeconform -strict -summary \
                -kubernetes-version "$version" \
                -schema-location default \
                -schema-location "$crd_schema" <<< "$rendered"
        done
    }
    validate
    validate --set ha.enabled=true --set replicaCount=2 --set networkPolicy.enabled=true
    validate --set ha.enabled=true --set replicaCount=2 --set config.state.store=configmap --set networkPolicy.enabled=true
    validate --set config.state.store=configmap --set networkPolicy.enabled=true
    validate --set ha.enabled=true --set replicaCount=2 --set serviceAccount.create=false --set serviceAccount.name=sf2loki-external
    validate --set config.coordinate.type=k8s_lease
    validate --set externalSecrets.enabled=true --set externalSecrets.aws.region=eu-west-1 --set serviceAccount.esoName=sf2loki-eso --set secrets.create=true

# build the sdist and wheel into dist/
[group('build')]
build:
    uv build --out-dir dist

# build in scratch and assert dist contents (stubs present, tests/docs/scratch absent)
[group('build')]
[script('bash')]
dist-check:
    set -euo pipefail
    scratch="$(mktemp -d)"
    trap 'rm -rf "$scratch"' EXIT
    uv build --out-dir "$scratch"
    uv run --no-project python scripts/check_dist.py "$scratch"

# build the container image locally (requires a Docker daemon)
[group('build')]
image tag="sf2loki:dev":
    docker build -t {{ tag }} .

# assert the built image's CLI, non-root user and backend imports work (requires Docker)
[group('check')]
smoke tag="sf2loki:dev":
    docker run --rm {{ tag }} --help
    docker run --rm --entrypoint whoami {{ tag }} | grep -qx sf2loki
    docker run --rm --entrypoint python {{ tag }} -c 'import aiobotocore.session, gcloud.aio.storage, azure.storage.blob.aio, azure.identity.aio, kubernetes_asyncio'

# run the service in the foreground until interrupted (long-running; needs a config file)
[group('dev')]
run config="config.yaml":
    uv run --locked python -m sf2loki --config {{ config }}

# run the saturated-pipeline hot-path benchmark (prints timings; not in the gate)
[group('dev')]
bench:
    uv run --locked python benchmarks/bench_pipeline_hotpath.py

# drive synthetic activity through a live Salesforce DEV org (long-running; needs .env.dev)
[confirm('This writes to (and with --cleanup deletes from) a live Salesforce org. Continue?')]
[group('dev')]
activity *args="--env-file .env.dev":
    uv run --locked python scripts/generate_activity.py "$@"

# delete build output and tool caches (all reproducible by `just setup` / `just build`)
[confirm('Delete dist/, .venv/ and the Ruff and pytest caches?')]
[group('build')]
clean:
    rm -rf dist .venv .ruff_cache .pytest_cache

# GitHub issues and the rknightion Project; maintainers only (needs the tracker tools and credentials)
[group('tracker')]
[positional-arguments]
tracker *args:
    #!/usr/bin/env bash
    set -euo pipefail
    export TRACKER_REPO=rknightion/sf2loki TRACKER_PROJECT_OWNER=rknightion TRACKER_PROJECT=7
    export TRACKER_ISSUE_IDENTITY=app TRACKER_PROJECT_IDENTITY=user
    exec tracker-with-token "$@"

# print the issue a legacy board id (SFL-0001) became
[group('tracker')]
issue id:
    TRACKER_REPO=rknightion/sf2loki tracker legacy {{ quote(id) }}

alias gate := check
