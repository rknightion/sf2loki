"""Guard the shipped standalone container defaults without a Docker daemon."""

from pathlib import Path

import yaml

_REPO = Path(__file__).resolve().parents[1]


def test_compose_limits_runtime_privileges() -> None:
    service = yaml.safe_load((_REPO / "docker-compose.yml").read_text())["services"]["sf2loki"]

    assert service["read_only"] is True
    assert "ALL" in service["cap_drop"]
    assert "no-new-privileges:true" in service["security_opt"]
    assert any(mount.split(":", 1)[0] == "/tmp" for mount in service["tmpfs"])
    assert set(service["volumes"]) == {
        "./config.docker.yaml:/etc/sf2loki/config.yaml:ro",
        "./secrets:/etc/sf2loki/secrets:ro",
        "./state:/var/lib/sf2loki",
    }


def test_image_keeps_app_root_owned_and_runtime_non_root() -> None:
    dockerfile = (_REPO / "Dockerfile").read_text()
    runtime = dockerfile.split(" AS runtime\n", 1)[1]
    (app_copy,) = [line for line in runtime.splitlines() if line.startswith("COPY --from=builder ")]

    assert app_copy.split()[-2:] == ["/app", "/app"]
    assert "--chown" not in app_copy
    assert "USER sf2loki" in runtime.splitlines()
