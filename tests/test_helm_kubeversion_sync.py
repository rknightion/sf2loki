"""Keep Helm chart kubeVersion floor aligned with CI and local kubeconform validation."""

from __future__ import annotations

import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


def _declared_kube_floor() -> str:
    chart = yaml.safe_load((ROOT / "deploy/helm/Chart.yaml").read_text(encoding="utf-8"))
    kube_version = str(chart["kubeVersion"])
    match = re.search(r">=\s*(\d+\.\d+\.\d+)", kube_version)
    assert match is not None, f"expected >=X.Y.Z floor in kubeVersion, got {kube_version!r}"
    return match.group(1)


def _justfile_recipe(name: str) -> str:
    lines = (ROOT / "justfile").read_text(encoding="utf-8").splitlines()
    start = next(
        i for i, line in enumerate(lines) if re.match(rf"^{re.escape(name)}\b[^:]*:", line)
    )
    body = [lines[start]]
    for line in lines[start + 1 :]:
        if line and not line[0].isspace():
            break
        body.append(line)
    return "\n".join(body)


def test_helm_validation_covers_declared_kube_floor() -> None:
    floor = _declared_kube_floor()

    ci = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8"))
    ci_versions = str(ci["jobs"]["helm-chart"]["with"]["kubernetes-versions"]).split()
    assert floor in ci_versions, (
        f"CI helm-chart job validates {ci_versions}, missing Chart.yaml floor {floor}"
    )

    helm_lint_body = _justfile_recipe("helm-lint")
    assert floor in re.findall(r"\b\d+\.\d+\.\d+\b", helm_lint_body), (
        f"justfile helm-lint recipe does not validate Chart.yaml floor {floor}"
    )
