"""The `--api-versions` flags this chart declares for its default render (ADR-0806).

`autoscaling.keda.enabled` defaults true (QU6), so the default render reaches the
KEDA render check, and `.Capabilities.APIVersions.Has` is false offline for every
CRD-backed group. `chart/ci/api-versions.txt` is the declaration every shared gate
reads (`helm-lint`, `d80_portability.py`, `service_immutable.py`, `trivy_gate.py`);
this reads the same file, so the suite renders what those gates render. One group
per line, `#` to the end of a line is a comment.

`test_render_checks.py` does NOT use this: its red and green cases build their
own `--api-versions` on purpose, and a declared group added behind their back
would turn a red case green.
"""

from __future__ import annotations

from pathlib import Path


def declared_api_versions(chart: Path) -> tuple[str, ...]:
    """`--api-versions <group>` for each group `chart/ci/api-versions.txt` lists."""
    path = chart / "ci" / "api-versions.txt"
    if not path.is_file():
        return ()
    groups = [line.split("#", 1)[0].strip() for line in path.read_text().splitlines()]
    return tuple(part for group in groups if group for part in ("--api-versions", group))
