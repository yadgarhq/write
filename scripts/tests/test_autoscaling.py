"""THE SCALED OBJECT THIS CHART RENDERS, and what keeps its group one with the check.

THE COUNTERPART OF `test_render_checks.py`, AND THE SPLIT IS THE REFERENCE'S. In
`yadgarhq/iam-db` the render-check harness is one file and the gates that read the
chart's own rendered objects are another (`test_mariadb.py`); this file is that
second half, copied from it (ADR-0679) with the MariaDB CR replaced by the
ScaledObject and the engine-contract gates — which have no counterpart here —
dropped rather than reimagined.

WHAT IT CARRIES THAT `test_render_checks.py` CANNOT. Two things, and both are about
this chart rather than about the construction:

  - THE OBJECTS EACH MODE RENDERS, against literals (QU6). With
    `autoscaling.keda.enabled` true (the default) the chart renders one KEDA
    ScaledObject on the backlog gauge and no HPA (ADR-1702 QQ7); with it false, no
    ScaledObject and one fixed-size `autoscaling/v2` HPA (ADR-0483). Both modes keep
    the PodDisruptionBudget.
  - THE ONE SOURCE FOR THE GROUP-AND-VERSION STRING. The string is a literal in
    `templates/render-checks.yaml`, because the harness reads the invocation's
    arguments off the template, and it is recorded a second time in `values.yaml`
    beside the toggle. Two files hold it and this is the gate that keeps them one.

EVERY NUMBER HERE IS A LITERAL. A number derived from the thing under test agrees
with whatever that thing happens to be and detects nothing.

Run: python3 -m pytest scripts/tests/ -q
"""

from __future__ import annotations

import json
from pathlib import Path

import yaml

from test_render_checks import (
    CHART,
    CHART_NAME,
    EXPECTED_CHECKS,
    REPO,
    declared_checks,
    objects,
    render,
)

# ── THE NUMBERS, WRITTEN DOWN ────────────────────────────────────────────────

# What this chart renders at its OWN defaults: KEDA on (plan QU6, values `true`).
EXPECTED_DEFAULT_KINDS = {
    "Deployment": 1,
    "PodDisruptionBudget": 1,
    "ScaledObject": 1,
    "Service": 1,
    "ServiceAccount": 1,
}

# With `autoscaling.keda.enabled` false: the ScaledObject gives way to the HPA.
EXPECTED_KEDA_OFF_KINDS = {
    "Deployment": 1,
    "HorizontalPodAutoscaler": 1,
    "PodDisruptionBudget": 1,
    "Service": 1,
    "ServiceAccount": 1,
}

KEDA_API_VERSION = "keda.sh/v1alpha1"
KEDA_KIND = "ScaledObject"
BACKLOG_GAUGE = "yadgar_queue_oldest_ready_age_seconds"

# The group-and-version string the render check names, recorded in `values.yaml`
# beside the toggle so an operator upgrade that moved the version turns the check red
# rather than silently weakening it.
RECORDED_GROUP_PATH = ("autoscaling", "keda", "apiVersion")

KEDA_FLAGS = ("--api-versions", KEDA_API_VERSION)
KEDA_OFF = ("--set", "autoscaling.keda.enabled=false")


def chart_values(chart: Path = CHART) -> dict:
    """`values.yaml` parsed. Used ONLY where the values file is itself the subject."""
    return yaml.safe_load((chart / "values.yaml").read_text())


def ci_values(chart: Path = CHART) -> dict:
    return yaml.safe_load((chart / "ci" / "values.yaml").read_text())


def rendered(*arguments: str) -> list[dict]:
    result = render(CHART, *arguments)
    assert result.returncode == 0, result.stderr
    return objects(result.stdout)


def of_kind(documents: list[dict], kind: str) -> list[dict]:
    return [document for document in documents if document["kind"] == kind]


def kinds(documents: list[dict]) -> dict[str, int]:
    counted: dict[str, int] = {}
    for document in documents:
        counted[document["kind"]] = counted.get(document["kind"], 0) + 1
    return counted


# ── THE GATES ────────────────────────────────────────────────────────────────


def test_the_default_render_scales_on_the_backlog_with_one_scaled_object():
    """QU6: one `keda.sh/v1alpha1` ScaledObject targeting the `write` Deployment,
    its counts from `autoscaling.minReplicas` and `autoscaling.maxReplicas`, one
    `prometheus` trigger on `autoscaling.prometheusServerAddress` reading the
    backlog gauge with `autoscaling.targetOldestReadyAgeSeconds` as threshold, and
    no HorizontalPodAutoscaler (ADR-1702 QQ7)."""
    documents = rendered(*KEDA_FLAGS)
    assert kinds(documents) == EXPECTED_DEFAULT_KINDS
    values = chart_values()["autoscaling"]

    (scaled_object,) = of_kind(documents, KEDA_KIND)
    (deployment,) = of_kind(documents, "Deployment")
    assert scaled_object["apiVersion"] == KEDA_API_VERSION
    assert scaled_object["spec"]["scaleTargetRef"]["name"] == deployment["metadata"]["name"] == CHART_NAME
    assert scaled_object["spec"]["minReplicaCount"] == values["minReplicas"] == 2
    assert scaled_object["spec"]["maxReplicaCount"] == values["maxReplicas"] == 4
    (trigger,) = scaled_object["spec"]["triggers"]
    assert trigger["type"] == "prometheus"
    metadata = trigger["metadata"]
    assert metadata["serverAddress"] == ci_values()["autoscaling"]["prometheusServerAddress"]
    assert BACKLOG_GAUGE in metadata["query"]
    assert metadata["threshold"] == str(values["targetOldestReadyAgeSeconds"]) == "30"
    assert of_kind(documents, "HorizontalPodAutoscaler") == []
    assert "replicas" not in deployment["spec"], "KEDA owns the count; Argo must not fight it"


def test_the_scaled_object_reads_each_knob_rather_than_a_literal():
    documents = rendered(
        *KEDA_FLAGS,
        "--set", "autoscaling.minReplicas=3",
        "--set", "autoscaling.maxReplicas=7",
        "--set", "autoscaling.targetOldestReadyAgeSeconds=45",
        "--set", "autoscaling.prometheusServerAddress=http://prom.example:9090",
    )
    (scaled_object,) = of_kind(documents, KEDA_KIND)
    assert scaled_object["spec"]["minReplicaCount"] == 3
    assert scaled_object["spec"]["maxReplicaCount"] == 7
    (trigger,) = scaled_object["spec"]["triggers"]
    assert trigger["metadata"]["threshold"] == "45"
    assert trigger["metadata"]["serverAddress"] == "http://prom.example:9090"


def test_keda_off_renders_one_fixed_size_hpa_and_no_scaled_object():
    """QU6: with `autoscaling.keda.enabled` false, no ScaledObject and exactly one
    `autoscaling/v2` HorizontalPodAutoscaler targeting the `write` Deployment, with
    `minReplicas` = `maxReplicas` = `autoscaling.minReplicas` (ADR-0483); the
    Deployment states the same count. Rendered with NO `--api-versions`: KEDA off
    is the bare-cluster mode the portability check asks for (D80)."""
    documents = rendered(KEDA_OFF[0], KEDA_OFF[1], "--set", "autoscaling.minReplicas=3")
    assert kinds(documents) == EXPECTED_KEDA_OFF_KINDS
    (hpa,) = of_kind(documents, "HorizontalPodAutoscaler")
    (deployment,) = of_kind(documents, "Deployment")
    assert hpa["apiVersion"] == "autoscaling/v2"
    assert hpa["spec"]["scaleTargetRef"] == {
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "name": deployment["metadata"]["name"],
    }
    assert hpa["spec"]["minReplicas"] == hpa["spec"]["maxReplicas"] == 3
    assert deployment["spec"]["replicas"] == 3


def test_both_modes_render_the_pod_disruption_budget():
    for arguments in (KEDA_FLAGS, KEDA_OFF):
        (pdb,) = of_kind(rendered(*arguments), "PodDisruptionBudget")
        assert pdb["apiVersion"] == "policy/v1"
        assert pdb["spec"] == {"maxUnavailable": 1, "selector": {"matchLabels": {"app": CHART_NAME}}}


def test_the_prometheus_address_has_no_default():
    """#1025: the deployment states it. With KEDA on and no address, the render
    refuses naming the key; `chart/ci/values.yaml` is what supplies one offline."""
    assert "prometheusServerAddress" not in chart_values()["autoscaling"]
    schema = json.loads((CHART / "values.schema.json").read_text())
    assert "prometheusServerAddress" in schema["properties"]["autoscaling"]["required"]
    bare = render(CHART, *KEDA_FLAGS, "--set", "autoscaling.prometheusServerAddress=null")
    assert bare.returncode != 0
    assert "prometheusServerAddress" in bare.stderr


def test_the_render_check_names_the_group_the_values_file_records():
    """ONE SOURCE FOR THE OPERATOR STRING, asserted across the two files that hold it.

    COPIED FROM `yadgarhq/iam-db`'s
    `test_mariadb.py::test_the_render_check_names_the_group_the_values_file_records`
    (ADR-0679), with `database.mariadbOperator.apiVersion` replaced by this chart's
    own recorded path.
    """
    recorded = chart_values()
    for key in RECORDED_GROUP_PATH:
        recorded = recorded[key]

    declared = declared_checks(CHART)
    assert recorded in declared, (
        f"values.yaml records {recorded} as KEDA's group and the chart's checks ask "
        f"for {sorted(declared)}; the two disagree, so the recorded string is "
        f"documentation rather than the thing under test"
    )
    assert declared[recorded] == EXPECTED_CHECKS[recorded], declared[recorded]


def test_the_scaled_object_is_the_group_the_check_guards():
    """The object rendered and the group checked are the same group, and the group
    is the one `chart/ci/api-versions.txt` declares for the offline renders."""
    (scaled_object,) = of_kind(rendered(*KEDA_FLAGS), KEDA_KIND)
    declared = declared_checks(CHART)
    assert scaled_object["apiVersion"] in declared
    declaration = (CHART / "ci" / "api-versions.txt").read_text()
    assert KEDA_API_VERSION in [line.split("#", 1)[0].strip() for line in declaration.splitlines()]


def test_the_suite_reads_the_chart_this_repository_ships():
    """The paths, asserted rather than assumed — a suite reading elsewhere proves nothing."""
    assert CHART == REPO / "chart", CHART
    assert (CHART / "Chart.yaml").exists(), CHART
    assert yaml.safe_load((CHART / "Chart.yaml").read_text())["name"] == CHART_NAME
