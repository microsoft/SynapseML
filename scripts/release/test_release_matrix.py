#!/usr/bin/env python3
# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License.
"""Tests for release_matrix. Expected values are transcribed from the LIVE
v1.1.3 / v1.1.1 releases (github tags + synthetic-private-upack + synthetic-private-pip),
so a regression here means the matrix has drifted from reality."""

import os
import sys

import pytest

from test_release_config import private_profile  # noqa: F401

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from release_matrix import build_plan, parse_iterations, render_text  # noqa: E402


def _by_key(plan):
    return {tp.key: tp for tp in plan.targets}


def test_default_plan_is_public_oss_without_internal_or_private_feed_work():
    plan = build_plan("1.2.0")
    assert plan.repositories == ["oss"]
    assert plan.families == ["maven"]
    assert [target.key for target in plan.targets] == ["master", "spark4.1"]
    assert not any(
        value
        for name, value in plan.publish_parameters.items()
        if name.startswith("build_")
    )
    text = render_text(plan)
    assert text.count("pipeline=17563") == 2
    assert "pipeline=900001" not in text
    assert "pipeline=900002" not in text


def test_rejects_bad_versions():
    for bad in ["1.1", "v1.1.3", "1.1.3.0", "abc", ""]:
        with pytest.raises(ValueError):
            build_plan(bad)


@pytest.mark.parametrize(
    "kwargs",
    [
        {},
        {"target_keys": ["master"]},
        {"target_keys": ["master", "spark4.0", "spark4.1"]},
        {"target_keys": ["spark4.1"]},
        {"target_keys": ["spark4.0"]},
        {"families": ["pip"]},
        {"repositories": ["internal"], "families": ["maven"]},
    ],
)
def test_preview_discloses_exact_public_pypi_inventory(kwargs):
    from release_ops import _required_rows
    from verify_release import public_pypi_wheel_name

    plan = build_plan("1.2.0", **kwargs)
    text = render_text(plan)
    selected = any(row[0] == "pypi" for row in _required_rows(plan))
    assert ("PUBLIC PYPI\n" in text) == selected
    assert ("synapseml==1.2.0" in text) == selected
    assert (public_pypi_wheel_name("1.2.0") in text) == selected
    if not selected:
        assert "PUBLIC PYPI: not selected" in text
    if "pip" not in plan.families:
        assert "PRIVATE PIP: not selected" in text


def test_rejects_non_numeric_internal_patch():
    with pytest.raises(ValueError):
        build_plan("1.1.3", internal_patch="x")


@pytest.mark.parametrize("patch", ["00", "01", "-1", "\u00b2", "\u0662", "1\u0663"])
def test_rejects_non_canonical_internal_patch(patch):
    with pytest.raises(ValueError):
        build_plan("1.1.3", internal_patch=patch)


def test_rejects_unknown_target():
    with pytest.raises(ValueError):
        build_plan("1.1.3", target_keys=["spark9.9"])


def test_rejects_duplicate_targets():
    with pytest.raises(ValueError):
        build_plan("1.1.3", target_keys=["master", "master"])


@pytest.mark.parametrize(
    "kwargs",
    [
        {"upack_iteration": {"spark9.9": 1}},
        {"upack_iteration": {"spark4.0": 0}},
        {"upack_iteration": {"spark4.0": -1}},
        {"internal_upack_iteration": {"spark4.0": True}},
    ],
)
def test_rejects_invalid_rebuild_iterations(kwargs):
    with pytest.raises(ValueError):
        build_plan("1.1.3", **kwargs)


def test_rejects_iteration_for_unselected_target():
    with pytest.raises(ValueError):
        build_plan(
            "1.1.3",
            target_keys=["master"],
            upack_iteration={"spark4.0": 1},
        )


def test_parse_iterations_normalizes_key_and_value_whitespace():
    assert parse_iterations(
        " spark4.0 = 1, master= 2 ",
        "--upack-iteration",
    ) == {"spark4.0": 1, "master": 2}


@pytest.mark.parametrize("raw", ["=1", " = 1"])
def test_parse_iterations_rejects_empty_target(raw):
    with pytest.raises(ValueError, match="non-empty target"):
        parse_iterations(raw, "--upack-iteration")


def test_master_carries_three_oss_tags():
    "The anchor includes version, Spark and Python tags."
    m = _by_key(build_plan("1.1.3"))["master"]
    assert m.oss_tags == ["v1.1.3", "v1.1.3-spark3.5", "v1.1.3-python3.11"]
    assert m.internal_tags == ["v1.1.3.0", "v1.1.3.0-spark3.5", "v1.1.3.0-python3.11"]


def test_non_anchor_targets_have_no_bare_tag():
    t = _by_key(build_plan("1.1.3", target_keys=["spark4.0"]))["spark4.0"]
    assert t.oss_tags == ["v1.1.3-spark4.0", "v1.1.3-python3.12"]
    assert "v1.1.3" not in t.oss_tags


def test_upack_dot_dash_asymmetry_is_preserved():
    """The single most error-prone fact in the whole release:
    OSS UPack mangles the dot, internal UPack does not."""
    t = _by_key(build_plan("1.1.3", target_keys=["spark4.0"]))["spark4.0"]
    assert t.oss_upack_version == "1.1.3-spark4-0"
    assert t.internal_upack_version == "1.1.3-0-spark4.0"

    t41 = _by_key(build_plan("1.1.3"))["spark4.1"]
    assert t41.oss_upack_version == "1.1.3-spark4-1"
    assert t41.internal_upack_version == "1.1.3-0-spark4.1"


def test_master_upack_has_no_spark_suffix():
    m = _by_key(build_plan("1.1.3"))["master"]
    assert m.oss_upack_version == "1.1.3"
    assert m.internal_upack_version == "1.1.3-0"


def test_pip_uses_pep440_local_segment():
    m = _by_key(build_plan("1.1.3", target_keys=["master", "spark4.0", "spark4.1"]))
    assert m["master"].oss_pip_version == "1.1.3+python3.11"
    assert m["spark4.0"].oss_pip_version == "1.1.3+python3.12"
    assert m["spark4.1"].internal_pip_version == "1.1.3.0+python3.13"


def test_maven_coordinates_follow_release_tags():
    m = _by_key(build_plan("1.1.3", target_keys=["master", "spark4.0", "spark4.1"]))
    assert m["master"].scala == "2.12"
    assert m["master"].oss_maven_version == "1.1.3"
    assert m["master"].internal_maven_version == "1.1.3.0"
    assert m["master"].oss_maven_tag == "v1.1.3"
    assert m["master"].internal_maven_tag == "v1.1.3.0"
    assert m["spark4.0"].scala == "2.13"
    assert m["spark4.0"].oss_maven_version == "1.1.3-spark4.0"
    assert m["spark4.0"].internal_maven_version == "1.1.3.0-spark4.0"
    assert m["spark4.1"].oss_maven_version == "1.1.3-spark4.1"


def test_text_plan_emits_every_selected_maven_build():
    plan = build_plan(
        "1.1.4", target_keys=["master", "spark4.1"], repositories=["oss", "internal"]
    )
    text = render_text(plan)

    assert text.count("pipeline=17563") == 2
    assert text.count("pipeline=900001") == 2
    assert "tag=refs/tags/v1.1.4" in text
    assert "tag=refs/tags/v1.1.4.0" in text
    assert "tag=refs/tags/v1.1.4-spark4.1" in text
    assert "tag=refs/tags/v1.1.4.0-spark4.1" in text
    assert "DRAFT" in text
    assert "az pipelines run" not in text


def test_internal_superpatch_flows_everywhere():
    "A private patch updates only private artifact versions."
    m = _by_key(build_plan("1.1.3", internal_patch="1", scope="internal-only"))[
        "master"
    ]
    assert m.internal_tags[0] == "v1.1.3.1"
    assert m.internal_upack_version == "1.1.3-1"
    assert m.internal_pip_version == "1.1.3.1+python3.11"
    assert (
        m.oss_upack_version == "1.1.3"
    ), "OSS artifacts must not move on an internal-only hotfix"


@pytest.mark.parametrize("repositories", [["oss"], ["oss", "internal"]])
def test_upack_rebuild_iteration_suffix(repositories):
    "Rebuild counters distinguish immutable package versions."
    m = _by_key(
        build_plan(
            "1.1.1",
            target_keys=["spark4.0"],
            upack_iteration={"spark4.0": 1},
            families=["upack"],
            repositories=repositories,
        )
    )["spark4.0"]
    assert m.oss_upack_version == "1.1.1-spark4-0-1"
    assert m.internal_upack_version == "1.1.1-0-spark4.0", (
        "OSS and Internal are separate packages with independent rebuild "
        "counters; an OSS republish must not renumber the Internal package"
    )


def test_internal_rebuild_iteration_is_independent():
    m = _by_key(
        build_plan(
            "1.1.1",
            target_keys=["spark4.0"],
            internal_upack_iteration={"spark4.0": 2},
            families=["upack"],
            repositories=["internal"],
        )
    )["spark4.0"]
    assert m.oss_upack_version == "1.1.1-spark4-0"
    assert m.internal_upack_version == "1.1.1-0-spark4.0-2"


def test_target_subset_is_respected():
    plan = build_plan("1.1.4", target_keys=["master", "spark4.0"])
    assert [tp.key for tp in plan.targets] == ["master", "spark4.0"]


def test_publish_parameters_enable_exact_selected_targets():
    plan = build_plan(
        "1.1.4", target_keys=["master", "spark4.1"], repositories=["oss", "internal"]
    )
    assert plan.publish_pipeline_id == 900002
    assert plan.publish_parameters == {
        "synapseml_version": "1.1.4",
        "internal_patch_version": "0",
        "build_synapseml_pip_py311": True,
        "build_synapseml_pip_py312": False,
        "build_synapseml_pip_py313": True,
        "build_synapseml_upack_default": True,
        "build_synapseml_upack_spark4": False,
        "build_synapseml_upack_spark41": True,
        "build_internal_pip_py311": True,
        "build_internal_pip_py312": False,
        "build_internal_pip_py313": True,
        "build_internal_upack_default": True,
        "build_internal_upack_spark4": False,
        "build_internal_upack_spark41": True,
    }


def test_internal_only_hotfix_never_republishes_oss():
    plan = build_plan(
        "1.1.3",
        internal_patch="1",
        target_keys=["master"],
        scope="internal-only",
    )
    text = render_text(plan)

    assert plan.scope == "internal-only"
    assert not any(
        value
        for name, value in plan.publish_parameters.items()
        if name.startswith("build_synapseml_")
    )
    assert plan.publish_parameters["build_internal_pip_py311"] is True
    assert plan.publish_parameters["build_internal_upack_default"] is True
    assert "pipeline=17563" not in text
    assert text.count("pipeline=900001") == 1


def test_internal_only_hotfix_preserves_but_does_not_republish_oss_rebuild():
    plan = build_plan(
        "1.1.3",
        internal_patch="1",
        target_keys=["master"],
        upack_iteration={"master": 1},
        scope="internal-only",
    )

    assert plan.targets[0].oss_upack_version == "1.1.3-1"
    assert "SYNAPSEML_PATCH_VERSION" not in plan.publish_variables


@pytest.mark.parametrize(
    "patch,scope",
    [("1", "full"), ("0", "internal-only"), ("0", "unknown")],
)
def test_rejects_unsafe_release_scope(patch, scope):
    with pytest.raises(ValueError):
        build_plan("1.1.3", internal_patch=patch, scope=scope)


def test_rebuild_counter_reaches_publish_pipeline():
    plan = build_plan(
        "1.1.1",
        target_keys=["spark4.0"],
        upack_iteration={"spark4.0": 1},
        internal_upack_iteration={"spark4.0": 2},
        repositories=["oss", "internal"],
    )
    text = render_text(plan)

    assert plan.publish_variables == {
        "SYNAPSEML_PATCH_VERSION": "1",
        "SYNAPSEML_INTERNAL_PATCH_VERSION": "2",
    }
    assert (
        "UPack counters: SYNAPSEML_PATCH_VERSION=1 "
        "SYNAPSEML_INTERNAL_PATCH_VERSION=2" in text
    )


def test_rejects_per_target_counters_that_one_pipeline_cannot_express():
    with pytest.raises(ValueError, match="cover every selected target"):
        build_plan(
            "1.1.1",
            target_keys=["master", "spark4.0", "spark4.1"],
            upack_iteration={"spark4.0": 1},
            families=["upack"],
        )
    with pytest.raises(ValueError, match="one value per pipeline run"):
        build_plan(
            "1.1.1",
            target_keys=["master", "spark4.0", "spark4.1"],
            upack_iteration={"master": 1, "spark4.0": 2, "spark4.1": 1},
            families=["upack"],
        )


def test_base_branch_lineage_is_preserved_for_explicit_three_target_plans():
    b = {
        tp.key: tp.base_branch
        for tp in build_plan(
            "1.1.4", target_keys=["master", "spark4.0", "spark4.1"]
        ).targets
    }
    assert b == {"master": None, "spark4.0": "master", "spark4.1": "spark4.0"}


def test_all_tag_helpers_are_unique_and_complete():
    plan = build_plan("1.1.4", target_keys=["master", "spark4.0", "spark4.1"])
    assert len(plan.all_oss_tags) == len(set(plan.all_oss_tags)) == 7
    assert len(plan.all_internal_tags) == len(set(plan.all_internal_tags)) == 7


@pytest.mark.parametrize(
    "args",
    [
        ["--version", "1.1.4", "--upack-iteration", "spark4.0=0"],
        ["--version", "1.1.4", "--upack-iteration", "spark4.0=\u00b2"],
        ["--version", "1.1.4", "--upack-iteration", "spark4.0=\u0662"],
        ["--version", "1.1.4", "--upack-iteration", "spark4.0=1\u0663"],
        [
            "--version",
            "1.1.4",
            "--upack-iteration",
            "spark4.0=1,spark4.0=2",
        ],
    ],
)
def test_cli_rejects_invalid_iterations(args):
    from release_matrix import main

    assert main(args) == 2


APPROVED_THREE_TARGET_PLAN = {
    "schema_version": 4,
    "plan_id": "6864dd090cb1c99ccf9ec5d2b5775fb3f53278537bf30e86cf1088a1723aa2b1",
    "oss_version": "1.2.0",
    "scope": "full",
    "families": ["maven"],
    "repositories": ["oss"],
    "mode": "production",
    "ado_org": "https://msdata.visualstudio.com",
    "ado_project": "A365",
    "oss_maven_pipeline_id": 17563,
    "targets": [
        {
            "key": "master",
            "branch": "master",
            "base_branch": None,
            "spark": "3.5",
            "python": "3.11",
            "scala": "2.12",
            "oss_tags": ["v1.2.0", "v1.2.0-spark3.5", "v1.2.0-python3.11"],
            "oss_maven_tag": "v1.2.0",
            "oss_maven_version": "1.2.0",
            "oss_commit": "224dd4f7881cad2c5d51fb0fdd118c7df52cc43c",
        },
        {
            "key": "spark4.0",
            "branch": "spark4.0",
            "base_branch": "master",
            "spark": "4.0",
            "python": "3.12",
            "scala": "2.13",
            "oss_tags": ["v1.2.0-spark4.0", "v1.2.0-python3.12"],
            "oss_maven_tag": "v1.2.0-spark4.0",
            "oss_maven_version": "1.2.0-spark4.0",
            "oss_commit": "620cb2a0db4b8e6ad2a46257ae9ee115699d39d6",
        },
        {
            "key": "spark4.1",
            "branch": "spark4.1",
            "base_branch": "spark4.0",
            "spark": "4.1",
            "python": "3.13",
            "scala": "2.13",
            "oss_tags": ["v1.2.0-spark4.1", "v1.2.0-python3.13"],
            "oss_maven_tag": "v1.2.0-spark4.1",
            "oss_maven_version": "1.2.0-spark4.1",
            "oss_commit": "fc56e2d9d399ebc356630a96e7f839dc0655187d",
        },
    ],
}


def test_new_targets_keep_an_approved_three_target_plan_valid():
    import copy

    import release_matrix as matrix

    data = copy.deepcopy(APPROVED_THREE_TARGET_PLAN)
    plan = matrix.load_plan(data, require_bound=True)
    assert matrix.plan_digest(data) == data["plan_id"] == plan.plan_id
    assert matrix.plan_to_dict(plan) == APPROVED_THREE_TARGET_PLAN
    regenerated = build_plan(
        "1.2.0",
        target_keys=["master", "spark4.0", "spark4.1"],
        oss_commits={t["key"]: t["oss_commit"] for t in data["targets"]},
    )
    assert regenerated.plan_id == data["plan_id"]


def test_spark43_is_a_public_only_follow_on_target():
    import release_matrix as matrix

    commit = "c" * 40
    plan = build_plan(
        "1.2.0", target_keys=["spark4.3"], oss_commits={"spark4.3": commit}
    )
    (target,) = plan.targets
    assert (target.branch, target.base_branch, target.spark) == (
        "spark4.3",
        "spark4.1",
        "4.3",
    )
    assert (target.python, target.scala) == ("3.15", "2.13")
    assert target.oss_maven_version == "1.2.0-spark4.3"
    assert target.oss_maven_tag == "v1.2.0-spark4.3"
    assert target.oss_tags == ["v1.2.0-spark4.3", "v1.2.0-python3.15"]
    assert target.oss_commit == commit
    data = matrix.plan_to_dict(plan)
    assert matrix.load_plan(data, require_bound=True).plan_id == plan.plan_id
    assert "com.microsoft.azure:synapseml_2.13:1.2.0-spark4.3" in render_text(plan)
    assert [t.key for t in build_plan("1.2.0").targets] == ["master", "spark4.1"]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"families": ["pip"]},
        {"repositories": ["internal"], "families": ["maven"]},
        {"repositories": ["oss", "internal"], "families": ["maven"]},
    ],
)
def test_private_plans_reject_targets_without_publisher_jobs(kwargs):
    with pytest.raises(ValueError, match="no private publisher jobs"):
        build_plan("1.2.0", target_keys=["master", "spark4.3"], **kwargs)
