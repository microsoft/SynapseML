# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

from synapse.ml.cyber.dataset import DataFactory


def test_edges_between_without_full_node_coverage_respects_ratio():
    edges = DataFactory().edges_between(
        users=["user"],
        resources=[f"resource_{index}" for index in range(10)],
        ratio=0.1,
        full_node_coverage=False,
    )

    assert len(edges) == 1
