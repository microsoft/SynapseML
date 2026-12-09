# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import pytest
import torch

from synapse.ml.hf import HuggingFaceSentenceEmbedder


def test_runtime_setter_stores_cpu_and_returns_self(monkeypatch):
    monkeypatch.setattr(torch.cuda, "is_available", lambda: False)
    embedder = HuggingFaceSentenceEmbedder(runtime="cpu")

    result = embedder.setRuntime("cpu")

    assert result is embedder
    assert embedder.getRuntime() == "cpu"


@pytest.mark.parametrize(
    ("value", "is_valid"),
    [
        ("cpu", True),
        ("cuda", True),
        ("tensorrt", True),
        (None, False),
        ("CPU", False),
        ("gpu", False),
        ("onnxrt", False),
        ("", False),
        (0, False),
        (object(), False),
    ],
)
def test_runtime_setter_validates_and_preserves_state(monkeypatch, value, is_valid):
    monkeypatch.setattr(torch.cuda, "is_available", lambda: False)
    embedder = HuggingFaceSentenceEmbedder(runtime="cpu")

    if is_valid:
        assert embedder.setRuntime(value) is embedder
        assert embedder.getRuntime() == value
    else:
        with pytest.raises(ValueError, match="Invalid runtime specified"):
            embedder.setRuntime(value)
        assert embedder.getRuntime() == "cpu"
