# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import importlib
import sys
import types

import pytest
import torch

from synapse.ml.hf import HuggingFaceSentenceEmbedder


def test_runtime_defaults_to_cuda_when_available(monkeypatch):
    monkeypatch.setattr(torch.cuda, "is_available", lambda: True)

    embedder = HuggingFaceSentenceEmbedder()

    assert embedder.getRuntime() == "cuda"


@pytest.mark.parametrize("runtime", ["cpu", "tensorrt"])
def test_explicit_runtime_is_preserved_when_cuda_is_available(monkeypatch, runtime):
    monkeypatch.setattr(torch.cuda, "is_available", lambda: True)

    embedder = HuggingFaceSentenceEmbedder(runtime=runtime)

    assert embedder.getRuntime() == runtime


def test_runtime_is_forced_to_cpu_when_cuda_is_unavailable(monkeypatch):
    monkeypatch.setattr(torch.cuda, "is_available", lambda: False)

    embedder = HuggingFaceSentenceEmbedder(runtime="cuda")

    assert embedder.getRuntime() == "cpu"


def test_predict_batch_fn_uses_cuda_default_without_tensorrt_check_error(
    monkeypatch,
):
    monkeypatch.setattr(torch.cuda, "is_available", lambda: True)
    embedder_module = importlib.import_module(
        "synapse.ml.hf.HuggingFaceSentenceEmbedder"
    )
    monkeypatch.setattr(embedder_module, "model", None, raising=False)
    devices = []

    class FakeSentenceTransformer:
        def __init__(self, _model_name, device):
            devices.append(device)

        def eval(self):
            return self

    sentence_transformers = types.ModuleType("sentence_transformers")
    sentence_transformers.SentenceTransformer = FakeSentenceTransformer
    monkeypatch.setitem(sys.modules, "sentence_transformers", sentence_transformers)
    embedder = HuggingFaceSentenceEmbedder(modelName="test/model")

    predict = embedder._predict_batch_fn()

    assert callable(predict)
    assert devices == ["cuda"]


@pytest.mark.parametrize(
    ("runtime", "uses_tensorrt"),
    [("", False), ("rt", False), ("tensorrt", True)],
    ids=["empty", "rt", "tensorrt"],
)
def test_predict_batch_fn_uses_tensorrt_only_for_tensorrt_runtime(
    monkeypatch, runtime, uses_tensorrt
):
    monkeypatch.setattr(torch.cuda, "is_available", lambda: True)
    embedder_module = importlib.import_module(
        "synapse.ml.hf.HuggingFaceSentenceEmbedder"
    )
    monkeypatch.setattr(embedder_module, "model", None, raising=False)
    devices = []

    class FakeSentenceTransformer:
        def __init__(self, _model_name, device):
            devices.append(device)

        def eval(self):
            return self

    sentence_transformers = types.ModuleType("sentence_transformers")
    sentence_transformers.SentenceTransformer = FakeSentenceTransformer
    monkeypatch.setitem(sys.modules, "sentence_transformers", sentence_transformers)
    # None in sys.modules makes "import tensorrt" raise ImportError.
    monkeypatch.setitem(sys.modules, "tensorrt", None)
    embedder = HuggingFaceSentenceEmbedder(modelName="test/model")
    embedder.set(embedder.runtime, runtime)

    if uses_tensorrt:
        with pytest.raises(ImportError):
            embedder._predict_batch_fn()
    else:
        assert callable(embedder._predict_batch_fn())
    assert devices == ["cuda"]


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
