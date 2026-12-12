# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import gc
import importlib
import sys
import types
from collections import OrderedDict

import numpy as np
import pandas as pd
import pytest
import torch
from pyspark import cloudpickle
from pyspark.ml.model_cache import ModelCache
from pyspark.sql import SparkSession

from synapse.ml.hf import HuggingFaceSentenceEmbedder

embedder_module = importlib.import_module("synapse.ml.hf.HuggingFaceSentenceEmbedder")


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


RUNTIME_IDS = {"cpu": 0.0, "cuda": 1.0, "tensorrt": 2.0}


def embedding(model_name, runtime):
    """What a fake model returns for every sentence: model number and runtime id."""
    return [float(model_name.rsplit("-", 1)[1]), RUNTIME_IDS[runtime]]


@pytest.fixture(scope="module")
def spark():
    return SparkSession.builder.getOrCreate()


@pytest.fixture
def model_loads(monkeypatch):
    """
    Fakes sentence_transformers, tensorrt and model_navigator, and gives the test its own
    PySpark predict function cache. Returns the (modelName, device) of each model load.
    """
    loads = []

    class FakeSentenceTransformer:
        def __init__(self, model_name, device):
            loads.append((model_name, device))
            self.model_name = model_name
            self.device = device

        def eval(self):
            return self

        def encode(self, sentences, **kwargs):
            return np.array([embedding(self.model_name, self.device)] * len(sentences))

    class FakeNavigatorModule:
        def __init__(self, model, name, forward_func):
            self.model = model

        def encode(self, sentences, **kwargs):
            vector = embedding(self.model.model_name, "tensorrt")
            return np.array([vector] * len(sentences))

    sentence_transformers = types.ModuleType("sentence_transformers")
    sentence_transformers.SentenceTransformer = FakeSentenceTransformer
    navigator = types.ModuleType("model_navigator")
    navigator.inplace_config = types.SimpleNamespace(strategy=None)
    navigator.SelectedRuntimeStrategy = lambda *args: args
    navigator.Module = FakeNavigatorModule
    navigator.load_optimized = lambda: None
    monkeypatch.setitem(sys.modules, "sentence_transformers", sentence_transformers)
    monkeypatch.setitem(sys.modules, "tensorrt", types.ModuleType("tensorrt"))
    monkeypatch.setitem(sys.modules, "model_navigator", navigator)
    monkeypatch.setattr(ModelCache, "_models", OrderedDict())
    return loads


@pytest.fixture
def created_udfs(monkeypatch):
    """Records the UDF that each transform call creates."""
    udfs = []
    create = embedder_module.predict_batch_udf

    def record(*args, **kwargs):
        udfs.append(create(*args, **kwargs))
        return udfs[-1]

    monkeypatch.setattr(embedder_module, "predict_batch_udf", record)
    return udfs


def text_df(spark, rows):
    return spark.createDataFrame(
        [(i, f"sentence {i}") for i in range(rows)], ["id", "text"]
    )


def run_in_worker(udf, sentences):
    """
    Runs a UDF in this process as a reused PySpark worker would: each run unpickles
    its own copy of the UDF, and the predict function cache persists between runs.
    """
    predict = cloudpickle.loads(cloudpickle.dumps(udf.func))
    batches = predict(iter([pd.Series(sentences)]))
    return [[float(value) for value in row] for batch in batches for row in batch]


@pytest.mark.parametrize(
    ("model_name", "runtime"),
    [("test/model-2", "cuda"), ("test/model-1", "cpu")],
    ids=["other-model", "other-runtime"],
)
def test_embedders_in_one_worker_never_share_a_model(
    spark, model_loads, created_udfs, monkeypatch, model_name, runtime
):
    monkeypatch.setattr(torch.cuda, "is_available", lambda: True)
    first = HuggingFaceSentenceEmbedder(
        inputCol="text", outputCol="embedding", modelName="test/model-1", runtime="cuda"
    )
    second = HuggingFaceSentenceEmbedder(
        inputCol="text", outputCol="embedding", modelName=model_name, runtime=runtime
    )
    df = text_df(spark, 100)
    first.transform(df)
    second.transform(df)
    first_udf, second_udf = created_udfs

    # The worker runs a task of the first stage, one of the second, then the first again.
    before = run_in_worker(first_udf, ["a"])
    run_in_worker(second_udf, ["a"])
    after = run_in_worker(first_udf, ["a"])

    expected = [embedding("test/model-1", "cuda")]
    assert before == expected
    assert after == expected


@pytest.mark.parametrize(
    ("cuda_available", "runtime", "expected_runtime"),
    [
        (True, None, "cuda"),
        (True, "cuda", "cuda"),
        (True, "tensorrt", "tensorrt"),
        (True, "cpu", "cpu"),
        (False, "cuda", "cpu"),
    ],
    ids=["default", "cuda", "tensorrt", "cpu", "no-cuda"],
)
def test_input_under_100_rows_uses_cpu_for_that_call_only(
    spark,
    model_loads,
    created_udfs,
    monkeypatch,
    cuda_available,
    runtime,
    expected_runtime,
):
    monkeypatch.setattr(torch.cuda, "is_available", lambda: cuda_available)
    embedder = HuggingFaceSentenceEmbedder(
        inputCol="text",
        outputCol="embedding",
        modelName="test/model-1",
        runtime=runtime,
    )

    embedder.transform(text_df(spark, 99))
    assert embedder.getRuntime() == expected_runtime
    embedder.transform(text_df(spark, 100))
    small_udf, large_udf = created_udfs

    assert run_in_worker(small_udf, ["a"]) == [embedding("test/model-1", "cpu")]
    assert run_in_worker(large_udf, ["a"]) == [
        embedding("test/model-1", expected_runtime)
    ]
    assert embedder.getRuntime() == expected_runtime


def test_transform_params_apply_to_that_call_only(
    spark, model_loads, created_udfs, monkeypatch
):
    monkeypatch.setattr(torch.cuda, "is_available", lambda: True)
    embedder = HuggingFaceSentenceEmbedder(
        inputCol="text", outputCol="embedding", modelName="test/model-1", runtime="cuda"
    )
    params = {
        embedder.outputCol: "vector",
        embedder.modelName: "test/model-2",
        embedder.runtime: "cpu",
    }

    out = embedder.transform(text_df(spark, 100), params)

    assert out.columns == ["id", "text", "vector"]
    assert run_in_worker(created_udfs[-1], ["a"]) == [embedding("test/model-2", "cpu")]
    assert embedder.getOutputCol() == "embedding"
    assert embedder.getModelName() == "test/model-1"
    assert embedder.getRuntime() == "cuda"


def test_transform_still_accepts_the_unused_spark_argument(spark, monkeypatch):
    monkeypatch.setattr(torch.cuda, "is_available", lambda: False)
    embedder = HuggingFaceSentenceEmbedder(
        inputCol="text", outputCol="embedding", modelName="test/model-1"
    )
    df = text_df(spark, 10)

    assert embedder.transform(df, spark).columns == ["id", "text", "embedding"]
    assert embedder.transform(df, spark=spark).columns == ["id", "text", "embedding"]


def test_same_model_and_runtime_share_one_model_while_it_is_used(model_loads):
    def predict_fn():
        embedder = HuggingFaceSentenceEmbedder(modelName="test/model-3", runtime="cpu")
        return embedder._predict_batch_fn()

    first, second = predict_fn(), predict_fn()
    assert model_loads == [("test/model-3", "cpu")]

    # Once no predict function uses the model, it is released and loaded again.
    del first, second
    gc.collect()
    predict_fn()
    assert model_loads == [("test/model-3", "cpu")] * 2
