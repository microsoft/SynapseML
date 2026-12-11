# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import pytest
import torch

from synapse.ml.hf import HuggingFaceCausalLM


PARAM_VALUES = {
    "modelName": "local-model",
    "inputCol": "prompt",
    "outputCol": "response",
    "task": "completion",
    "cachePath": "/tmp/model-cache",
    "deviceMap": "cpu",
    "torchDtype": "float32",
}

GETTERS = {
    "modelName": "getModelName",
    "inputCol": "getInputCol",
    "outputCol": "getOutputCol",
    "task": "getTask",
    "cachePath": "getCachePath",
    "deviceMap": "getDeviceMap",
    "torchDtype": "getTorchDtype",
}

FIXED_DEFAULTS = {
    "modelName": None,
    "inputCol": None,
    "outputCol": None,
    "task": "chat",
    "cachePath": None,
    "deviceMap": None,
    "torchDtype": None,
}


def assert_params(stage, expected):
    for name, value in expected.items():
        assert getattr(stage, GETTERS[name])() == value


def test_huggingface_causal_lm_params_public_api():
    stage = HuggingFaceCausalLM(**PARAM_VALUES)
    assert_params(stage, PARAM_VALUES)

    assert HuggingFaceCausalLM().getTask() == "chat"

    updated = HuggingFaceCausalLM()
    assert updated.setParams(**PARAM_VALUES) is updated
    assert_params(updated, PARAM_VALUES)


@pytest.mark.parametrize("name,value", PARAM_VALUES.items())
def test_constructor_values_do_not_replace_defaults(name, value):
    stage = HuggingFaceCausalLM(**{name: value})
    param = stage.getParam(name)

    assert stage.hasDefault(param)
    assert stage.isSet(param)

    stage.clear(param)

    assert stage.getOrDefault(param) == FIXED_DEFAULTS[name]
    assert getattr(stage, GETTERS[name])() == FIXED_DEFAULTS[name]


def test_explicit_constructor_values_are_set():
    stage = HuggingFaceCausalLM(**PARAM_VALUES)

    for name in PARAM_VALUES:
        assert stage.isSet(stage.getParam(name))


def test_copy_preserves_explicit_values_and_fixed_defaults():
    copied = HuggingFaceCausalLM(**PARAM_VALUES).copy()
    assert_params(copied, PARAM_VALUES)

    for name in PARAM_VALUES:
        copied.clear(copied.getParam(name))

    assert_params(copied, FIXED_DEFAULTS)


@pytest.mark.parametrize(
    "operation, params",
    [
        ("constructor", {"modelName": "model"}),
        ("constructor", {"inputCol": "input"}),
        ("constructor", {"outputCol": "output"}),
        ("constructor", {"task": "completion"}),
        ("constructor", {"cachePath": "/cache"}),
        ("constructor", {"deviceMap": "cpu"}),
        ("constructor", {"torchDtype": "float16"}),
        ("constructor", PARAM_VALUES),
        ("setParams", PARAM_VALUES),
        ("invalidTask", {"task": "summarization"}),
    ],
)
def test_huggingface_causal_lm_params_adversarial(operation, params):
    if operation == "invalidTask":
        with pytest.raises(ValueError, match="Task must be one of"):
            HuggingFaceCausalLM(**params)
        return

    stage = HuggingFaceCausalLM()
    if operation == "constructor":
        stage = HuggingFaceCausalLM(**params)
    else:
        assert stage.setParams(**params) is stage
    assert_params(stage, params)


@pytest.mark.parametrize(
    "name",
    ["modelName", "inputCol", "outputCol", "cachePath", "deviceMap", "torchDtype"],
)
def test_none_leaves_param_unset(name):
    assert not HuggingFaceCausalLM(**{name: None}).isSet(name)

    stage = HuggingFaceCausalLM(**{name: PARAM_VALUES[name]})
    setter = getattr(stage, GETTERS[name].replace("get", "set", 1))

    assert setter(None) is stage
    assert not stage.isSet(name)
    assert getattr(stage, GETTERS[name])() is None

    stage = HuggingFaceCausalLM(**{name: PARAM_VALUES[name]}, task="completion")
    assert stage.setParams(**{name: None}) is stage
    assert not stage.isSet(name)
    assert getattr(stage, GETTERS[name])() is None
    assert stage.getTask() == "completion"


def test_set_params_none_task_restores_default():
    stage = HuggingFaceCausalLM(task="completion").setParams(task=None)
    assert not stage.isSet("task")
    assert stage.getTask() == "chat"


@pytest.fixture(scope="module")
def spark():
    from synapse.ml.core.init_spark import init_spark

    return init_spark()


@pytest.fixture(scope="module")
def tiny_model_path(tmp_path_factory):
    # A tiny random GPT-2 with a word-level tokenizer loads locally in seconds.
    from tokenizers import Tokenizer, models, pre_tokenizers
    from transformers import GPT2Config, GPT2LMHeadModel, PreTrainedTokenizerFast

    path = str(tmp_path_factory.mktemp("tiny_causal_lm"))
    vocab = {"<unk>": 0, "<eos>": 1, "Spark": 2, "is": 3, "fast": 4}
    tokenizer = Tokenizer(models.WordLevel(vocab, unk_token="<unk>"))
    tokenizer.pre_tokenizer = pre_tokenizers.Whitespace()
    PreTrainedTokenizerFast(
        tokenizer_object=tokenizer, unk_token="<unk>", eos_token="<eos>"
    ).save_pretrained(path)
    config = GPT2Config(
        vocab_size=len(vocab),
        n_positions=8,
        n_embd=8,
        n_layer=1,
        n_head=1,
        bos_token_id=1,
        eos_token_id=1,
    )
    GPT2LMHeadModel(config).save_pretrained(path)
    return path


def run_completion(spark, stage):
    # A single partition built without Python tasks, so the model loads once per call.
    df = spark.range(1, numPartitions=1).selectExpr("'Spark is' AS prompt")
    return [row.result for row in stage.transform(df).collect()]


def save_and_load(stage, path):
    stage.write().save(path)
    return HuggingFaceCausalLM.load(path)


@pytest.mark.usefixtures("spark")
@pytest.mark.parametrize("configured", [False, True], ids=["defaults", "configured"])
def test_save_load_round_trip(tmp_path, configured):
    stage = HuggingFaceCausalLM()
    if configured:
        stage = (
            HuggingFaceCausalLM(**PARAM_VALUES)
            .setModelParam(max_new_tokens=3, do_sample=False)
            .setModelConfig(trust_remote_code=True)
        )

    loaded = save_and_load(stage, str(tmp_path / "stage"))

    assert loaded.uid == stage.uid
    for param in stage.params:
        assert loaded.isSet(param.name) == stage.isSet(param)
        assert loaded.getOrDefault(param.name) == stage.getOrDefault(param)
    # The loaded values are the param holder types again, not plain dicts.
    assert loaded.getModelParam().get_param() == stage.getModelParam().get_param()
    assert loaded.getModelConfig().get_config() == stage.getModelConfig().get_config()


def test_loaded_stage_generates_like_original(spark, tiny_model_path, tmp_path):
    stage = HuggingFaceCausalLM(
        modelName=tiny_model_path,
        inputCol="prompt",
        outputCol="result",
        task="completion",
    ).setModelParam(max_new_tokens=2)

    loaded = save_and_load(stage, str(tmp_path / "stage"))

    assert run_completion(spark, loaded) == run_completion(spark, stage)


@pytest.mark.parametrize("via", ["constructor", "setters"])
def test_explicit_none_params_round_trip(spark, tiny_model_path, tmp_path, via):
    params = dict(
        modelName=tiny_model_path,
        inputCol="prompt",
        outputCol="result",
        task="completion",
    )
    if via == "constructor":
        stage = HuggingFaceCausalLM(cachePath=None, deviceMap=None, **params)
    else:
        stage = HuggingFaceCausalLM(**params).setCachePath(None).setDeviceMap(None)
    stage.setModelParam(max_new_tokens=1)

    loaded = save_and_load(stage, str(tmp_path / "stage"))

    assert loaded.getCachePath() is None
    assert loaded.getDeviceMap() is None
    assert run_completion(spark, loaded) == run_completion(spark, stage)


@pytest.mark.parametrize(
    "location, params, model_config, error",
    [
        ("modelName", {}, {"device_map": "no-such-device"}, "no-such-device"),
        ("modelName", {}, {"torch_dtype": "int8"}, "torch.int8"),
        ("modelName", {"deviceMap": "no-such-device"}, {}, "no-such-device"),
        ("cachePath", {"deviceMap": "no-such-device"}, {}, "no-such-device"),
        ("modelName", {"torchDtype": "int8"}, {}, "torch.int8"),
        ("cachePath", {"torchDtype": "int8"}, {}, "torch.int8"),
        (
            "modelName",
            {"deviceMap": "no-such-device"},
            {"device_map": "cpu"},
            "no-such-device",
        ),
        ("modelName", {"torchDtype": "float32"}, {"torch_dtype": "int8"}, None),
    ],
    ids=[
        "control-modelConfig-device_map",
        "control-modelConfig-torch_dtype",
        "deviceMap-modelName",
        "deviceMap-cachePath",
        "torchDtype-modelName",
        "torchDtype-cachePath",
        "deviceMap-over-modelConfig",
        "torchDtype-over-modelConfig",
    ],
)
def test_device_map_and_torch_dtype_reach_from_pretrained(
    spark, tiny_model_path, location, params, model_config, error
):
    # from_pretrained rejects an unknown device and the non-floating dtype int8,
    # so an error that names the value shows that the value reached model loading.
    stage = (
        HuggingFaceCausalLM(
            inputCol="prompt",
            outputCol="result",
            task="completion",
            **{location: tiny_model_path},
            **params,
        )
        .setModelParam(max_new_tokens=1)
        .setModelConfig(**model_config)
    )

    if error is None:
        assert len(run_completion(spark, stage)) == 1
    else:
        with pytest.raises(Exception, match=error):
            run_completion(spark, stage)


def test_completion_moves_inputs_to_model_device(tiny_model_path):
    from transformers import AutoTokenizer

    # meta stands in for an accelerator, such as a model loaded with deviceMap="cuda".
    class RecordingModel:
        device = torch.device("meta")

        def generate(self, input_ids, **kwargs):
            self.input_device = input_ids.device
            return [[2, 3, 4]]

    model = RecordingModel()
    stage = HuggingFaceCausalLM(task="completion")

    result = stage._predict_single_completion(
        "Spark is", model, AutoTokenizer.from_pretrained(tiny_model_path)
    )

    assert model.input_device == model.device
    assert result == "Spark is fast"
