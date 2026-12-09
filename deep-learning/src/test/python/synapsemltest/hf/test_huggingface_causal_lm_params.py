# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import pytest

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
