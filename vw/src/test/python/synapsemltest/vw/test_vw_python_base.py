# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

# Regression tests for microsoft/SynapseML#2922:
# VowpalWabbitPythonBase.setInitialModel was unreachable (the generated setter wins the MRO),
# returned None, set only the JVM param, and documented a trained model instead of bytes.
# The hand-written method has been removed so every public estimator resolves the generated
# setter (bytes in, Python + JVM params in sync, estimator out).

import unittest

# Initialize Spark explicitly so this file also runs standalone (in the full
# suite collection it is masked by neighboring modules such as test_vw.py
# calling init_spark() at import time; review comment on PR #2981).
from synapse.ml.core.init_spark import *

spark = init_spark()

from synapse.ml.vw.VowpalWabbitPythonBase import VowpalWabbitPythonBase

# All public estimators that must resolve setInitialModel from their generated base class.
from synapse.ml.vw.VowpalWabbitClassifier import VowpalWabbitClassifier
from synapse.ml.vw.VowpalWabbitRegressor import VowpalWabbitRegressor
from synapse.ml.vw.VowpalWabbitContextualBandit import VowpalWabbitContextualBandit
from synapse.ml.vw.VowpalWabbitGeneric import VowpalWabbitGeneric
from synapse.ml.vw.VowpalWabbitGenericProgressive import VowpalWabbitGenericProgressive

PUBLIC_ESTIMATORS = [
    VowpalWabbitClassifier,
    VowpalWabbitRegressor,
    VowpalWabbitContextualBandit,
    VowpalWabbitGeneric,
    VowpalWabbitGenericProgressive,
]


class VowpalWabbitPythonBaseSpec(unittest.TestCase):
    def test_handwritten_set_initial_model_removed(self):
        # The dead override must not exist on the hand-written base anymore.
        self.assertFalse(hasattr(VowpalWabbitPythonBase, "setInitialModel"))

    def test_direct_call_to_removed_setter_raises_attribute_error(self):
        # Before the fix this returned None while only setting the JVM param.
        with self.assertRaises(AttributeError):
            VowpalWabbitPythonBase.setInitialModel(None, None)

    def test_public_estimators_resolve_generated_setter(self):
        # Each public estimator must get setInitialModel from its generated base class
        # (e.g. _VowpalWabbitClassifier), never from VowpalWabbitPythonBase.
        for cls in PUBLIC_ESTIMATORS:
            with self.subTest(estimator=cls.__name__):
                owners = [k for k in cls.__mro__ if "setInitialModel" in vars(k)]
                self.assertEqual(
                    len(owners), 1, "setInitialModel must resolve to exactly one class"
                )
                self.assertIsNot(
                    owners[0],
                    VowpalWabbitPythonBase,
                    "the hand-written setter must not shadow the generated one",
                )

    def test_generated_setter_returns_estimator_and_takes_bytes(self):
        # Contract of the generated setter (Wrappable.scala): takes the model bytes,
        # sets the Python param and returns self. This mirrors test_vw.py::test_initial_model,
        # which fits with model.getNativeModel() output.
        estimator = VowpalWabbitClassifier()
        dummy_model_bytes = (
            b"\x1f\x8b\x08"  # placeholder bytes; no fit() is performed here
        )
        result = estimator.setInitialModel(dummy_model_bytes)

        self.assertIs(result, estimator)
        self.assertTrue(estimator.isSet(estimator.initialModel))
        self.assertEqual(estimator._paramMap[estimator.initialModel], dummy_model_bytes)


if __name__ == "__main__":
    unittest.main()
