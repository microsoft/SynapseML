# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import unittest

import synapse.ml.lightgbm as lgbm
from synapse.ml.core.init_spark import init_spark

spark = init_spark()


class LightGBMModelSetterTests(unittest.TestCase):
    def test_predict_disable_shape_check(self):
        model_types = [
            lgbm.LightGBMClassificationModel,
            lgbm.LightGBMRegressionModel,
            lgbm.LightGBMRankerModel,
        ]

        for model_type in model_types:
            with self.subTest(model=model_type.__name__):
                model = model_type()
                self.assertIs(model.setPredictDisableShapeCheck(True), model)
                self.assertTrue(model.getPredictDisableShapeCheck())
                self.assertTrue(model._java_obj.getPredictDisableShapeCheck())

                self.assertIs(model.setPredictDisableShapeCheck(False), model)
                self.assertFalse(model.getPredictDisableShapeCheck())
                self.assertFalse(model._java_obj.getPredictDisableShapeCheck())

                self.assertIs(model.setPredictDisableShapeCheck(None), model)
                self.assertFalse(model.getPredictDisableShapeCheck())
                self.assertFalse(model._java_obj.getPredictDisableShapeCheck())

                model.setPredictDisableShapeCheck(True)
                copied_model = model.copy()
                self.assertTrue(copied_model.getPredictDisableShapeCheck())
                self.assertTrue(copied_model._java_obj.getPredictDisableShapeCheck())
