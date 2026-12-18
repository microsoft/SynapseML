# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import json
import pickle
import tempfile
import unittest

from synapse.ml.causal.DiffInDiffEstimator import DiffInDiffEstimator
from synapse.ml.causal.DiffInDiffModel import DiffInDiffModel
from synapse.ml.causal.SyntheticControlEstimator import SyntheticControlEstimator
from synapse.ml.causal.SyntheticDiffInDiffEstimator import (
    SyntheticDiffInDiffEstimator,
)
from synapse.ml.core.init_spark import init_spark

spark = init_spark()


class DiffInDiffModelSpec(unittest.TestCase):
    def test_summary_is_available_after_save_and_load(self):
        rows = []
        for treatment in range(2):
            for post_treatment in range(2):
                for index in range(10):
                    outcome = (
                        2.0
                        + 5.0 * treatment
                        + 3.0 * post_treatment
                        + 2.0 * treatment * post_treatment
                        + 0.1 * (index % 3)
                    )
                    rows.append((treatment, post_treatment, outcome))
        data = spark.createDataFrame(
            rows,
            ["treatment", "postTreatment", "outcome"],
        )
        model = DiffInDiffEstimator(
            treatmentCol="treatment",
            postTreatmentCol="postTreatment",
            outcomeCol="outcome",
        ).fit(data)
        self.assertIsNone(model.lossHistoryTimeWeights)
        self.assertIsNone(model.lossHistoryUnitWeights)

        with tempfile.TemporaryDirectory() as directory:
            path = directory + "/diff-in-diff-model"
            model.write().save(path)
            loaded = DiffInDiffModel.load(path)

            self.assertAlmostEqual(loaded.treatmentEffect, model.treatmentEffect)
            self.assertAlmostEqual(loaded.standardError, model.standardError)
            self.assertIsNone(loaded.lossHistoryTimeWeights)
            self.assertIsNone(loaded.lossHistoryUnitWeights)

    def test_loss_histories_are_python_lists_after_fit_and_load(self):
        model = SyntheticDiffInDiffEstimator(
            treatmentCol="treatment",
            postTreatmentCol="postTreatment",
            outcomeCol="outcome",
            unitCol="Unit",
            timeCol="Time",
            maxIter=5,
        ).fit(self._panel())

        self._assert_loss_histories_are_python_lists(
            model, "fitted", ("lossHistoryTimeWeights", "lossHistoryUnitWeights")
        )

        with tempfile.TemporaryDirectory() as directory:
            path = directory + "/synthetic-diff-in-diff-model"
            model.write().save(path)
            loaded = DiffInDiffModel.load(path)

            self._assert_loss_histories_are_python_lists(
                loaded,
                "loaded",
                ("lossHistoryTimeWeights", "lossHistoryUnitWeights"),
            )
            self.assertEqual(
                loaded.lossHistoryTimeWeights, model.lossHistoryTimeWeights
            )
            self.assertEqual(
                loaded.lossHistoryUnitWeights, model.lossHistoryUnitWeights
            )

    def test_synthetic_control_has_only_unit_loss_history(self):
        model = SyntheticControlEstimator(
            treatmentCol="treatment",
            postTreatmentCol="postTreatment",
            outcomeCol="outcome",
            unitCol="Unit",
            timeCol="Time",
            maxIter=5,
        ).fit(self._panel())

        self.assertIsNone(model.lossHistoryTimeWeights)
        self._assert_loss_histories_are_python_lists(
            model, "fitted", ("lossHistoryUnitWeights",)
        )

        with tempfile.TemporaryDirectory() as directory:
            path = directory + "/synthetic-control-model"
            model.write().save(path)
            loaded = DiffInDiffModel.load(path)

            self.assertIsNone(loaded.lossHistoryTimeWeights)
            self._assert_loss_histories_are_python_lists(
                loaded, "loaded", ("lossHistoryUnitWeights",)
            )
            self.assertEqual(
                loaded.lossHistoryUnitWeights, model.lossHistoryUnitWeights
            )

    def _panel(self):
        rows = []
        for unit in range(6):
            for time in range(6):
                treatment = 1 if unit < 2 else 0
                post_treatment = 1 if time >= 4 else 0
                outcome = float(
                    unit
                    + 0.5 * time
                    + 2.0 * treatment * post_treatment
                    + 0.01 * ((unit * 7 + time * 3) % 5)
                )
                rows.append((unit, time, treatment, post_treatment, outcome))
        return spark.createDataFrame(
            rows,
            ["Unit", "Time", "treatment", "postTreatment", "outcome"],
        )

    def _assert_loss_histories_are_python_lists(
        self, model, model_state, property_names
    ):
        for property_name in property_names:
            with self.subTest(model_state=model_state, property_name=property_name):
                value = getattr(model, property_name)
                self.assertIsInstance(value, list)
                self.assertTrue(value)
                self.assertTrue(all(isinstance(item, float) for item in value))
                self.assertEqual(json.loads(json.dumps(value)), value)
                self.assertEqual(pickle.loads(pickle.dumps(value)), value)


if __name__ == "__main__":
    unittest.main()
