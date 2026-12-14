# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import os
import tempfile
import unittest

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import VectorAssembler

from synapse.ml.core.init_spark import init_spark
from synapse.ml.explainers.ICETransformer import ICETransformer

spark = init_spark()


class ICETransformerSpec(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data = spark.createDataFrame(
            [
                (-3.0, 0, 0.0),
                (-2.0, 1, 0.0),
                (-1.0, 0, 0.0),
                (1.0, 1, 1.0),
                (2.0, 0, 1.0),
                (3.0, 1, 1.0),
            ],
            ["numeric", "category", "label"],
        )
        cls.model = Pipeline(
            stages=[
                VectorAssembler(
                    inputCols=["numeric", "category"], outputCol="features"
                ),
                LogisticRegression(),
            ]
        ).fit(cls.data)

    def _make_ice(self):
        return ICETransformer(
            model=self.model,
            targetCol="probability",
            targetClasses=[1],
            categoricalFeatures=[
                {"name": "category", "outputColName": "category_initial"}
            ],
            numericFeatures=[{"name": "numeric", "outputColName": "numeric_initial"}],
            kind="average",
        )

    def test_getters_return_configured_features(self):
        ice = self._make_ice()

        self.assertEqual(
            ice.getCategoricalFeatures()[0]["outputColName"], "category_initial"
        )
        self.assertEqual(
            ice.getNumericFeatures()[0]["outputColName"], "numeric_initial"
        )

    def test_features_survive_reload_set_transform_and_resave(self):
        ice = self._make_ice()

        with tempfile.TemporaryDirectory() as directory:
            initial_path = os.path.join(directory, "initial")
            updated_path = os.path.join(directory, "updated")
            ice.write().overwrite().save(initial_path)

            loaded = ICETransformer.load(initial_path)
            loaded.setCategoricalFeatures(
                [{"name": "category", "outputColName": "category_updated"}]
            )
            loaded.setNumericFeatures(
                [{"name": "numeric", "outputColName": "numeric_updated"}]
            )

            output = loaded.transform(self.data)
            self.assertIn("category_updated", output.columns)
            self.assertIn("numeric_updated", output.columns)
            self.assertNotIn("category_initial", output.columns)
            self.assertNotIn("numeric_initial", output.columns)
            output.collect()

            loaded.write().overwrite().save(updated_path)
            reloaded = ICETransformer.load(updated_path)
            self.assertEqual(
                reloaded.getCategoricalFeatures()[0]["outputColName"],
                "category_updated",
            )
            self.assertEqual(
                reloaded.getNumericFeatures()[0]["outputColName"], "numeric_updated"
            )

            reloaded_output = reloaded.transform(self.data)
            self.assertIn("category_updated", reloaded_output.columns)
            self.assertIn("numeric_updated", reloaded_output.columns)
            reloaded_output.collect()

    def test_empty_categorical_features_clears_jvm_features(self):
        ice = ICETransformer(
            model=self.model,
            targetCol="probability",
            targetClasses=[1],
            numericFeatures=["numeric"],
            kind="average",
        )

        ice.setCategoricalFeatures(["missing_category"]).setCategoricalFeatures([])

        self.assertEqual(ice._java_obj.getCategoricalFeatures().size(), 0)
        output = ice.transform(self.data)
        self.assertIn("numeric_dependence", output.columns)
        self.assertNotIn("missing_category_dependence", output.columns)
        output.collect()

    def test_empty_numeric_features_clears_jvm_features(self):
        ice = ICETransformer(
            model=self.model,
            targetCol="probability",
            targetClasses=[1],
            categoricalFeatures=["category"],
            kind="average",
        )

        ice.setNumericFeatures(["missing_numeric"]).setNumericFeatures([])

        self.assertEqual(ice._java_obj.getNumericFeatures().size(), 0)
        output = ice.transform(self.data)
        self.assertIn("category_dependence", output.columns)
        self.assertNotIn("missing_numeric_dependence", output.columns)
        output.collect()


if __name__ == "__main__":
    unittest.main()
