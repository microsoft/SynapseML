# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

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
