# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import unittest

from pyspark.ml.linalg import Vectors

import synapse.ml.lightgbm as lgbm
from synapse.ml.core.init_spark import init_spark

spark = init_spark()


class LightGBMFeatureShapsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        train = spark.createDataFrame(
            [
                (
                    float(i % 7),
                    float(i % 7 > 3),
                    f"q{i % 6}",
                    Vectors.dense(float(i % 7), float(i % 5), float(i % 2)),
                )
                for i in range(60)
            ],
            ["label", "binaryLabel", "query", "features"],
        ).coalesce(1)
        params = dict(
            numIterations=5,
            numLeaves=3,
            minDataInLeaf=1,
            numTasks=1,
            numThreads=1,
            verbosity=-1,
        )
        # SHAP values add up to the raw score: the prediction for regression and
        # ranking, and the positive-class margin for binary classification.
        cls.models = [
            (lgbm.LightGBMRegressor(**params).fit(train), lambda r: r.prediction),
            (
                lgbm.LightGBMClassifier(labelCol="binaryLabel", **params).fit(train),
                lambda r: r.rawPrediction[1],
            ),
            (
                lgbm.LightGBMRanker(groupCol="query", **params).fit(train),
                lambda r: r.prediction,
            ),
        ]

    def test_feature_shaps_sum_to_prediction(self):
        vectors = [
            Vectors.dense([5.0, 2.0, 0.0]),
            Vectors.sparse(3, [0, 2], [1.0, 1.0]),
        ]
        for model, raw_score in self.models:
            for vector in vectors:
                with self.subTest(
                    model=type(model).__name__, vector=type(vector).__name__
                ):
                    shaps = model.getFeatureShaps(vector)
                    self.assertIsInstance(shaps, list)
                    self.assertEqual(len(shaps), vector.size + 1)
                    self.assertTrue(all(isinstance(s, float) for s in shaps))
                    scored = model.transform(
                        spark.createDataFrame([(vector,)], ["features"])
                    ).first()
                    self.assertAlmostEqual(sum(shaps), raw_score(scored))

    def test_feature_shaps_rejects_non_vectors(self):
        model, _ = self.models[0]
        with self.assertRaises(TypeError):
            model.getFeatureShaps([5.0, 2.0, 0.0])


if __name__ == "__main__":
    unittest.main()
