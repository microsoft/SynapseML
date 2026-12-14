# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import tempfile
import unittest

from pyspark.ml.recommendation import ALS
from pyspark.ml.tuning import ParamGridBuilder
from synapse.ml.core.init_spark import init_spark
from synapse.ml.recommendation import RankingEvaluator
from synapse.ml.recommendation import RankingTrainValidationSplit
from synapse.ml.recommendation import RankingTrainValidationSplitModel

spark = init_spark()


class RankingTrainValidationSplitModelSpec(unittest.TestCase):
    def test_validation_metrics_are_a_list_of_floats(self):
        ratings = spark.createDataFrame(
            [(u, i, float((u + i) % 5 + 1)) for u in range(10) for i in range(8)],
            "user int, item int, rating double",
        )
        als = ALS(userCol="user", itemCol="item", ratingCol="rating", rank=3, maxIter=3)
        param_grid = ParamGridBuilder().addGrid(als.regParam, [0.1, 1.0]).build()
        model = (
            RankingTrainValidationSplit(estimator=als, evaluator=RankingEvaluator(k=3))
            .setEstimatorParamMaps(param_grid)
            .fit(ratings)
        )

        metrics = model.getValidationMetrics()
        self.assertIsInstance(metrics, list)
        self.assertEqual(len(metrics), 2)
        self.assertTrue(all(isinstance(metric, float) for metric in metrics))

        with tempfile.TemporaryDirectory() as directory:
            model.write().overwrite().save(directory + "/model")
            loaded = RankingTrainValidationSplitModel.load(directory + "/model")
            self.assertEqual(loaded.getValidationMetrics(), metrics)


if __name__ == "__main__":
    unittest.main()
