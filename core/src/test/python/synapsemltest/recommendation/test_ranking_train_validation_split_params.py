# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import shutil
import tempfile
import unittest

from pyspark.ml.recommendation import ALS
from pyspark.ml.tuning import ParamGridBuilder
from synapse.ml.core.init_spark import init_spark
from synapse.ml.recommendation import RankingEvaluator
from synapse.ml.recommendation import RankingTrainValidationSplit

spark = init_spark()


class RankingTrainValidationSplitParamsSpec(unittest.TestCase):
    def test_custom_params_survive_save_load(self):
        als = ALS(userCol="user", itemCol="item", ratingCol="rating")
        param_grid = ParamGridBuilder().addGrid(als.regParam, [0.1]).build()
        split = (
            RankingTrainValidationSplit(
                estimator=als,
                evaluator=RankingEvaluator(),
            )
            .setEstimatorParamMaps(param_grid)
            .setMinRatingsU(11)
            .setMinRatingsI(13)
            .setParallelism(4)
        )
        directory = tempfile.mkdtemp()

        try:
            path = directory + "/ranking-train-validation-split"
            split.write().overwrite().save(path)
            loaded = RankingTrainValidationSplit.load(path)

            self.assertEqual(loaded.getMinRatingsU(), 11)
            self.assertEqual(loaded.getMinRatingsI(), 13)
            self.assertEqual(loaded.getParallelism(), 4)
        finally:
            shutil.rmtree(directory)


if __name__ == "__main__":
    unittest.main()
