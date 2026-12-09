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

        java_split = split._to_java()  # the JVM estimator that fit() and save() use
        self.assertEqual(java_split.getMinRatingsU(), 11)
        self.assertEqual(java_split.getMinRatingsI(), 13)
        self.assertEqual(java_split.getParallelism(), 4)

        key = "spark.synapseml.legacy.allowUnsafeJavaDeserialization"
        previous = spark.conf.get(key, None)
        directory = tempfile.mkdtemp()

        try:
            path = directory + "/ranking-train-validation-split"
            split.write().overwrite().save(path)
            # estimatorParamMaps is Java-serialized; this test trusts the file it just wrote.
            spark.conf.set(key, "true")
            loaded = RankingTrainValidationSplit.load(path)

            self.assertEqual(loaded.getMinRatingsU(), 11)
            self.assertEqual(loaded.getMinRatingsI(), 13)
            self.assertEqual(loaded.getParallelism(), 4)
        finally:
            if previous is None:
                spark.conf.unset(key)
            else:
                spark.conf.set(key, previous)
            shutil.rmtree(directory)


if __name__ == "__main__":
    unittest.main()
