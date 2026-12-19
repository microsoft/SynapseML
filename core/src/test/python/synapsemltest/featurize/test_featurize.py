# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import math
import tempfile
import unittest
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.sql import types as t

from synapse.ml.core.init_spark import init_spark
from synapse.ml.featurize import Featurize, ValueIndexer, ValueIndexerModel
from synapse.ml.stages import Explode

spark = init_spark()


class FeaturizeSpec(unittest.TestCase):
    def test_unset_uid_default_survives_copy_and_load(self):
        stage = Explode(inputCol="items", outputCol=None)
        other = Explode(inputCol="items")
        expected = stage.uid + "_output"
        self.assertNotEqual(stage.getOutputCol(), other.getOutputCol())
        self.assertEqual(stage.copy({}).getOutputCol(), expected)
        self.assertEqual(stage.copy({stage.outputCol: "out"}).getOutputCol(), "out")
        self.assertFalse(stage.isSet(stage.outputCol))
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "explode")
            stage.write().save(path)
            loaded = Explode.load(path)
        self.assertEqual(loaded.uid, stage.uid)
        self.assertFalse(loaded.isSet(loaded.outputCol))
        self.assertEqual(loaded.getOutputCol(), expected)
        loaded.setParams(outputCol="chosen")
        loaded.setParams()
        self.assertEqual(loaded.getOutputCol(), "chosen")
        loaded.setParams(outputCol=None)
        self.assertTrue(loaded.isSet(loaded.outputCol))
        self.assertIsNone(loaded.getOutputCol())
        loaded.clear(loaded.outputCol)
        self.assertEqual(loaded.getOutputCol(), expected)

    def test_fitted_model_uid_matches_its_saved_default(self):
        data = spark.sql("SELECT 'x' AS token")
        model = ValueIndexer(inputCol="token", outputCol="indexed").fit(data)
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "index")
            model.write().save(path)
            loaded = ValueIndexerModel.load(path)
        self.assertEqual(loaded.uid, model.uid)
        expected = model.uid + "_output"
        for stage in (model, loaded):
            self.assertEqual(stage.getOutputCol(), "indexed")
            stage.clear(stage.outputCol)
            self.assertEqual(stage.getOutputCol(), expected)
            self.assertEqual(stage.transform(data).select(expected).first()[0], 0)

    def test_model_uid_default_survives_java_round_trip(self):
        first = ValueIndexerModel()
        second = ValueIndexerModel(outputCol="chosen")
        self.assertEqual(first.getOutputCol(), first.uid + "_output")
        self.assertFalse(first.isSet(first.outputCol))
        self.assertEqual(second.getOutputCol(), "chosen")

        second._transfer_params_to_java()
        restored = ValueIndexerModel._from_java(second._java_obj)
        self.assertEqual(restored.getOutputCol(), "chosen")
        restored.clear(restored.outputCol)
        self.assertEqual(restored.getOutputCol(), second.uid + "_output")
        self.assertEqual(restored.getInputCol(), "input")

    def test_keep_preserves_missing_numeric_rows_in_pipeline(self):
        schema = t.StructType(
            [
                t.StructField("id", t.IntegerType(), nullable=False),
                t.StructField("value", t.DoubleType(), nullable=True),
            ],
        )
        dataset = spark.createDataFrame(
            [(0, 1.0), (1, None), (2, float("nan")), (3, 4.0)],
            schema,
        )
        featurize = (
            Featurize()
            .setInputCols(["value"])
            .setOutputCol("features")
            .setImputeMissing(False)
            .setVectorAssemblerHandleInvalid("keep")
        )

        self.assertEqual(featurize.getVectorAssemblerHandleInvalid(), "keep")
        result = Pipeline(stages=[featurize]).fit(dataset).transform(dataset)
        by_id = {
            row.id: row.features[0] for row in result.select("id", "features").collect()
        }

        self.assertEqual(set(by_id), {0, 1, 2, 3})
        self.assertEqual(by_id[0], 1.0)
        self.assertTrue(math.isnan(by_id[1]))
        self.assertTrue(math.isnan(by_id[2]))
        self.assertEqual(by_id[3], 4.0)


if __name__ == "__main__":
    unittest.main()
