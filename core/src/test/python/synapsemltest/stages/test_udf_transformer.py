# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path

from pyspark.ml import Pipeline, PipelineModel
from pyspark.sql.functions import udf
from pyspark.sql.types import IntegerType
from synapse.ml.core.init_spark import init_spark
from synapse.ml.stages import UDFTransformer

spark = init_spark()

UNSAFE_DESERIALIZATION = "spark.synapseml.legacy.allowUnsafeJavaDeserialization"


@contextmanager
def trusted_legacy_load():
    previous = spark.conf.get(UNSAFE_DESERIALIZATION, None)
    try:
        spark.conf.set(UNSAFE_DESERIALIZATION, "true")
        yield
    finally:
        if previous is None:
            spark.conf.unset(UNSAFE_DESERIALIZATION)
        else:
            spark.conf.set(UNSAFE_DESERIALIZATION, previous)


# Lambdas are pickled by value, so Python workers do not need to import this module.
def old_udf():
    return udf(lambda value: value + 1, IntegerType())


def new_udf():
    return udf(lambda value: value + 10, IntegerType())


class UDFTransformerSpec(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.frame = spark.createDataFrame([(1,), (2,)], ["x"])

    def transformer(self):
        return UDFTransformer(
            inputCol="x",
            outputCol="y",
            udf=old_udf(),
        )

    def values(self, transformer):
        return [row.y for row in transformer.transform(self.frame).collect()]

    def load_transformer(self, path):
        with trusted_legacy_load():
            return UDFTransformer.load(str(path))

    def test_loaded_set_udf_updates_transform(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "transformer"
            self.transformer().write().save(str(path))
            loaded = self.load_transformer(path)

            replacement = new_udf()
            loaded.setUDF(replacement)

            self.assertIs(loaded.getUDF(), replacement)
            self.assertEqual(self.values(loaded), [11, 12])

    def test_loaded_set_udf_survives_another_save_and_load(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "transformer"
            updated_path = Path(directory) / "updated-transformer"
            self.transformer().write().save(str(path))
            loaded = self.load_transformer(path)

            loaded.setUDF(new_udf())
            loaded.write().save(str(updated_path))
            reloaded = self.load_transformer(updated_path)

            self.assertEqual(self.values(reloaded), [11, 12])

    def test_loaded_pipeline_model_stage_set_udf_updates_transform(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "pipeline-model"
            model = Pipeline(stages=[self.transformer()]).fit(self.frame)
            model.write().save(str(path))
            with trusted_legacy_load():
                loaded_model = PipelineModel.load(str(path))

            loaded_stage = loaded_model.stages[0]
            loaded_stage.setUDF(new_udf())

            self.assertEqual(self.values(loaded_stage), [11, 12])

    def test_loaded_copy_set_udf_updates_transform(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "transformer"
            self.transformer().write().save(str(path))
            loaded = self.load_transformer(path)

            copied = loaded.copy()
            copied.setUDF(new_udf())

            self.assertEqual(self.values(copied), [11, 12])

    def test_fresh_set_udf_updates_transform(self):
        transformer = self.transformer()

        transformer.setUDF(new_udf())

        self.assertEqual(self.values(transformer), [11, 12])


if __name__ == "__main__":
    unittest.main()
