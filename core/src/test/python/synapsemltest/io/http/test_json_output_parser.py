# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import os
import tempfile
import unittest

from pyspark.sql.functions import col
from pyspark.sql.types import ArrayType, MapType, StringType, StructField, StructType

from synapse.ml.core.init_spark import init_spark
from synapse.ml.io.http import JSONOutputParser
from synapse.ml.io.http.ServingFunctions import string_to_response


spark = init_spark()


class JSONOutputParserTest(unittest.TestCase):
    def test_data_type_round_trip(self):
        struct_type = StructType([StructField("value", StringType())])
        data_types = [
            struct_type,
            ArrayType(struct_type),
            MapType(StringType(), struct_type),
            ArrayType(StringType()),
        ]

        for data_type in data_types:
            with self.subTest(data_type=data_type):
                self.assertEqual(
                    JSONOutputParser().setDataType(data_type).getDataType(), data_type
                )

    def test_data_type_survives_reload_set_transform_and_resave(self):
        narrow = StructType([StructField("a", StringType())])
        wide = StructType(
            [StructField("a", StringType()), StructField("b", StringType())]
        )
        responses = spark.createDataFrame([('{"a":"x","b":"y"}',)], ["body"])
        responses = responses.withColumn("response", string_to_response(col("body")))

        with tempfile.TemporaryDirectory() as directory:
            initial_path = os.path.join(directory, "initial")
            updated_path = os.path.join(directory, "updated")
            JSONOutputParser(
                inputCol="response", outputCol="parsed", dataType=narrow
            ).write().overwrite().save(initial_path)

            loaded = JSONOutputParser.load(initial_path).setDataType(wide)
            self.assertEqual(loaded.getDataType(), wide)
            self.assertEqual(
                loaded.transform(responses).select("parsed").first().parsed,
                ("x", "y"),
            )
            self.assertEqual(loaded.getDataType(), wide)

            loaded.write().overwrite().save(updated_path)
            reloaded = JSONOutputParser.load(updated_path)
            self.assertEqual(reloaded.getDataType(), wide)
            self.assertEqual(
                reloaded.transform(responses).select("parsed").first().parsed,
                ("x", "y"),
            )
