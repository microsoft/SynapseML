# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import unittest

from pyspark.sql.types import ArrayType, MapType, StringType, StructField, StructType

from synapse.ml.core.init_spark import init_spark
from synapse.ml.io.http import JSONOutputParser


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
