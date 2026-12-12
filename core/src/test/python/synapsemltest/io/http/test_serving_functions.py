# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import unittest

from pyspark.sql.functions import col

from synapse.ml.core.init_spark import init_spark
from synapse.ml.io.http.ServingFunctions import string_to_response

spark = init_spark()


class ServingFunctionsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.df = spark.createDataFrame(
            [("hello", 201, "Created")], "body string, code int, reason string"
        )

    def assert_response(self, response, code, reason):
        reply = self.df.select(response.alias("reply")).first().reply
        self.assertEqual(reply.statusLine.statusCode, code)
        self.assertEqual(reply.statusLine.reasonPhrase, reason)
        self.assertEqual(bytes(reply.entity.content).decode("utf-8"), "hello")

    def test_string_to_response_defaults_to_success(self):
        self.assert_response(string_to_response(col("body")), 200, "Success")

    def test_string_to_response_accepts_custom_status(self):
        self.assert_response(
            string_to_response(col("body"), 404, "Not Found"), 404, "Not Found"
        )
        self.assert_response(
            string_to_response(col("body"), code=col("code"), reason=col("reason")),
            201,
            "Created",
        )


if __name__ == "__main__":
    unittest.main()
