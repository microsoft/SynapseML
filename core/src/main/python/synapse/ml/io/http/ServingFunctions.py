# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import pyspark
from pyspark import SparkContext
from pyspark.sql.column import Column
from pyspark.sql.functions import lit


def _http_schema():
    return (
        SparkContext._active_spark_context._jvm.com.microsoft.azure.synapse.ml.io.http.HTTPSchema
    )


def string_to_response(c, code=200, reason="Success"):
    """
    Convert a string column into an HTTP response column.

    Args:
        c: The string column to use as the response body.
        code: The HTTP status code, as an int or a Column.
        reason: The HTTP reason phrase, as a string or a Column.
    """
    # Py4J cannot apply Scala default arguments, so pass all three columns.
    code = code if isinstance(code, Column) else lit(code)
    reason = reason if isinstance(reason, Column) else lit(reason)
    return Column(_http_schema().string_to_response(c._jc, code._jc, reason._jc))


def request_to_string(c):
    return Column(_http_schema().request_to_string(c._jc))
