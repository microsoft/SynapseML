# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

"""Run the published JVM native probes on the managed Spark driver and workers."""

import json
import platform

from pyspark.sql import SparkSession


def main():
    spark = SparkSession.builder.getOrCreate()
    context = spark.sparkContext
    conf = context.getConf()
    expected = conf.get("spark.synapseml.expectedSpark")
    manifest = conf.get("spark.synapseml.nativeManifest")
    if not expected or not manifest:
        raise RuntimeError("Missing Spark version or native build manifest")
    evidence = {
        "applicationId": context.applicationId,
        "sparkVersion": spark.version,
        "pythonVersion": platform.python_version(),
        "architecture": platform.machine(),
        "libc": platform.libc_ver(),
    }
    print("SYNAPSEML_FABRIC_E2E_DIAGNOSTIC=" + json.dumps(evidence), flush=True)
    probe = context._jvm.com.microsoft.azure.synapse.ml.nbtest.FabricNativeProbe
    evidence["native"] = probe.verify(spark._jsparkSession, expected, manifest)
    print("SYNAPSEML_FABRIC_E2E_RESULT=" + json.dumps(evidence), flush=True)


if __name__ == "__main__":
    main()
