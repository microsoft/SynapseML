// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.nbtest

import com.microsoft.azure.synapse.ml.core.test.base.TestBase

class FabricNativeProbeSuite extends TestBase {
  test("Fabric supports the branch Spark minor on Linux x64, never a different VHD or Spark 4.0") {
    Seq("3.5", "4.1", "4.3").foreach { version =>
      FabricNativeProbe.checkRuntime(s"$version.0", s"$version.1.5.5", "amd64")
    }
    Seq(("4.0.1", "4.0.1", "amd64"), ("4.3.0", "4.1.1", "x86_64"), ("3.5.0", "3.5.1", "aarch64"))
      .foreach { case (expected, actual, arch) =>
        intercept[IllegalArgumentException](FabricNativeProbe.checkRuntime(expected, actual, arch))
      }
  }

  test("local Spark cannot provide managed Fabric evidence") {
    val failure = intercept[IllegalArgumentException](FabricNativeProbe.verify(spark, spark.version, ""))
    assert(failure.getMessage.contains("remote executors"))
  }

  test("the native Fabric workload exercises all four public APIs offline") {
    assume(System.getProperty("os.name") == "Linux" && Set("amd64", "x86_64")(System.getProperty("os.arch")))
    assert(FabricNativeProbe.NativeEvidence.nonEmpty)
    FabricNativeOperators.verify(spark)
  }
}
