// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.lightgbm.split1

import com.microsoft.azure.synapse.ml.core.env.NativeLoader
import com.microsoft.azure.synapse.ml.core.env.SimulatedArchitecture.withArchitecture
import com.microsoft.azure.synapse.ml.core.test.base.TestBase
import com.microsoft.azure.synapse.ml.lightgbm.LightGBMRegressor

import java.io.FileNotFoundException
import java.util.Locale

import org.apache.spark.ml.linalg.Vectors
import org.apache.spark.sql.DataFrame

class LightGBMArmNativeSuite extends TestBase {
  private def arm64ResourcePrefix: Option[String] = {
    val os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT)
    val osDir =
      if (os.contains("linux")) Some("linux")
      else if (os.contains("windows")) Some("windows")
      else if (os.contains("mac") || os.contains("darwin")) Some("osx")
      else None
    osDir.map(dir => s"/com/microsoft/ml/lightgbm/$dir/aarch64/")
  }

  private def arm64NativeResourcePaths: Seq[String] = {
    val osPrefix = NativeLoader.getOSPrefix
    val libs = Seq(
      System.mapLibraryName(osPrefix + "_lightgbm"),
      System.mapLibraryName(osPrefix + "_lightgbm_swig")
    )
    arm64ResourcePrefix.toSeq.flatMap(prefix => libs.map(prefix + _))
  }

  private def fitAndVerify(data: DataFrame): Unit = {
    val model = new LightGBMRegressor().setNumIterations(1).setNumThreads(1).setNumTasks(1)
      .fit(data.repartition(1))
    assert(model.transform(data).select("prediction").collect().length == 2)
  }

  test("ARM native loading matches bundled resources without breaking x64 training") {
    import spark.implicits._
    val data = Seq((0.0, Vectors.dense(0.0)), (1.0, Vectors.dense(1.0))).toDF("label", "features")
    val resourcePaths = arm64NativeResourcePaths
    val bundledPaths = resourcePaths.filter(path => Option(classOf[NativeLoader].getResource(path)).isDefined)
    assert(
      bundledPaths.isEmpty || bundledPaths.length == resourcePaths.length,
      s"Expected either all or none of the ARM64 LightGBM resources on classpath, found: $bundledPaths")
    val hasArm64Bundle = bundledPaths.nonEmpty
    val bundleRequested = sys.env.get("SYNAPSEML_LIGHTGBM_ARM64_NATIVES_DIR").exists(_.trim.nonEmpty) ||
      sys.env.get("SYNAPSEML_REQUIRE_LIGHTGBM_ARM64_NATIVES").exists(_.trim.equalsIgnoreCase("true"))
    assert(!bundleRequested || hasArm64Bundle,
      s"ARM64 LightGBM natives were requested but are not on the test classpath at $resourcePaths")

    if (NativeLoader.isArm64) {
      if (hasArm64Bundle) {
        fitAndVerify(data)
      } else {
        val error = intercept[UnsupportedOperationException] {
          new LightGBMRegressor().fit(data)
        }
        assert(error.getMessage.contains("LightGBM is not supported on ARM"))
        assert(error.getMessage.contains("x64 compute"))
        assert(error.getCause.isInstanceOf[FileNotFoundException])
      }
    } else {
      val error = withArchitecture("aarch64") {
        intercept[UnsupportedOperationException] {
          new LightGBMRegressor().fit(data)
        }
      }
      if (hasArm64Bundle) {
        assert(error.getMessage.contains("LightGBM could not load its ARM64 native library"))
        assert(error.getMessage.contains("x64 compute"))
        assert(error.getCause.isInstanceOf[UnsatisfiedLinkError])
      } else {
        assert(error.getMessage.contains("LightGBM is not supported on ARM"))
        assert(error.getMessage.contains("x64 compute"))
        assert(error.getCause.isInstanceOf[FileNotFoundException])
      }
      fitAndVerify(data)
    }
  }
}
