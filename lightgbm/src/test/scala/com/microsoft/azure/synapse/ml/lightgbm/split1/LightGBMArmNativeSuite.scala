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

  // Uses enough rows for LightGBM to split, so the native tree-building code runs.
  private def fitAndVerify(): Unit = {
    import spark.implicits._
    val train = (0 until 200).map { i =>
      val x = i / 200.0
      (if (x > 0.5) 1.0 else 0.0, Vectors.dense(x))
    }.toDF("label", "features")
    val model = new LightGBMRegressor().setNumIterations(5).setNumThreads(1).setNumTasks(1)
      .fit(train.repartition(1))
    val probe = Seq((0.0, Vectors.dense(0.1)), (1.0, Vectors.dense(0.9))).toDF("label", "features")
    val predictions = model.transform(probe).orderBy("label").select("prediction").as[Double].collect()
    assert(predictions.length == 2)
    assert(predictions(1) > predictions(0) + 0.1,
      s"Expected the trained model to separate low and high inputs, got ${predictions.toSeq}")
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
        fitAndVerify()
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
      fitAndVerify()
    }
  }
}
