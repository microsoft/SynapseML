// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.opencv

import com.microsoft.azure.synapse.ml.core.env.NativeLoader
import com.microsoft.azure.synapse.ml.core.env.SimulatedArchitecture.withArchitecture
import com.microsoft.azure.synapse.ml.core.test.base.TestBase
import org.apache.spark.ml.image.ImageSchema
import org.apache.spark.sql.Row
import org.opencv.core.CvType

import java.io.FileNotFoundException
import java.util.{Collections, Locale}

class OpenCVArmNativeSuite extends TestBase {
  private val isWindows: Boolean =
    System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("windows")

  private def assertResizeWorks(): Unit = {
    val image = Row(Row("synthetic", 2, 2, 3, CvType.CV_8UC3, Array.fill[Byte](2 * 2 * 3)(0)))
    val data = spark.createDataFrame(Collections.singletonList(image), ImageSchema.imageSchema)
    val transformer = new ImageTransformer().setInputCol("image").setOutputCol("resized").resize(1, 1)
    val resized = transformer.transform(data).select("resized.height", "resized.width").head()
    assert(resized.getInt(0) == 1 && resized.getInt(1) == 1)
  }

  test("ARM64 native library is packaged at the loader path and loads on ARM64 without poisoning x64") {
    if (NativeLoader.isArm64) {
      if (isWindows) {
        val error = intercept[UnsupportedOperationException] {
          OpenCVUtils.loadOpenCVFunc(Iterator.empty)
        }
        assert(error.getMessage.contains("OpenCV image transformation is not supported on ARM"))
        assert(error.getMessage.contains("/ARMv8/"))
        assert(error.getCause.isInstanceOf[FileNotFoundException])
      } else {
        assertResizeWorks()
      }
    } else {
      withArchitecture("aarch64") {
        for (_ <- 1 to 2) {
          val error = intercept[UnsupportedOperationException] {
            OpenCVUtils.loadOpenCVFunc(Iterator.empty)
          }
          assert(error.getMessage.contains("/ARMv8/"))
          assert(error.getMessage.contains("x64 compute"))
          if (isWindows) {
            assert(error.getMessage.contains("OpenCV image transformation is not supported on ARM"))
            assert(error.getCause.isInstanceOf[FileNotFoundException])
          } else {
            assert(error.getMessage.contains("OpenCV image transformation could not load its ARM64 native library"))
            assert(error.getCause.isInstanceOf[UnsatisfiedLinkError])
          }
        }
      }
      assertResizeWorks()
    }
  }
}
