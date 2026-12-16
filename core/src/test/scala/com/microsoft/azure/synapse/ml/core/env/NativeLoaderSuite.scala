// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.core.env

import com.microsoft.azure.synapse.ml.core.env.SimulatedArchitecture.withArchitecture
import com.microsoft.azure.synapse.ml.core.test.base.TestBase

class NativeLoaderSuite extends TestBase {
  private val platforms = Seq("Linux" -> "linux", "Windows 11" -> "windows", "Mac OS X" -> "osx")

  test("ARM64 aliases select ARM resources instead of x64 resources") {
    for (arch <- Seq("aarch64", "arm64", "ARM64")) {
      withArchitecture(arch) {
        assert(NativeLoader.isArm64)
        assert(NativeLoader.getResourcesPath("/native").endsWith("/aarch64/"))
      }
    }
    for ((os, prefix) <- platforms) {
      assert(NativeLoader.getResourcesPath("/native", os, true) == s"/native/$prefix/aarch64/")
      assert(NativeLoader.getResourcesPath("/native", os, true, "ARMv8") == s"/native/$prefix/ARMv8/")
      assert(NativeLoader.getResourcesPath("/native", os, false, "ARMv8") == s"/native/$prefix/x86_64/")
    }
  }

  test("x64 resource paths remain unchanged") {
    for (arch <- Seq("amd64", "x86_64")) {
      withArchitecture(arch) {
        assert(!NativeLoader.isArm64)
        assert(NativeLoader.getResourcesPath("/native").endsWith("/x86_64/"))
      }
    }
    for ((os, prefix) <- platforms) {
      assert(NativeLoader.getResourcesPath("/native", os, false) == s"/native/$prefix/x86_64/")
    }
  }

  test("simulated ARM64 does not change the architecture seen by other threads") {
    val hostIsArm64 = NativeLoader.isArm64
    var otherThreadIsArm64 = !hostIsArm64
    withArchitecture(if (hostIsArm64) "amd64" else "aarch64") {
      val thread = new Thread(new Runnable {
        override def run(): Unit = otherThreadIsArm64 = NativeLoader.isArm64
      })
      thread.start()
      thread.join()
      assert(NativeLoader.isArm64 != hostIsArm64)
    }
    assert(otherThreadIsArm64 == hostIsArm64)
    assert(NativeLoader.isArm64 == hostIsArm64)
  }

  test("missing ARM native reports the component and remediation on repeated calls") {
    withArchitecture("aarch64") {
      val loader = new NativeLoader("/missing-test-native", "Test operator")
      for (_ <- 1 to 2) {
        val error = intercept[UnsupportedOperationException] {
          loader.loadLibraryByName("synapseml_nonexistent_test_native")
        }
        assert(error.getMessage.contains("Test operator is not supported on ARM"))
        assert(error.getMessage.contains("x64 compute"))
        assert(error.getMessage.contains("/aarch64/"))
        assert(error.getCause.isInstanceOf[java.io.FileNotFoundException])
        assert(error.getSuppressed.exists {
          case systemError: UnsatisfiedLinkError =>
            systemError.getMessage.contains("synapseml_nonexistent_test_native")
          case _ => false
        })
      }
    }
  }

  test("missing x64 native retains its existing error type") {
    withArchitecture("amd64") {
      intercept[UnsatisfiedLinkError] {
        new NativeLoader("/missing-test-native").loadLibraryByName("synapseml_nonexistent_test_native")
      }
    }
  }
}
