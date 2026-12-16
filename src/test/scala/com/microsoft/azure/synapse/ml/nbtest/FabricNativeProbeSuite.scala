// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.nbtest

import com.microsoft.azure.synapse.ml.core.test.base.TestBase

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.util.Comparator

class FabricNativeProbeSuite extends TestBase {
  private def withTempDir(action: Path => Unit): Unit = {
    val dir = Files.createTempDirectory("fabric-native-probe-abi")
    try {
      action(dir)
    } finally {
      val walk = Files.walk(dir)
      try {
        walk.sorted(Comparator.reverseOrder()).forEach { path =>
          Files.deleteIfExists(path)
          ()
        }
      } finally {
        walk.close()
      }
    }
  }

  private def writeLib(dir: Path, name: String, content: String): Path =
    Files.write(dir.resolve(name), content.getBytes(StandardCharsets.ISO_8859_1))

  test("Fabric supports the branch Spark minor on Linux x64, never a different VHD or Spark 4.0") {
    Seq("3.5", "4.1", "4.3").foreach { version =>
      FabricNativeProbe.checkRuntime(s"$version.0", s"$version.1.5.5", "amd64")
    }
    Seq(("4.0.1", "4.0.1", "amd64"), ("4.3.0", "4.1.1", "x86_64"), ("3.5.0", "3.5.1", "aarch64"))
      .foreach { case (expected, actual, arch) =>
        intercept[IllegalArgumentException](FabricNativeProbe.checkRuntime(expected, actual, arch))
      }
  }

  test("ABI mapping lookup accepts versioned and SONAME libc and libstdc++ paths while ignoring decoys") {
    val decoys = Set(
      "libc-2.31.so",
      "libstdc++.so.6",
      "/lib/x86_64-linux-gnu/libc-2.31.so (deleted)",
      "/lib/x86_64-linux-gnu/libc.so.6 (deleted)",
      "/tmp/libc.so.6/decoy.so",
      "/lib/x86_64-linux-gnu/libc.so",
      "/lib/x86_64-linux-gnu/libc.so.60",
      "/lib/x86_64-linux-gnu/libc-2.so",
      "/lib/x86_64-linux-gnu/libc-2.31.so.bak",
      "/lib/x86_64-linux-gnu/libc-foo.so",
      "/lib/x86_64-linux-gnu/libc++.so.1",
      "/lib/x86_64-linux-gnu/libcrypto.so.3",
      "/usr/lib/x86_64-linux-gnu/libstdc++.so.6.0.28 (deleted)",
      "/usr/lib/x86_64-linux-gnu/libstdc++.so.60",
      "/usr/lib/x86_64-linux-gnu/libstdc++.so.6.bak",
      "/tmp/libstdc++.so.6/decoy.so")

    Seq(
      ("/lib/x86_64-linux-gnu/libc-2.31.so", "/usr/lib/x86_64-linux-gnu/libstdc++.so.6.0.28"),
      ("/usr/lib/x86_64-linux-gnu/libc-2.29.1.so", "/usr/lib/x86_64-linux-gnu/libstdc++.so.6.0.33"),
      ("/usr/lib/x86_64-linux-gnu/libc.so.6", "/usr/lib/x86_64-linux-gnu/libstdc++.so.6")
    ).foreach { case (libc, libstdcxx) =>
      val resolved = FabricNativeProbe.resolveAbiMappings(decoys + libc + libstdcxx)
      assert(resolved("libc") == Seq(libc))
      assert(resolved("libstdc++") == Seq(libstdcxx))
    }

    val missingLibc = intercept[IllegalArgumentException](
      FabricNativeProbe.resolveAbiMappings(decoys + "/usr/lib/x86_64-linux-gnu/libstdc++.so.6.0.28"))
    assert(missingLibc.getMessage.contains("No mapping for libc"))

    val missingLibstdcxx = intercept[IllegalArgumentException](
      FabricNativeProbe.resolveAbiMappings(decoys + "/lib/x86_64-linux-gnu/libc-2.31.so"))
    assert(missingLibstdcxx.getMessage.contains("No mapping for libstdc++"))
  }

  test("ABI symbol verification accepts versioned libc and rejects libraries lacking required symbols") {
    assume(File.separator == "/")
    withTempDir { dir =>
      val libc231 = writeLib(dir, "libc-2.31.so", "elf\u0000GLIBC_2.29\u0000")
      val libc228 = writeLib(dir, "libc-2.28.so", "elf\u0000GLIBC_2.28\u0000")
      val libcSo6 = writeLib(dir, "libc.so.6", "elf\u0000GLIBC_2.29\u0000")
      val stdcxx28 = writeLib(dir, "libstdc++.so.6.0.28", "elf\u0000GLIBCXX_3.4.26\u0000")
      val stdcxx25 = writeLib(dir, "libstdc++.so.6.0.25", "elf\u0000GLIBCXX_3.4.25\u0000")

      val versionedEvidence = FabricNativeProbe.checkAbi(Set(
        libc231.toString,
        stdcxx28.toString,
        s"${libc231.toString} (deleted)"))
      assert(versionedEvidence == Seq(s"$libc231:GLIBC_2.29", s"$stdcxx28:GLIBCXX_3.4.26"))

      val sonameEvidence = FabricNativeProbe.checkAbi(Set(libcSo6.toString, stdcxx28.toString))
      assert(sonameEvidence == Seq(s"$libcSo6:GLIBC_2.29", s"$stdcxx28:GLIBCXX_3.4.26"))

      val oldLibcFailure = intercept[IllegalArgumentException](
        FabricNativeProbe.checkAbi(Set(libc228.toString, stdcxx28.toString)))
      assert(oldLibcFailure.getMessage.contains("libc-2.28.so lacks GLIBC_2.29"))

      val oldStdcxxFailure = intercept[IllegalArgumentException](
        FabricNativeProbe.checkAbi(Set(libc231.toString, stdcxx25.toString)))
      assert(oldStdcxxFailure.getMessage.contains("libstdc++.so.6.0.25 lacks GLIBCXX_3.4.26"))

      val mixedLibcFailure = intercept[IllegalArgumentException](
        FabricNativeProbe.checkAbi(Set(libc231.toString, libc228.toString, stdcxx28.toString)))
      assert(mixedLibcFailure.getMessage.contains("libc-2.28.so lacks GLIBC_2.29"))
    }
  }

  test("local Spark cannot provide managed Fabric evidence") {
    val failure = intercept[IllegalArgumentException](FabricNativeProbe.verify(spark, spark.version, ""))
    assert(failure.getMessage.contains("remote executors"))
  }

  test("the native Fabric workload exercises all four public APIs offline") {
    assume(System.getProperty("os.name") == "Linux" && Set("amd64", "x86_64")(System.getProperty("os.arch")))
    val evidence = FabricNativeProbe.NativeEvidence
    assert(evidence.contains(":GLIBC_2.29") && evidence.contains(":GLIBCXX_3.4.26"))
    FabricNativeOperators.verify(spark)
  }
}
