// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.fabric

import com.microsoft.azure.synapse.ml.build.BuildInfo
import com.microsoft.azure.synapse.ml.core.env.PackageUtils.ScalaVersionSuffix
import org.scalatest.funsuite.AnyFunSuite

class FabricSparkSettingsSuite extends AnyFunSuite {
  private def setting(entries: Seq[String], key: String): Option[String] = {
    val prefix = s"'$key' : '"
    entries.find(_.startsWith(prefix)).map(_.stripPrefix(prefix).stripSuffix("'"))
  }

  test("package runs load the build under test ahead of Fabric's preinstalled SynapseML") {
    val entries = FabricSparkSettings.entries("SYNAPSE_INTERNAL", includePackages = true)

    assert(setting(entries, "spark.jars.packages")
      .contains(s"com.microsoft.azure:synapseml-core_$ScalaVersionSuffix:${BuildInfo.version}"))
    assert(setting(entries, "spark.yarn.user.classpath.first").contains("true"))
    assert(setting(entries, "spark.sql.parquet.enableVectorizedReader").contains("false"))
    assert(setting(entries, "spark.jars.excludes").map(_.split(",").toSet).contains(Set(
      "org.scala-lang:scala-reflect",
      s"org.apache.spark:spark-tags_$ScalaVersionSuffix",
      s"org.scalactic:scalactic_$ScalaVersionSuffix",
      s"org.scalatest:scalatest_$ScalaVersionSuffix",
      "com.fasterxml.jackson.core:jackson-databind")))
    assert(entries.contains("'spark.executorEnv.IS_SYNAPSE_INTERNAL': 'true'"))
  }

  test("runs without packages leave Fabric's preinstalled SynapseML in place") {
    val entries = FabricSparkSettings.entries("SYNAPSE_INTERNAL", includePackages = false)

    assert(entries == Seq(
      "'spark.executorEnv.IS_SYNAPSE_INTERNAL': 'true'",
      "'spark.executor.heartbeatInterval': '60s'"))
  }

  test("only the native probe requests the published test jar and all native modules") {
    val entries = FabricSparkSettings.entries("SYNAPSE_INTERNAL", includePackages = true, nativeManifest = Some("abc"))
    val packages = setting(entries, "spark.jars.packages").get.split(",").toSet
    assert(packages == Set("core", "opencv", "vw", "lightgbm", "deep-learning").map { module =>
      s"com.microsoft.azure:synapseml-${module}_$ScalaVersionSuffix:${BuildInfo.version}"
    })
    assert(setting(entries, "spark.jars").exists(_.endsWith(s"${BuildInfo.version}-tests.jar")))
    assert(setting(entries, "spark.synapseml.nativeManifest").contains("abc"))
    assert(setting(entries, "spark.synapseml.expectedSpark").contains(org.apache.spark.SPARK_VERSION))
    Seq("driver", "executor").foreach { role =>
      val key = s"spark.$role.extraJavaOptions"
      assert(setting(entries, key).exists(_.contains("-Djava.library.path=")))
      assert(setting(FabricSparkSettings.entries("SYNAPSE_INTERNAL", includePackages = true), key).isEmpty)
    }
  }
}
