// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.nbtest

import com.microsoft.azure.synapse.ml.build.BuildInfo
import com.microsoft.azure.synapse.ml.core.env.PackageUtils.{PackageName, ScalaVersionSuffix}

import java.io.File
import java.nio.file.Paths

class FabricNativeTests extends FabricNotebookTests {
  override protected def discoverNotebooks(): Array[File] =
    Array(new File(BuildInfo.baseDirectory.getParentFile, "tools/ci/fabric_native_x64.py"))

  // publishBlob first runs publishM2. Use those exact files, not a second, potentially unbundled build.
  override protected lazy val nativeManifest: Option[String] = {
    val repository = Paths.get(System.getProperty("user.home"), ".m2", "repository", "com", "microsoft", "azure")
    val artifacts = FabricNativeProbe.Modules.keys.map { module =>
      val tests = module == "tests"
      val name = if (tests) PackageName else s"synapseml-${module}_$ScalaVersionSuffix"
      val suffix = if (tests) "-tests" else ""
      val file = repository.resolve(name).resolve(BuildInfo.version).resolve(s"$name-${BuildInfo.version}$suffix.jar")
      module -> file.toFile
    }.toMap
    val dependencies = FabricNativeProbe.Dependencies.map { case (name, cls) => name -> FabricNativeProbe.source(cls) }
    val manifest = FabricNativeProbe.manifest(artifacts ++ dependencies)
    println(s"Fabric x64 ${BuildInfo.version}: $manifest")
    Some(manifest)
  }
}
