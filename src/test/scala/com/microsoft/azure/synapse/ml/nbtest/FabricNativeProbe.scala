// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.nbtest

import ai.onnxruntime.OrtEnvironment
import com.microsoft.azure.synapse.ml.core.env.{NativeLoader, StreamUtilities}
import com.microsoft.azure.synapse.ml.lightgbm.{LightGBMRegressor, LightGBMUtils}
import com.microsoft.azure.synapse.ml.onnx.ONNXModel
import com.microsoft.azure.synapse.ml.opencv.{ImageTransformer, OpenCVUtils}
import com.microsoft.azure.synapse.ml.vw.VowpalWabbitRegressor
import org.apache.commons.codec.digest.DigestUtils
import org.apache.spark.SparkEnv
import org.apache.spark.sql.SparkSession

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.util.jar.JarFile
import java.util.regex.Pattern

object FabricNativeProbe {
  private[nbtest] val Modules: Map[String, Class[_]] = Map(
    "core" -> classOf[NativeLoader],
    "lightgbm" -> classOf[LightGBMRegressor],
    "opencv" -> classOf[ImageTransformer],
    "deep-learning" -> classOf[ONNXModel],
    "vw" -> classOf[VowpalWabbitRegressor],
    "tests" -> getClass)

  private[nbtest] val Dependencies: Map[String, Class[_]] = Map(
    "lightgbmlib" -> classOf[com.microsoft.ml.lightgbm.lightgbmlib],
    "openpnp" -> classOf[org.opencv.core.Core],
    "onnxruntime" -> classOf[OrtEnvironment],
    "vw-jni" -> classOf[common.Native])

  private[nbtest] def source(cls: Class[_]): File = new File(cls.getProtectionDomain.getCodeSource.getLocation.toURI)

  private[nbtest] def digest(file: File): String =
    StreamUtilities.using(Files.newInputStream(file.toPath))(in => DigestUtils.sha256Hex(in)).get

  private[nbtest] def manifest(files: Map[String, File]): String =
    files.toSeq.sortBy(_._1).map { case (name, file) => s"$name:${digest(file)}" }.mkString(",")

  private[nbtest] def checkRuntime(expected: String, actual: String, architecture: String): Unit = {
    val minor = expected.split("\\.").take(2).mkString(".")
    require(Set("3.5", "4.1", "4.3")(minor) && actual.startsWith(minor + "."),
      s"Expected a supported Fabric runtime for Spark $expected, got $actual")
    require(Set("amd64", "x86_64")(architecture), s"Expected x86-64, got $architecture")
  }

  private lazy val Sources = (Modules ++ Dependencies).map { case (name, cls) => name -> source(cls) }
  private lazy val LoadedManifest = manifest(Sources)

  private def mappedPaths: Set[String] =
    StreamUtilities.usingSource(scala.io.Source.fromFile("/proc/self/maps")) { mappings =>
      mappings.getLines().map(_.split("\\s+", 6).last).filter(_.startsWith("/")).toSet
    }.get

  private val AbiLibraries: Seq[(String, Pattern, String)] = Seq(
    ("libc", Pattern.compile("""^libc(?:\.so\.6|-\d+(?:\.\d+)+\.so)$"""), "GLIBC_2.29"),
    ("libstdc++", Pattern.compile("""^libstdc\+\+\.so\.6(?:\.\d+)*$"""), "GLIBCXX_3.4.26"))

  private[nbtest] def resolveAbiMappings(paths: Set[String]): Map[String, Seq[String]] =
    AbiLibraries.map { case (library, pattern, _) =>
      val mapped = paths.toSeq.sorted.filter { path =>
        path.startsWith("/") && pattern.matcher(path.substring(path.lastIndexOf('/') + 1)).matches()
      }
      require(mapped.nonEmpty, s"No mapping for $library")
      library -> mapped
    }.toMap

  private[nbtest] def checkAbi(paths: Set[String]): Seq[String] = {
    val mappings = resolveAbiMappings(paths)
    AbiLibraries.map { case (library, _, symbol) =>
      val files = mappings(library)
      files.foreach { file =>
        val contents = new String(Files.readAllBytes(Paths.get(file)), StandardCharsets.ISO_8859_1)
        require(contents.contains(symbol + "\u0000"), s"$file lacks $symbol")
      }
      s"${files.mkString(",")}:$symbol"
    }
  }

  private def checkBinary(paths: Set[String], dependency: String, entry: String): String = {
    val name = Paths.get(entry).getFileName.toString
    val mapped = paths.filter(_.endsWith("/" + name))
    require(mapped.nonEmpty, s"No live mapping for $name")
    val expected = StreamUtilities.using(new JarFile(Sources(dependency))) { jar =>
      val resource = Option(jar.getJarEntry(entry)).getOrElse(sys.error(s"Missing $entry in ${jar.getName}"))
      StreamUtilities.using(jar.getInputStream(resource))(in => DigestUtils.sha256Hex(in)).get
    }.get
    require(mapped.forall(path => digest(new File(path)) == expected), s"$mapped differs from $dependency:$entry")
    s"${mapped.mkString(",")}:$expected"
  }

  // Hash each library once per JVM, not once per Spark partition. The VHD may have a second copy on its library path.
  private[nbtest] lazy val NativeEvidence: String = {
    OpenCVUtils.loadOpenCVFunc(Iterator.empty)
    LightGBMUtils.initializeNativeLibrary()
    OrtEnvironment.getEnvironment
    common.Native.load()
    val paths = mappedPaths
    val libraries = Seq(
      "openpnp" -> s"nu/pattern/opencv/linux/x86_64/${System.mapLibraryName(org.opencv.core.Core.NATIVE_LIBRARY_NAME)}",
      "lightgbmlib" -> "com/microsoft/ml/lightgbm/linux/x86_64/lib_lightgbm.so",
      "lightgbmlib" -> "com/microsoft/ml/lightgbm/linux/x86_64/lib_lightgbm_swig.so",
      "onnxruntime" -> "ai/onnxruntime/native/linux-x64/libonnxruntime.so",
      "onnxruntime" -> "ai/onnxruntime/native/linux-x64/libonnxruntime4j_jni.so",
      "vw-jni" -> "natives/linux_64/libvw_jni.so")
    val binaries = libraries.map { case (dep, entry) => checkBinary(paths, dep, entry) }
    val abi = checkAbi(paths)
    (abi ++ binaries).mkString(",")
  }

  private def inspect(expectedSpark: String, expectedManifest: String): String = {
    val arch = System.getProperty("os.arch")
    checkRuntime(expectedSpark, org.apache.spark.SPARK_VERSION, arch)
    require(LoadedManifest == expectedManifest,
      s"Wrong native build: $Sources; expected $expectedManifest, got $LoadedManifest")
    s"jvm=${System.getProperty("java.version")} arch=$arch sources=$Sources jars=$LoadedManifest libs=$NativeEvidence"
  }

  def verify(spark: SparkSession, expectedSpark: String, expectedManifest: String): String = {
    import spark.implicits._
    require(!spark.sparkContext.isLocal, "Fabric native checks require remote executors")
    val driver = inspect(expectedSpark, expectedManifest)
    val workers = spark.range(0, 4, 1, 4).mapPartitions { _ =>
      val id = SparkEnv.get.executorId
      require(id != "driver", "Expected a remote executor")
      Iterator.single(s"executor=$id ${inspect(expectedSpark, expectedManifest)}")
    }.collect().distinct
    require(workers.nonEmpty, "No Fabric worker evidence")
    val evidence = (s"driver $driver" +: workers.toSeq).mkString("\n")
    println(evidence)
    FabricNativeOperators.verify(spark)
    evidence
  }
}
