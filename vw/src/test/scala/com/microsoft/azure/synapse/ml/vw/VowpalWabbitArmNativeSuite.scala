// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.vw

import com.microsoft.azure.synapse.ml.core.env.{NativeLoader, StreamUtilities}
import com.microsoft.azure.synapse.ml.core.env.SimulatedArchitecture.withArchitecture
import com.microsoft.azure.synapse.ml.core.test.base.TestBase
import org.apache.commons.io.{FileUtils, IOUtils}
import org.apache.spark.ml.linalg.Vectors
import org.vowpalwabbit.spark.ClusterSpanningTree

import java.io.{File, FileOutputStream}
import java.lang.reflect.InvocationTargetException
import java.net.URLClassLoader
import java.nio.file.Paths
import java.util.jar.{JarEntry, JarOutputStream}

class VowpalWabbitArmNativeSuite extends TestBase {
  test("ARM native failures remain actionable after JNI initialization fails") {
    for (arch <- Seq("aarch64", "arm64")) {
      withArchitecture(arch) {
        val failures = Seq(
          new UnsatisfiedLinkError("missing native library"),
          new ExceptionInInitializerError(new UnsatisfiedLinkError("wrong native architecture")),
          new NoClassDefFoundError("Could not initialize class common.Native"))
        failures.foreach { failure =>
          val error = intercept[UnsupportedOperationException] {
            VowpalWabbitNativeSupport.withNativeSupport(throw failure)
          }
          assert(error.getMessage.contains("Vowpal Wabbit is not supported on ARM"))
          assert(error.getMessage.contains("x64 compute"))
          assert(error.getCause eq failure)
        }
      }
    }
  }

  test("ARM handling does not disguise invalid native arguments") {
    withArchitecture("aarch64") {
      val invalidArgs = new IllegalArgumentException("invalid arguments")
      val error = intercept[IllegalArgumentException] {
        VowpalWabbitNativeSupport.withNativeSupport(throw invalidArgs)
      }
      assert(error eq invalidArgs)
    }
  }

  test("a missing VW library remains actionable when the ARM coordinator starts repeatedly") {
    val jarFile = File.createTempFile("vw-missing-native", ".jar")
    val coordinator = classOf[VowpalWabbitClusterUtil]
    val isolatedNames = Set(classOf[common.Native].getName, classOf[ClusterSpanningTree].getName, coordinator.getName)
    try {
      StreamUtilities.using(new JarOutputStream(new FileOutputStream(jarFile))) { output =>
        isolatedNames.foreach { name =>
          val entry = name.replace('.', '/') + ".class"
          output.putNextEntry(new JarEntry(entry))
          StreamUtilities.using(coordinator.getResourceAsStream("/" + entry)) { input =>
            IOUtils.copy(input, output)
          }.get
          output.closeEntry()
        }
      }.get
      // Share Spark and the architecture override, but never reuse an initialized JNI class.
      val parent = new ClassLoader(coordinator.getClassLoader) {
        override protected def loadClass(name: String, resolve: Boolean): Class[_] = {
          if (isolatedNames(name)) throw new ClassNotFoundException(name)
          super.loadClass(name, resolve)
        }
      }
      val loader = new URLClassLoader(Array(jarFile.toURI.toURL), parent) {
        override protected def findLibrary(name: String): String = jarFile.getAbsolutePath + ".missing"
      }
      StreamUtilities.using(loader) { isolated =>
        val constructor = isolated.loadClass(coordinator.getName).getConstructor(java.lang.Boolean.TYPE)
        withArchitecture("aarch64") {
          Seq(classOf[ExceptionInInitializerError], classOf[NoClassDefFoundError]).foreach { expected =>
            val error = intercept[InvocationTargetException] {
              constructor.newInstance(java.lang.Boolean.TRUE)
            }.getCause
            assert(error.isInstanceOf[UnsupportedOperationException])
            assert(expected.isInstance(error.getCause))
            assert(error.getMessage.contains("libvw_jni.so"))
            assert(error.getMessage.contains("java.library.path"))
          }
        }
      }.get
    } finally {
      jarFile.delete()
    }
  }

  test("x64 native failures retain their original type and cause") {
    withArchitecture("amd64") {
      val failure = new UnsatisfiedLinkError("missing native library")
      val error = intercept[UnsatisfiedLinkError] {
        VowpalWabbitNativeSupport.withNativeSupport(throw failure)
      }
      assert(error eq failure)
    }
  }

  test("ARM distributed training and progressive prediction use the host native library") {
    import spark.implicits._
    val data = Seq.fill(16)(Seq((0.0, Vectors.dense(0.0)), (1.0, Vectors.dense(1.0))))
      .flatten.toDF("label", "features")
    val progressiveData = Seq("1 |a 1:1").toDF("input")
    def trainAndScore(): Unit = {
      val model = new VowpalWabbitRegressor().fit(data.repartition(2))
      StreamUtilities.using(model.vw) { _ =>
        assert(model.getPerformanceStatistics.count() == 2)
        val predictions = model.transform(data).select("prediction").as[Double].collect()
        assert(predictions.length == 32)
        assert(predictions.forall(java.lang.Double.isFinite))
        assert(predictions.distinct.length == 2)
        assert(model.getReadableModel.nonEmpty)
      }.get
      assert(new VowpalWabbitGenericProgressive().transform(progressiveData.repartition(1)).collect().length == 1)
    }
    if (NativeLoader.isArm64) {
      assume(System.getProperty("os.name").startsWith("Linux"), "The VW ARM64 build targets Linux")
      trainAndScore()
      sys.env.get("SYNAPSEML_VW_ARM64_NATIVES_DIR").foreach { directory =>
        val library = Paths.get(directory, "libvw_jni.so").toRealPath().toFile
        val mapped = StreamUtilities.usingSource(scala.io.Source.fromFile("/proc/self/maps")) { mappings =>
          // sbt unlinks earlier class loaders' copies, which Linux marks with a trailing " (deleted)".
          mappings.getLines().filter(_.endsWith("/libvw_jni.so")).map(_.split("\\s+", 6).last).toSet
        }.get
        assert(mapped.nonEmpty && mapped.forall(path => FileUtils.contentEquals(new File(path), library)),
          s"Expected every mapped VW library to match $library byte for byte, found VW mappings: $mapped")
      }
    } else {
      withArchitecture("aarch64")(trainAndScore())
    }
  }
}
