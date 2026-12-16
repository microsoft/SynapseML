// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.stages

import com.microsoft.azure.synapse.ml.core.test.base.TestBase
import com.microsoft.azure.synapse.ml.core.test.fuzzing.{TestObject, TransformerFuzzing}
import org.apache.spark.ml.param.Param
import org.apache.spark.ml.util.MLReadable
import org.apache.spark.sql.DataFrame

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import scala.collection.JavaConverters._

class UnicodeNormalizeSuite extends TestBase with TransformerFuzzing[UnicodeNormalize] {
  val inputCol = "words1"
  val outputCol = "norm1"

  //scalastyle:off null
  lazy val wordDF = spark.createDataFrame(Seq(
    ("Schön", 1),
    ("Scho\u0308n", 1),
    (null, 1)))
    .toDF(inputCol, "dummy")

  lazy val expectedResultComposed = spark.createDataFrame(Seq(
    ("Schön", 1, "schön"),
    ("Scho\u0308n", 1, "schön"),
    (null, 1, null)))
    .toDF(inputCol, "dummy", outputCol)

  lazy val expectedResultDecomposed = spark.createDataFrame(Seq(
    ("Schön", 1, "sch\u0308n"),
    ("Scho\u0308n", 1, "sch\u0308n"),
    (null, 1, null)))
    .toDF(inputCol, "dummy", outputCol)
  //scalastyle:on null

  private def testForm(form: String, expected: DataFrame) = {
    val unicodeNormalize = new UnicodeNormalize()
      .setForm(form)
      .setInputCol(inputCol)
      .setOutputCol(outputCol)
    val result = unicodeNormalize.transform(wordDF)
    assert(verifyResult(result, expected))
  }

  test("Check for NFC forms") { testForm("NFC", expectedResultComposed) }

  test("Check for NFKC forms") { testForm("NFKC", expectedResultComposed) }

  test("Check for NFD forms") { testForm("NFD", expectedResultDecomposed) }

  test("Check for NFKD forms") { testForm("NFKD", expectedResultDecomposed) }

  test("setForm rejects an invalid form at set time") {
    // An unvalidated form used to be accepted here and only fail later inside the UDF,
    // on the executors, where the cause is far harder to attribute.
    assertThrows[IllegalArgumentException](new UnicodeNormalize().setForm("NOT_A_FORM"))
  }

  test("setForm accepts every supported form") {
    java.text.Normalizer.Form.values().foreach { f =>
      assert(new UnicodeNormalize().setForm(f.name).getForm === f.name)
    }
  }

  test("form Param rejects an invalid form through direct set") {
    val unicodeNormalize = new UnicodeNormalize()

    assertThrows[IllegalArgumentException](unicodeNormalize.set(unicodeNormalize.form, "NOT_A_FORM"))
  }

  test("an invalid form cannot be put in a ParamPair") {
    val unicodeNormalize = new UnicodeNormalize()

    // The generated Python wrapper builds this pair at transform time through
    // _make_java_param_pair -> java_param.w(value), so a bad Python-set form fails on the driver.
    assertThrows[IllegalArgumentException](unicodeNormalize.form.w("NOT_A_FORM"))
  }

  test("load rejects saved metadata with an invalid form") {
    // Not Files.createTempDirectory: the fuzzing tests can delete tmpDir; write.save creates the parents.
    val path = tmpDir.resolve("unicode-normalize-invalid-form.model")
    val unicodeNormalize = new UnicodeNormalize()
      .setForm("NFC")
      .setInputCol(inputCol)
      .setOutputCol(outputCol)
    unicodeNormalize.write.save(path.toString)

    val metadataDirectory = path.resolve("metadata")
    val metadataStream = Files.list(metadataDirectory)
    val metadataFiles = try {
      metadataStream.iterator().asScala
        .filter(file => Files.isRegularFile(file) && file.getFileName.toString.startsWith("part-"))
        .toList
    } finally {
      metadataStream.close()
    }
    assert(metadataFiles.nonEmpty, s"No metadata part files found under $metadataDirectory")

    val validFormJson = "\"form\":\"NFC\""
    val invalidFormJson = "\"form\":\"NOT_A_FORM\""
    metadataFiles.foreach { metadataFile =>
      val original = new String(Files.readAllBytes(metadataFile), StandardCharsets.UTF_8)
      assert(original.contains(validFormJson), s"Expected $validFormJson in $metadataFile")
      Files.write(metadataFile, original.replace(validFormJson, invalidFormJson).getBytes(StandardCharsets.UTF_8))
      Files.deleteIfExists(metadataFile.resolveSibling(s".${metadataFile.getFileName}.crc"))
    }

    assertThrows[IllegalArgumentException](UnicodeNormalize.load(path.toString))
  }

  test("form Param accepts a valid form through direct set and transform") {
    val unicodeNormalize = new UnicodeNormalize()
      .setInputCol(inputCol)
      .setOutputCol(outputCol)
    unicodeNormalize.set(unicodeNormalize.form, "NFC")

    assert(verifyResult(unicodeNormalize.transform(wordDF), expectedResultComposed))
  }

  def testObjects(): Seq[TestObject[UnicodeNormalize]] = List(new TestObject(
    new UnicodeNormalize().setInputCol("words").setOutputCol("out"), makeBasicDF()))

  // The generic fuzzer probes String setters with "foo"; form only accepts Normalizer.Form names.
  override def getterSetterParamExamples(pipelineStage: UnicodeNormalize): Map[Param[_], Any] =
    Map[Param[_], Any]((pipelineStage.form, "NFC"))

  override def reader: MLReadable[_] = UnicodeNormalize

}
