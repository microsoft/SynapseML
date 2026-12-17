// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.nbtest

import com.microsoft.azure.synapse.ml.core.env.StreamUtilities
import com.microsoft.azure.synapse.ml.lightgbm.LightGBMRegressor
import com.microsoft.azure.synapse.ml.onnx.ONNXModel
import com.microsoft.azure.synapse.ml.opencv.ImageTransformer
import com.microsoft.azure.synapse.ml.vw.{VowpalWabbitGenericProgressive, VowpalWabbitRegressor}

import java.util.{Arrays, Collections}

import ai.onnx.proto.OnnxMl
import org.apache.spark.ml.image.ImageSchema
import org.apache.spark.ml.linalg.Vectors
import org.apache.spark.sql.{Row, SparkSession}
import org.opencv.core.CvType

object FabricNativeOperators {
  def verify(spark: SparkSession): Unit = {
    verifyOpenCV(spark)
    verifyLightGBM(spark)
    verifyVowpalWabbit(spark)
    verifyONNX(spark)
  }

  private def verifyOpenCV(spark: SparkSession): Unit = {
    val expectedPixel = Array[Byte](10, 20, 30)
    val bytes = Array.tabulate[Byte](2 * 2 * 3)(i => expectedPixel(i % 3))
    val image = Row(Row("synthetic", 2, 2, 3, CvType.CV_8UC3, bytes))
    val data = spark
      .createDataFrame(Collections.singletonList(image), ImageSchema.imageSchema)
      .repartition(1)
    val transformer = new ImageTransformer()
      .setInputCol("image")
      .setOutputCol("resized")
      .resize(1, 1)
    val rows = transformer.transform(data)
      .select("resized.height", "resized.width", "resized.nChannels", "resized.mode", "resized.data")
      .collect()
    require(rows.length == 1, s"Expected 1 resized image row, got ${rows.length}")
    val resized = rows(0)
    val height = resized.getInt(0)
    val width = resized.getInt(1)
    val channels = resized.getInt(2)
    val mode = resized.getInt(3)
    val resizedBytes = resized.getAs[Array[Byte]](4)
    require(
      height == 1 && width == 1 && channels == 3 && mode == CvType.CV_8UC3,
      s"Expected 1x1x3 CV_8UC3 image, got ${height}x${width}x$channels mode=$mode"
    )
    require(
      Arrays.equals(resizedBytes, expectedPixel),
      s"Expected resized pixel bytes ${expectedPixel.mkString("[", ", ", "]")}, " +
        s"got ${resizedBytes.mkString("[", ", ", "]")}"
    )
  }

  private def verifyLightGBM(spark: SparkSession): Unit = {
    import spark.implicits._
    val train = (0 until 200).map { i =>
      val x = i / 200.0
      (if (x > 0.5) 1.0 else 0.0, Vectors.dense(x))
    }.toDF("label", "features").repartition(1)
    val model = new LightGBMRegressor()
      .setNumIterations(5)
      .setNumThreads(1)
      .setNumTasks(1)
      .fit(train)
    val probe = Seq((0.0, Vectors.dense(0.1)), (1.0, Vectors.dense(0.9)))
      .toDF("label", "features")
      .repartition(1)
    val predictions = model.transform(probe)
      .orderBy("label")
      .select("prediction")
      .collect()
      .map(_.getDouble(0))
    require(predictions.length == 2, s"Expected 2 LightGBM predictions, got ${predictions.length}")
    require(
      predictions.forall(java.lang.Double.isFinite),
      s"Expected finite LightGBM predictions, got ${predictions.mkString("[", ", ", "]")}"
    )
    require(
      predictions(1) > predictions(0) + 0.1,
      s"Expected LightGBM model to separate low and high inputs, got ${predictions.mkString("[", ", ", "]")}"
    )
  }

  private def verifyVowpalWabbit(spark: SparkSession): Unit = {
    import spark.implicits._
    val train = Seq.fill(16)(Seq((0.0, Vectors.dense(0.0)), (1.0, Vectors.dense(1.0))))
      .flatten
      .toDF("label", "features")
      .repartition(2)
    // Fabric uses dynamic allocation, which Spark rejects for barrier stages (SPARK-24942).
    val model = new VowpalWabbitRegressor().setUseBarrierExecutionMode(false).fit(train)
    StreamUtilities.using(model.vw) { _ =>
      val statsCount = model.getPerformanceStatistics.count()
      require(statsCount >= 1L && statsCount <= 2L, s"Expected 1 to 2 VW training stats rows, got $statsCount")
      val probe = Seq((0.0, Vectors.dense(0.0)), (1.0, Vectors.dense(1.0)))
        .toDF("label", "features")
        .repartition(1)
      val predictions = model.transform(probe)
        .orderBy("label")
        .select("prediction")
        .collect()
        .map(_.getDouble(0))
      require(predictions.length == 2, s"Expected 2 VW predictions, got ${predictions.length}")
      require(
        predictions.forall(java.lang.Double.isFinite),
        s"Expected finite VW predictions, got ${predictions.mkString("[", ", ", "]")}"
      )
      require(
        predictions(1) > predictions(0) + 0.1,
        s"Expected VW model to separate low and high inputs, got ${predictions.mkString("[", ", ", "]")}"
      )
      require(model.getReadableModel.nonEmpty, "Expected non-empty VW readable model")
    }.get
    val progressiveData = Seq("1 |a 1:1", "1 |a 1:1").toDF("input").repartition(1)
    val progressiveRows = new VowpalWabbitGenericProgressive()
      .transform(progressiveData)
      .select("prediction")
      .collect()
      .map(_.getFloat(0))
    require(progressiveRows.length == 2, s"Expected 2 VW progressive predictions, got ${progressiveRows.length}")
    require(
      progressiveRows.forall(java.lang.Float.isFinite),
      s"Expected finite VW progressive predictions, got ${progressiveRows.mkString("[", ", ", "]")}"
    )
    require(
      progressiveRows(1) > progressiveRows(0),
      s"Expected VW progressive prediction to increase toward label 1, got ${progressiveRows.mkString("[", ", ", "]")}"
    )
  }

  private def negationModel: Array[Byte] = {
    val shape = OnnxMl.TensorShapeProto.newBuilder()
      .addDim(OnnxMl.TensorShapeProto.Dimension.newBuilder().setDimParam("batch"))
      .addDim(OnnxMl.TensorShapeProto.Dimension.newBuilder().setDimValue(2L))
    val tensor = OnnxMl.TypeProto.Tensor.newBuilder()
      .setElemType(OnnxMl.TensorProto.DataType.FLOAT_VALUE)
      .setShape(shape)
    val input = OnnxMl.ValueInfoProto.newBuilder()
      .setName("x")
      .setType(OnnxMl.TypeProto.newBuilder().setTensorType(tensor))
      .build()
    val graph = OnnxMl.GraphProto.newBuilder()
      .setName("negate")
      .addInput(input)
      .addOutput(input.toBuilder.setName("y"))
      .addNode(OnnxMl.NodeProto.newBuilder().setOpType("Neg").addInput("x").addOutput("y"))
    OnnxMl.ModelProto.newBuilder()
      .setIrVersion(7L)
      .addOpsetImport(OnnxMl.OperatorSetIdProto.newBuilder().setVersion(11L))
      .setGraph(graph)
      .build()
      .toByteArray
  }

  private def verifyONNX(spark: SparkSession): Unit = {
    import spark.implicits._
    val data = Seq((0, Array(1.5f, -2.5f)), (1, Array(-3.0f, 4.0f)))
      .toDF("id", "features")
      .repartition(1)
    val model = new ONNXModel()
      .setModelPayload(negationModel)
      .setDeviceType("CPU")
      .setFeedDict("x", "features")
      .setFetchDict("result", "y")
    val results = model.transform(data)
      .orderBy("id")
      .select("result")
      .collect()
      .map(_.getSeq[Float](0).toVector)
      .toVector
    val expected = Vector(Vector(-1.5f, 2.5f), Vector(3.0f, -4.0f))
    require(results == expected, s"Expected ONNX Neg outputs $expected, got $results")
  }
}
