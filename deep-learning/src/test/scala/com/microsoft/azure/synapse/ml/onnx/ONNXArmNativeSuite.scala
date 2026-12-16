// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.onnx

import ai.onnx.proto.OnnxMl
import com.microsoft.azure.synapse.ml.core.env.NativeLoader
import com.microsoft.azure.synapse.ml.core.test.base.TestBase

import java.util.Locale

class ONNXArmNativeSuite extends TestBase {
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
      .build().toByteArray
  }

  test("ONNXModel executes offline CPU inference with the host native libraries") {
    val windows = System.getProperty("os.name").toLowerCase(Locale.ROOT).startsWith("windows")
    assume(!(windows && NativeLoader.isArm64), "ONNX Runtime does not supply Windows ARM64 libraries")
    import spark.implicits._
    val data = Seq((0, Array(1.5f, -2.5f)), (1, Array(-3.0f, 4.0f))).toDF("id", "features")
    val model = new ONNXModel()
      .setModelPayload(negationModel)
      .setDeviceType("CPU")
      .setFeedDict("x", "features")
      .setFetchDict("result", "y")
    val results = model.transform(data).orderBy("id").select("result").collect()
    assert(results.map(_.getSeq[Float](0)).toSeq == Seq(Seq(-1.5f, 2.5f), Seq(3.0f, -4.0f)))
  }
}
