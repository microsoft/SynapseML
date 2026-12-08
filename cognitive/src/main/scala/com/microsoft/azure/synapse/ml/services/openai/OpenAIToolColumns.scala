// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.openai

import org.apache.spark.sql.{Column, Row, functions => F}
import org.apache.spark.sql.types._

import scala.collection.immutable.ListMap

/** Spark-facing adapters for OpenAI tool calls and Responses continuations. */
object OpenAIToolColumns {
  val ToolCallStructType: ArrayType = ArrayType(
    StructType(Seq(
      StructField("call_id", StringType),
      StructField("item_id", StringType),
      StructField("type", StringType),
      StructField("name", StringType),
      StructField("arguments", StringType),
      StructField("status", StringType),
      StructField("index", IntegerType, nullable = false)
    )),
    containsNull = false
  )

  val FunctionCallOutputStructType: ArrayType = ArrayType(
    StructType(Seq(
      StructField("call_id", StringType, nullable = false),
      StructField("output", StringType, nullable = false),
      StructField("status", StringType)
    )),
    containsNull = false
  )

  private[openai] val ReplayJsonOptions: Map[String, String] =
    Map("ignoreNullFields" -> "true")

  private def fieldTypes(struct: StructType): Map[String, DataType] =
    struct.fields.map(field => field.name -> field.dataType).toMap

  /** True for arrays of call_id/output/status string structs, ignoring field order and nullability. */
  private[openai] def isFunctionCallOutputType(dataType: DataType): Boolean = dataType match {
    case ArrayType(element: StructType, _) =>
      fieldTypes(element) == fieldTypes(FunctionCallOutputStructType.elementType.asInstanceOf[StructType])
    case _ => false
  }

  private def optionalField[T](row: Row, name: String): Option[T] =
    Option(row).filter(_.schema.fieldNames.contains(name)).flatMap(value => Option(value.getAs[T](name)))

  private[openai] def hasFunctionCall(responsesOutput: Row): Boolean =
    optionalField[scala.collection.Seq[Row]](responsesOutput, "output").exists(_.exists(item =>
      optionalField[String](item, "type").contains(OpenAIToolUtils.FunctionCallItemType)))

  private[openai] def hasChatToolCalls(chatOutput: Row): Boolean =
    optionalField[scala.collection.Seq[Row]](chatOutput, "choices").flatMap(_.headOption)
      .flatMap(optionalField[Row](_, "message"))
      .flatMap(optionalField[scala.collection.Seq[Row]](_, "tool_calls"))
      .exists(_.nonEmpty)

  def toFunctionCallOutputs(outputs: Seq[Row]): Vector[Map[String, Any]] = {
    val items = Option(outputs).getOrElse(Seq.empty).zipWithIndex.map { case (row, index) =>
      val item = Option(row).getOrElse {
        throw new IllegalArgumentException(
          s"function_call_output $index: must not be null")
      }
      val callId = Option(item.getAs[String]("call_id")).map(_.trim).getOrElse("")
      require(
        callId.nonEmpty,
        s"function_call_output $index: call_id must be non-blank and unique")
      val output = Option(item.getAs[String]("output")).getOrElse {
        throw new IllegalArgumentException(
          s"function_call_output $index: output must not be null")
      }
      val status = Option(item.getAs[String]("status")).map(_.trim).filter(_.nonEmpty)
      ListMap[String, Any](
        "type" -> OpenAIToolUtils.FunctionCallOutputItemType,
        "call_id" -> callId,
        "output" -> output
      ) ++ status.map("status" -> _)
    }.toVector
    val callIds = items.map(_("call_id"))
    require(
      callIds.distinct.size == callIds.size,
      "function_call_output call_id values must be unique")
    items
  }

  def toolCallsColumn(structColName: String): Column = {
    val items = F.col(structColName).getField("output")
    val calls = F.filter(
      items,
      item => item.getField("type") === OpenAIToolUtils.FunctionCallItemType)
    F.transform(calls, (item, index) => F.struct(
      item.getField("call_id").as("call_id"),
      item.getField("id").as("item_id"),
      item.getField("type").as("type"),
      item.getField("name").as("name"),
      item.getField("arguments").as("arguments"),
      item.getField("status").as("status"),
      index.cast(IntegerType).as("index")
    ))
  }

  def chatToolCallsColumn(structColName: String): Column = {
    val calls = F.element_at(
      F.col(structColName).getField("choices"),
      1
    ).getField("message").getField("tool_calls")
    val nullString = F.lit(null).cast(StringType) //scalastyle:ignore null
    F.transform(calls, (call, index) => F.struct(
      call.getField("id").as("call_id"),
      nullString.as("item_id"),
      call.getField("type").as("type"),
      F.coalesce(
        call.getField("function").getField("name"),
        call.getField("custom").getField("name")
      ).as("name"),
      F.coalesce(
        call.getField("function").getField("arguments"),
        call.getField("custom").getField("input")
      ).as("arguments"),
      nullString.as("status"),
      index.cast(IntegerType).as("index")
    ))
  }

  def replayItemsColumn(structColName: String): Column = {
    val items = F.col(structColName).getField("output")
    val replayable = F.filter(
      items,
      item =>
        item.getField("type") =!= OpenAIToolUtils.ReasoningItemType ||
          item.getField(OpenAIToolUtils.EncryptedContentField).isNotNull)
    F.to_json(replayable, ReplayJsonOptions)
  }
}
