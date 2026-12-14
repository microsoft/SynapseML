// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.openai

import org.apache.spark.sql.{Column, Row, functions => F}
import org.apache.spark.sql.types._

import scala.collection.immutable.ListMap

/** Spark-facing adapters for OpenAI tool calls and tool results. */
private[openai] object OpenAIToolColumns {
  val CustomType = "custom"

  /** Tool calls in the shape shared by every OpenAI stage. */
  val ToolCallStructType: ArrayType = ArrayType(
    StructType(Seq(
      StructField("call_id", StringType),
      StructField("name", StringType),
      StructField("arguments", StringType)
    )),
    containsNull = false
  )

  /** Tool results after normalization: output and status are strings. */
  val ToolResultStructType: ArrayType = ArrayType(
    StructType(Seq(
      StructField("call_id", StringType),
      StructField("output", StringType),
      StructField("status", StringType)
    )),
    containsNull = true
  )

  private[openai] val ReplayJsonOptions: Map[String, String] =
    Map("ignoreNullFields" -> "true")

  /** Element type of a tool results column: structs with call_id and output; other fields are ignored. */
  def toolResultsElement(paramName: String, dataType: DataType): StructType = dataType match {
    case ArrayType(element: StructType, _) if Seq("call_id", "output").forall(element.fieldNames.contains) =>
      element
    case other =>
      throw new IllegalArgumentException(
        s"$paramName must be an array of structs with call_id and output fields; got ${other.simpleString}")
  }

  /** Element type of a tool calls column read back by a Chat continuation; other fields are ignored. */
  def toolCallsElement(paramName: String, dataType: DataType): StructType = dataType match {
    case ArrayType(element: StructType, _) if Seq("call_id", "name", "arguments").forall(name =>
      element.fields.exists(field => field.name == name && field.dataType == StringType)) =>
      element
    case other =>
      throw new IllegalArgumentException(s"$paramName must be an array of structs with string call_id, name and " +
        s"arguments fields; got ${other.simpleString}")
  }

  private def asString(value: Column, dataType: DataType): Column = dataType match {
    case StringType => value
    case _: StructType | _: MapType | _: ArrayType => F.to_json(value)
    case _ => value.cast(StringType)
  }

  /** Converts tool results to [[ToolResultStructType]]; struct, map and array outputs become JSON. */
  def normalizedToolResults(results: Column, element: StructType): Column = {
    val status = if (element.fieldNames.contains("status")) {
      (result: Column) => result.getField("status").cast(StringType)
    } else {
      (_: Column) => F.lit(null).cast(StringType) //scalastyle:ignore null
    }
    F.transform(results, result => F.when(result.isNotNull, F.struct(
      asString(result.getField("call_id"), element("call_id").dataType).as("call_id"),
      asString(result.getField("output"), element("output").dataType).as("output"),
      status(result).as("status"))))
  }

  /** True when the row has at least one tool result. */
  def hasToolResults(results: Column): Column = F.coalesce(F.size(results) > 0, F.lit(false))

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

  /** Validates normalized tool results and returns them as Responses function_call_output items. */
  def toFunctionCallOutputs(results: Seq[Row]): Vector[Map[String, Any]] = {
    val items = Option(results).getOrElse(Seq.empty).zipWithIndex.map { case (row, index) =>
      val item = Option(row).getOrElse {
        throw new IllegalArgumentException(s"tool result $index must not be null")
      }
      val callId = Option(item.getAs[String]("call_id")).map(_.trim).getOrElse("")
      require(callId.nonEmpty, s"tool result $index needs a non-blank call_id")
      val output = Option(item.getAs[String]("output")).getOrElse {
        throw new IllegalArgumentException(s"tool result $index needs a non-null output")
      }
      val status = Option(item.getAs[String]("status")).map(_.trim).filter(_.nonEmpty)
      ListMap[String, Any](
        "type" -> OpenAIToolUtils.FunctionCallOutputItemType,
        "call_id" -> callId,
        "output" -> output
      ) ++ status.map("status" -> _)
    }.toVector
    val callIds = items.map(_("call_id"))
    require(callIds.distinct.size == callIds.size, "tool result call_id values must be unique")
    items
  }

  private def nonEmptyOrNull(calls: Column): Column = F.when(F.size(calls) > 0, calls)

  /** Function calls from a Responses output struct, or null when the model answered without one. */
  def responsesToolCalls(structColName: String): Column = {
    val calls = F.filter(
      F.col(structColName).getField("output"),
      item => item.getField("type") === OpenAIToolUtils.FunctionCallItemType)
    nonEmptyOrNull(F.transform(calls, item => F.struct(
      item.getField("call_id").as("call_id"),
      item.getField("name").as("name"),
      item.getField("arguments").as("arguments"))))
  }

  /** Function and custom tool calls from a Chat Completions output struct, or null without calls. */
  def chatToolCalls(structColName: String): Column = {
    val choices = F.col(structColName).getField("choices")
    val calls = F.when(F.size(choices) > 0, F.element_at(choices, 1))
      .getField("message").getField("tool_calls")
    nonEmptyOrNull(F.transform(calls, call => F.struct(
      call.getField("id").as("call_id"),
      F.coalesce(call.getField("function").getField("name"), call.getField("custom").getField("name")).as("name"),
      F.coalesce(call.getField("function").getField("arguments"), call.getField("custom").getField("input"))
        .as("arguments"))))
  }

  /** JSON array of a Responses output's replayable items, for stateless continuation through inputItemsCol. */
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
