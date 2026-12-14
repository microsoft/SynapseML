// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.openai

import org.apache.spark.sql.api.java.UDF3
import org.apache.spark.sql.{Column, Row, functions => F}
import org.apache.spark.sql.types.{DataType, StringType, StructType}

/** Schema and row checks for Responses continuation inputs: tool results and replay items. */
private[openai] trait OpenAIResponsesContinuation {
  this: OpenAIResponses =>

  private[openai] def columnType(schema: StructType, column: String): DataType =
    OpenAIColumnUtils.findField(schema, column).map(_.dataType).getOrElse(
      throw new IllegalArgumentException(s"Column '$column' was not found in the input DataFrame"))

  /** Tool results as call_id, output and status strings; None without toolResultsCol. */
  private[openai] def normalizedToolResults(schema: StructType): Option[Column] =
    get(toolResultsCol).map { column =>
      val element = OpenAIToolColumns.toolResultsElement(toolResultsCol.name, columnType(schema, column))
      val resolved = OpenAIColumnUtils.findField(schema, column).map(_.name).getOrElse(column)
      OpenAIToolColumns.normalizedToolResults(F.col(resolved), element)
    }

  /** True when the row has a non-blank previous_response_id or conversation. */
  private def storedContextColumn: Column = {
    val contexts = Seq(previousResponseId, conversation).flatMap(param => get(param).orElse(getDefault(param)))
    if (contexts.exists(_.left.exists(value => Option(value).exists(_.trim.nonEmpty)))) {
      F.lit(true)
    } else {
      contexts.flatMap(_.right.toOption)
        .map(column => F.coalesce(F.trim(F.col(column)) =!= "", F.lit(false)))
        .reduceOption(_ || _)
        .getOrElse(F.lit(false))
    }
  }

  /** Per-row errors for row-bound tool settings and continuation inputs, or None when nothing is row-bound. */
  private[openai] def continuationValidationErrorColumn(schema: StructType): Option[Column] = {
    val toolErrors = toolValidationErrorColumn
    if (!hasContinuationInput) {
      toolErrors
    } else {
      val items = get(inputItemsCol).map(F.col).getOrElse(F.lit(null).cast(StringType)) //scalastyle:ignore null
      val results = normalizedToolResults(schema)
        .getOrElse(F.lit(null).cast(OpenAIToolColumns.ToolResultStructType)) //scalastyle:ignore null
      // Untyped Java UDF: Spark 4.0 cannot encode an unbound Row nested in an array as a typed-UDF input.
      val validate = F.udf(new UDF3[String, scala.collection.Seq[Row], Boolean, String] {
        override def call(itemsValue: String, resultRows: scala.collection.Seq[Row],
                          hasStoredContext: Boolean): String =
          OpenAIToolValidation.errorMessage {
            val replayItems = OpenAIToolUtils.parseInputItems(itemsValue)
            val functionOutputs = OpenAIToolColumns.toFunctionCallOutputs(OpenAIPromptTools.immutableRows(resultRows))
            require(functionOutputs.isEmpty || replayItems.nonEmpty || hasStoredContext,
              "tool results need a previous_response_id, a conversation, or inputItemsCol replay items in the same row")
          }
      }, StringType)
      Some(F.coalesce(toolErrors.toSeq :+ validate(items, results, storedContextColumn): _*))
    }
  }

  private def requireStringColumn(schema: StructType, paramName: String, column: String): Unit =
    OpenAIToolValidation.requireColumnType(schema, paramName, column, "string", _ == StringType)

  private[openai] def validateContinuationInputs(schema: StructType): Unit = {
    val hasStoredContext = isSet(previousResponseId) || isSet(conversation)
    get(conversation).flatMap(_.right.toOption).foreach(requireStringColumn(schema, conversation.name, _))
    if (hasContinuationInput) {
      get(previousResponseId).flatMap(_.right.toOption).foreach(requireStringColumn(schema, previousResponseId.name, _))
    }
    get(inputItemsCol).foreach { column =>
      val dataType = columnType(schema, column)
      require(dataType == StringType, s"inputItemsCol must have type string; got ${dataType.simpleString}")
    }
    get(toolResultsCol).foreach { column =>
      require(hasStoredContext || isSet(inputItemsCol),
        "toolResultsCol requires previousResponseId, conversation, or inputItemsCol")
      require(toolsConfigured, "Tools are not carried across turns; resend tools on the continuation transform")
      OpenAIToolColumns.toolResultsElement(toolResultsCol.name, columnType(schema, column))
      if (isSet(inputItemsCol) && !hasStoredContext) {
        require(isSet(messagesCol), "stateless replay must resend the originating user message: set messagesCol " +
          "(or use previousResponseId or conversation instead)")
      }
    }
  }
}
