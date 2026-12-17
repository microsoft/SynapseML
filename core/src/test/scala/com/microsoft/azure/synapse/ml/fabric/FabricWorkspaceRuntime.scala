// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.fabric

import spray.json._

/**
 * Keeps the integration workspace on the Fabric runtime that matches the Spark build under test.
 *
 * Spark job definitions run on the workspace's default runtime; the SparkVersion field in their payload doesn't
 * select one. New workspaces default to Runtime 2.0 (Spark 4.1, Scala 2.13), which can't load this build's
 * Scala 2.12 packages, so a recreated test workspace fails every notebook with NoSuchMethodError.
 * Spark 3.5 builds (master) need Runtime 1.3 and Spark 4.1 builds (the spark4.1 branch) need Runtime 2.0.
 * The Spark 4.3 product is named Fabric Runtime 2.1, but the test workspace still uses the 2.2 alias for
 * Spark 4.3. Its 2.1 alias selects Spark 4.2.
 *
 * @see https://learn.microsoft.com/en-us/fabric/data-engineering/runtime-2-0
 * @see https://learn.microsoft.com/en-us/rest/api/fabric/spark/workspace-settings/update-spark-settings
 */
private[ml] object FabricWorkspaceRuntime {

  def expectedRuntime(sparkVersion: String): String = sparkVersion.split("\\.").take(2).mkString(".") match {
    case "3.5" => "1.3"
    case "4.1" => "2.0"
    case "4.3" => "2.2"
    case version => throw new IllegalArgumentException(s"No Fabric runtime mapping for Spark $version")
  }

  def settingsUri(workspaceId: String): String =
    s"https://api.fabric.microsoft.com/v1/workspaces/$workspaceId/spark/settings"

  def runtimeOf(workspaceId: String, settings: JsValue): Option[String] =
    environmentOf(workspaceId, settings).get("runtimeVersion").map {
      case JsString(version) => version
      case other => throw unexpectedSettings(workspaceId, "environment.runtimeVersion", "a string", other)
    }

  // Only a missing field counts as absent. Any other shape means the settings couldn't be read, so align fails
  // before writing rather than replace environment settings it never saw.
  private def environmentOf(workspaceId: String, settings: JsValue): Map[String, JsValue] = settings match {
    case JsObject(fields) => fields.get("environment").map {
      case JsObject(environment) => environment
      case other => throw unexpectedSettings(workspaceId, "environment", "an object", other)
    }.getOrElse(Map.empty)
    case other => throw unexpectedSettings(workspaceId, "the response", "an object", other)
  }

  private def unexpectedSettings(workspaceId: String,
                                 what: String,
                                 expected: String,
                                 value: JsValue): IllegalStateException = {
    val actual = value match {
      case _: JsObject => "an object"
      case _: JsArray => "an array"
      case _: JsString => "a string"
      case _: JsNumber => "a number"
      case _: JsBoolean => "a boolean"
      case JsNull => "null"
    }
    new IllegalStateException(
      s"Fabric returned Spark settings for workspace $workspaceId where $what is $actual, not $expected, " +
        "so the workspace runtime can't be checked.")
  }

  /**
   * Sets the workspace default runtime when it doesn't match, then reads it back. The update sends the current
   * environment settings back with only the runtime changed, so the default environment name is kept.
   *
   * @return the runtime the workspace used before the change, or None when it already matched
   */
  def align(workspaceId: String,
            sparkVersion: String,
            get: String => JsValue,
            patch: (String, String) => Unit): Option[String] = {
    val expected = expectedRuntime(sparkVersion)
    val uri = settingsUri(workspaceId)
    val settings = get(uri)
    val current = runtimeOf(workspaceId, settings)
    if (current.contains(expected)) {
      None
    } else {
      val previous = current.getOrElse("<missing>")
      println(s"Workspace $workspaceId uses Fabric Runtime $previous. " +
        s"Setting Runtime $expected for Spark $sparkVersion tests.")
      val environment = environmentOf(workspaceId, settings) + ("runtimeVersion" -> JsString(expected))
      patch(uri, JsObject("environment" -> JsObject(environment)).compactPrint)
      val updated = runtimeOf(workspaceId, get(uri))
      if (!updated.contains(expected)) {
        throw new IllegalStateException(
          s"Workspace $workspaceId still uses Fabric Runtime ${updated.getOrElse("<missing>")} after the update. " +
            s"Spark $sparkVersion tests need Runtime $expected. Check the workspace's default environment.")
      }
      Some(previous)
    }
  }
}
