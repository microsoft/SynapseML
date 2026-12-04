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
 * Spark 3.5 builds (master) need Runtime 1.3, and Spark 4.1 builds (the spark4.1 branch) need Runtime 2.0.
 *
 * @see https://learn.microsoft.com/en-us/fabric/data-engineering/runtime-2-0
 * @see https://learn.microsoft.com/en-us/rest/api/fabric/spark/workspace-settings/update-spark-settings
 */
private[ml] object FabricWorkspaceRuntime {

  def expectedRuntime(sparkVersion: String): String = sparkVersion.split("\\.").take(2).mkString(".") match {
    case "3.5" => "1.3"
    case "4.1" => "2.0"
    case version => throw new IllegalArgumentException(s"No Fabric runtime mapping for Spark $version")
  }

  def settingsUri(workspaceId: String): String =
    s"https://api.fabric.microsoft.com/v1/workspaces/$workspaceId/spark/settings"

  def runtimeOf(settings: JsValue): Option[String] =
    environmentOf(settings).get("runtimeVersion").collect { case JsString(version) => version }

  private def environmentOf(settings: JsValue): Map[String, JsValue] = settings match {
    case JsObject(fields) => fields.get("environment").collect { case JsObject(environment) => environment }
      .getOrElse(Map.empty)
    case _ => Map.empty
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
    val current = runtimeOf(settings)
    if (current.contains(expected)) {
      None
    } else {
      val previous = current.getOrElse("<missing>")
      println(s"Workspace $workspaceId uses Fabric Runtime $previous. " +
        s"Setting Runtime $expected for Spark $sparkVersion tests.")
      val environment = environmentOf(settings) + ("runtimeVersion" -> JsString(expected))
      patch(uri, JsObject("environment" -> JsObject(environment)).compactPrint)
      val updated = runtimeOf(get(uri))
      if (!updated.contains(expected)) {
        throw new IllegalStateException(
          s"Workspace $workspaceId still uses Fabric Runtime ${updated.getOrElse("<missing>")} after the update. " +
            s"Spark $sparkVersion tests need Runtime $expected. Check the workspace's default environment.")
      }
      Some(previous)
    }
  }
}
