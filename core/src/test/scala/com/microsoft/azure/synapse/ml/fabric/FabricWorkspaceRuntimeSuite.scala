// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.fabric

import org.apache.http.util.EntityUtils
import org.scalatest.funsuite.AnyFunSuite
import spray.json._

import java.nio.charset.StandardCharsets
import scala.collection.mutable.ArrayBuffer

class FabricWorkspaceRuntimeSuite extends AnyFunSuite {
  private val workspaceId = "11111111-1111-1111-1111-111111111111"
  private val uri = s"https://api.fabric.microsoft.com/v1/workspaces/$workspaceId/spark/settings"

  private def settings(environment: String): JsValue =
    s"""{"automaticLog":{"enabled":true},$environment"pool":{"starterPool":{"maxNodeCount":1}}}""".parseJson

  private class FakeWorkspace(var current: JsValue, applyPatch: Boolean = true) {
    val gets: ArrayBuffer[String] = ArrayBuffer.empty
    val patches: ArrayBuffer[(String, JsValue)] = ArrayBuffer.empty

    def get(requestUri: String): JsValue = {
      gets += requestUri
      current
    }

    def patch(requestUri: String, body: String): Unit = {
      patches += requestUri -> body.parseJson
      if (applyPatch) {
        val update = body.parseJson.asJsObject.fields
        current = JsObject(current.asJsObject.fields ++ update)
      }
    }

    def align(sparkVersion: String = "3.5.5"): Option[String] =
      FabricWorkspaceRuntime.align(workspaceId, sparkVersion, get, patch)
  }

  test("Spark 3.5 builds run on Fabric Runtime 1.3") {
    assert(FabricWorkspaceRuntime.expectedRuntime("3.5.5") === "1.3")
    assert(FabricWorkspaceRuntime.expectedRuntime("3.5") === "1.3")
  }

  test("Spark 4.1 builds run on Fabric Runtime 2.0") {
    assert(FabricWorkspaceRuntime.expectedRuntime("4.1.1") === "2.0")
    val workspace = new FakeWorkspace(settings(""""environment":{"name":"","runtimeVersion":"1.3"},"""))
    assert(workspace.align("4.1.1") === Some("1.3"))
    assert(workspace.patches === Seq(uri -> """{"environment":{"name":"","runtimeVersion":"2.0"}}""".parseJson))
  }

  Seq("2.0", "2.2").foreach { previous =>
    test(s"Spark 4.3 updates workspace runtime $previous to 2.1 and reads it back") {
      val workspace = new FakeWorkspace(settings(s""""environment":{"name":"","runtimeVersion":"$previous"},"""))
      assert(workspace.align("4.3.0") === Some(previous))
      assert(workspace.patches === Seq(uri -> """{"environment":{"name":"","runtimeVersion":"2.1"}}""".parseJson))
      assert(workspace.gets === Seq(uri, uri))
      assert(FabricWorkspaceRuntime.runtimeOf(workspaceId, workspace.current) === Some("2.1"))
    }
  }

  test("Spark 4.3 keeps a workspace on Runtime 2.1") {
    val workspace = new FakeWorkspace(settings(""""environment":{"name":"CI","runtimeVersion":"2.1"},"""))
    assert(workspace.align("4.3.0").isEmpty)
    assert(workspace.gets === Seq(uri))
    assert(workspace.patches.isEmpty)
  }

  test("Spark versions without a runtime mapping fail before any request") {
    val workspace = new FakeWorkspace(settings(""""environment":{"name":"","runtimeVersion":"2.0"},"""))
    Seq("4.0.1", "3.4.1", "35").foreach { version =>
      val error = intercept[IllegalArgumentException](workspace.align(version))
      assert(error.getMessage.contains("No Fabric runtime mapping"))
    }
    assert(workspace.gets.isEmpty)
    assert(workspace.patches.isEmpty)
  }

  test("a workspace already on the expected runtime isn't updated") {
    val workspace = new FakeWorkspace(settings(""""environment":{"name":"","runtimeVersion":"1.3"},"""))
    assert(workspace.align().isEmpty)
    assert(workspace.gets === Seq(uri))
    assert(workspace.patches.isEmpty)
  }

  test("a workspace on another runtime is updated and read back") {
    val workspace = new FakeWorkspace(settings(""""environment":{"name":"","runtimeVersion":"2.0"},"""))
    assert(workspace.align() === Some("2.0"))
    assert(workspace.patches === Seq(uri -> """{"environment":{"name":"","runtimeVersion":"1.3"}}""".parseJson))
    assert(workspace.gets === Seq(uri, uri))
    assert(FabricWorkspaceRuntime.runtimeOf(workspaceId, workspace.current) === Some("1.3"))
  }

  test("an update keeps the workspace's default environment name") {
    val workspace = new FakeWorkspace(settings(""""environment":{"name":"CI","runtimeVersion":"2.0"},"""))
    assert(workspace.align() === Some("2.0"))
    assert(workspace.patches.map(_._2) === Seq("""{"environment":{"name":"CI","runtimeVersion":"1.3"}}""".parseJson))
  }

  test("a workspace without environment settings gets only the runtime") {
    val workspace = new FakeWorkspace(settings(""))
    assert(workspace.align() === Some("<missing>"))
    assert(workspace.patches.map(_._2) === Seq("""{"environment":{"runtimeVersion":"1.3"}}""".parseJson))
  }

  test("an update that doesn't change the runtime fails") {
    val workspace = new FakeWorkspace(
      settings(""""environment":{"name":"Pinned","runtimeVersion":"2.0"},"""), applyPatch = false)
    val error = intercept[IllegalStateException](workspace.align())
    assert(error.getMessage.contains("still uses Fabric Runtime 2.0"))
    assert(error.getMessage.contains("need Runtime 1.3"))
    assert(workspace.patches.size === 1)
  }

  test("unreadable settings fail before any update") {
    Seq(
      "[]" -> "the response is an array, not an object",
      """{"environment":[]}""" -> "environment is an array, not an object",
      """{"environment":"Runtime 1.3"}""" -> "environment is a string, not an object",
      """{"environment":null}""" -> "environment is null, not an object",
      """{"environment":{"runtimeVersion":1.3}}""" -> "environment.runtimeVersion is a number, not a string",
      """{"environment":{"runtimeVersion":null}}""" -> "environment.runtimeVersion is null, not a string"
    ).foreach { case (response, problem) =>
      val workspace = new FakeWorkspace(response.parseJson)
      val error = intercept[IllegalStateException](workspace.align())
      assert(error.getMessage.contains(s"workspace $workspaceId where $problem"), response)
      assert(workspace.gets === Seq(uri), response)
      assert(workspace.patches.isEmpty, response)
    }
  }

  test("request bodies are sent as UTF-8 JSON") {
    val body = JsObject("environment" -> JsObject("name" -> JsString("Pr\u00fcfung \u6e2c\u8a66"))).compactPrint
    val entity = FabricAuthenticatedHttpClient.jsonEntity(body)
    assert(EntityUtils.toByteArray(entity).toSeq === body.getBytes(StandardCharsets.UTF_8).toSeq)
    assert(entity.getContentType.getValue === "application/json; charset=UTF-8")
  }
}
