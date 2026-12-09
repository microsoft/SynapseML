// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.fabric

import org.scalatest.funsuite.AnyFunSuite
import spray.json._
import spray.json.DefaultJsonProtocol._

import scala.collection.mutable.ArrayBuffer

class FabricIntegrationWorkspaceSuite extends AnyFunSuite {
  private val name = "Prefix user spark4.0-scala2.13"
  private val workspacesUri = FabricIntegrationWorkspace.WorkspacesUri
  private val capacitiesUri = FabricIntegrationWorkspace.CapacitiesUri

  private def workspace(displayName: String, id: String, capacityId: Option[String] = Some("cap-1")): JsObject =
    JsObject(Map("displayName" -> JsString(displayName), "id" -> JsString(id)) ++
      capacityId.map(c => "capacityId" -> JsString(c)))

  private def page(values: Seq[JsValue], next: Option[String] = None): JsValue =
    JsObject(Map[String, JsValue]("value" -> JsArray(values.toVector)) ++
      next.map(uri => "continuationUri" -> JsString(uri)))

  private class FakeFabric(var workspaces: Seq[JsObject],
                           capacities: Seq[JsValue] = Seq(
                             JsObject("id" -> JsString("paused"), "state" -> JsString("Inactive")),
                             JsObject("id" -> JsString("cap-2"), "state" -> JsString("Active"))),
                           createFails: Option[RuntimeException] = None,
                           createdByOtherBuild: Option[JsObject] = None) {
    val gets: ArrayBuffer[String] = ArrayBuffer.empty
    val posts: ArrayBuffer[(String, JsValue)] = ArrayBuffer.empty

    def get(uri: String): JsValue = {
      gets += uri
      uri match {
        case `workspacesUri` => page(workspaces)
        case `capacitiesUri` => page(capacities)
        case other => fail(s"Unexpected GET $other")
      }
    }

    def post(uri: String, body: String): JsValue = {
      posts += uri -> body.parseJson
      createdByOtherBuild.foreach(w => workspaces :+= w)
      createFails.foreach(throw _)
      val fields = body.parseJson.asJsObject.fields
      val created = workspace(fields("displayName").convertTo[String], "new-id",
        Some(fields("capacityId").convertTo[String]))
      workspaces :+= created
      created
    }

    def findOrCreate(): String =
      FabricIntegrationWorkspace.resolve(name, cleanupPreview = false, get, post)
  }

  test("Find a workspace on a later page without creating anything") {
    val next = s"$workspacesUri?continuationToken=abc"
    val gets = ArrayBuffer.empty[String]
    val pages = Map(
      workspacesUri -> page(Seq(workspace("Other", "other-id")), Some(next)),
      next -> page(Seq(workspace(name, "existing-id"))))
    val get: String => JsValue = uri => { gets += uri; pages(uri) }

    assert(FabricIntegrationWorkspace.find(name, get) == "existing-id")
    assert(FabricIntegrationWorkspace.findOrCreate(name, get, (_, _) => fail("Unexpected create")) ==
      "existing-id")
    assert(gets == Seq(workspacesUri, next, workspacesUri, next))
  }

  test("A cleanup preview reports a missing workspace without creating it") {
    val fabric = new FakeFabric(Seq(workspace("Other", "other-id")))
    val error = intercept[IllegalArgumentException](
      FabricIntegrationWorkspace.resolve(name, cleanupPreview = true, fabric.get, fabric.post))
    assert(error.getMessage.contains(s"Could not find workspace named '$name'"))
    assert(error.getMessage.contains("Available workspaces: Other"))
    assert(fabric.gets == Seq(workspacesUri))
    assert(fabric.posts.isEmpty)
  }

  test("Create a missing workspace on the first active capacity in one request") {
    val fabric = new FakeFabric(Seq(workspace("Other", "other-id")))
    assert(fabric.findOrCreate() == "new-id")
    assert(fabric.posts == Seq(workspacesUri -> JsObject(
      "displayName" -> JsString(name),
      "capacityId" -> JsString("cap-2"),
      "description" -> JsString(FabricIntegrationWorkspace.Description))))
    assert(fabric.findOrCreate() == "new-id")
    assert(fabric.posts.size == 1)
  }

  test("Fail without changes when the workspace has no capacity or none is active") {
    val orphan = new FakeFabric(Seq(workspace(name, "orphan-id", capacityId = None)))
    val orphanError = intercept[IllegalStateException](orphan.findOrCreate())
    assert(orphanError.getMessage.contains("orphan-id") && orphanError.getMessage.contains("has no capacity"))
    assert(orphan.gets == Seq(workspacesUri))

    val noCapacity = new FakeFabric(Seq.empty,
      capacities = Seq(JsObject("id" -> JsString("paused"), "state" -> JsString("Inactive"))))
    val capacityError = intercept[IllegalStateException](noCapacity.findOrCreate())
    assert(capacityError.getMessage.contains("no active Fabric capacity"))
    assert(orphan.posts.isEmpty && noCapacity.posts.isEmpty)
  }

  test("Use a workspace another build created first, and keep the create error when there is none") {
    val conflict = new RuntimeException("Failed: 409 WorkspaceNameAlreadyExists")
    val raced = new FakeFabric(Seq.empty, createFails = Some(conflict),
      createdByOtherBuild = Some(workspace(name, "other-build-id")))
    assert(raced.findOrCreate() == "other-build-id")

    val denied = new RuntimeException("Failed: 403 InsufficientPrivileges")
    val failed = new FakeFabric(Seq.empty, createFails = Some(denied))
    val error = intercept[IllegalStateException](failed.findOrCreate())
    assert(error.getCause eq denied)
    assert(error.getMessage.contains("Could not create workspace") && error.getMessage.contains("cap-2"))
    assert(failed.posts.size == 1)
  }
}
