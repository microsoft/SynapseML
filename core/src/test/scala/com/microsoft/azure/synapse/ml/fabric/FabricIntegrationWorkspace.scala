// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.fabric

import com.microsoft.azure.synapse.ml.nbtest.FabricArtifactCleanup
import spray.json._

import scala.util.control.NonFatal

/**
 * Finds the integration workspace by name, and creates it when a job-running build needs it and it's missing.
 *
 * Spark 4.1 builds have no long-lived test workspace, so the first build that runs Fabric jobs creates one. The
 * create request includes the capacity, so a failed request can't leave a workspace without one. An existing
 * workspace is never deleted or reassigned: if it has no capacity, it can't run Spark jobs, and resolution fails
 * with an error that says so. Job-running suites then set the runtime with FabricWorkspaceRuntime.
 */
private[ml] object FabricIntegrationWorkspace {
  val WorkspacesUri: String = "https://api.fabric.microsoft.com/v1/workspaces"
  val CapacitiesUri: String = "https://api.fabric.microsoft.com/v1/capacities"
  val Description: String = "Created by SynapseML Fabric E2E tests"

  /** Read-only lookup, safe for cleanup previews. */
  def find(name: String, get: String => JsValue): String = {
    val workspaces = list(get)
    named(name, workspaces).map(idOf(name, _)).getOrElse {
      val available = workspaces.flatMap(text(_, "displayName")).mkString(", ")
      throw new IllegalArgumentException(s"Could not find workspace named '$name'. Available workspaces: $available")
    }
  }

  /** A cleanup preview must not change the tenant, so only real runs create a missing workspace. */
  def resolve(name: String,
              cleanupPreview: Boolean,
              get: String => JsValue,
              post: (String, String) => JsValue): String =
    if (cleanupPreview) find(name, get) else findOrCreate(name, get, post)

  /** Returns the workspace if it exists and has a capacity, or creates it on the first active capacity. */
  def findOrCreate(name: String, get: String => JsValue, post: (String, String) => JsValue): String =
    named(name, list(get)) match {
      case Some(workspace) => usableId(name, workspace)
      case None => create(name, get, post)
    }

  private def create(name: String, get: String => JsValue, post: (String, String) => JsValue): String = {
    val capacityId = FabricArtifactCleanup.pages(CapacitiesUri, get)
      .find(text(_, "state").contains("Active"))
      .flatMap(text(_, "id"))
      .getOrElse(throw new IllegalStateException(
        s"Workspace '$name' doesn't exist, and the test account has no active Fabric capacity to create it on."))
    val body = JsObject(
      "displayName" -> JsString(name),
      "capacityId" -> JsString(capacityId),
      "description" -> JsString(Description)).compactPrint
    try {
      val workspaceId = text(post(WorkspacesUri, body), "id").getOrElse(
        throw new IllegalStateException(s"Fabric created workspace '$name' but didn't return its ID"))
      println(s"Created integration workspace '$name' -> $workspaceId on capacity $capacityId")
      workspaceId
    } catch {
      // Another build can create the workspace first, and a retried request can follow one that already succeeded.
      case NonFatal(error) =>
        val existing = try {
          named(name, list(get))
        } catch {
          case NonFatal(listError) =>
            error.addSuppressed(listError)
            None
        }
        existing.map(usableId(name, _)).getOrElse(
          throw new IllegalStateException(s"Could not create workspace '$name' on capacity $capacityId", error))
    }
  }

  private def list(get: String => JsValue): Vector[JsValue] = FabricArtifactCleanup.pages(WorkspacesUri, get)

  private def named(name: String, workspaces: Vector[JsValue]): Option[JsValue] =
    workspaces.find(text(_, "displayName").contains(name))

  private def usableId(name: String, workspace: JsValue): String = {
    val workspaceId = idOf(name, workspace)
    if (text(workspace, "capacityId").isEmpty) {
      throw new IllegalStateException(
        s"Workspace '$name' ($workspaceId) has no capacity, so it can't run Spark jobs. " +
          "Assign it an active capacity, or delete it so the next run creates it with one.")
    }
    workspaceId
  }

  private def idOf(name: String, workspace: JsValue): String = {
    val workspaceId = text(workspace, "id").getOrElse(
      throw new IllegalStateException(s"Fabric listed workspace '$name' without an ID"))
    println(s"Resolved integration workspace: '$name' -> $workspaceId")
    workspaceId
  }

  private def text(value: JsValue, field: String): Option[String] = value match {
    case JsObject(fields) => fields.get(field).collect { case JsString(content) if content.nonEmpty => content }
    case _ => None
  }
}
