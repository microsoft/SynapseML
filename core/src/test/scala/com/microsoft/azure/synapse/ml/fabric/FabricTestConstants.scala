// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.fabric

// scalastyle:off field.name

import com.microsoft.azure.synapse.ml.build.BuildInfo

/**
 * Constants for Fabric testing configuration.
 *
 * Configuration is resolved at runtime from environment variables:
 * - INTEGRATION_ENV: The environment to use (default: "prod")
 * - INTEGRATION_ACCOUNT: The account email in format "username@tenant"
 * - INTEGRATION_WORKSPACE_PREFIX: Workspace name prefix
 * - INTEGRATION_CERTIFICATE: base64-encoded .pfx certificate for auth
 *
 * The workspace name includes a suffix derived from the build's Spark/Scala version:
 *   Spark 4.3 / Scala 2.13 → workspace "{prefix} {username} spark4.3-scala2.13"
 *   Other Scala 2.13 → workspace "{prefix} {username} spark4.0-scala2.13"
 *   Scala 2.12 → workspace "{prefix} {username} spark3.5"
 *
 * A missing workspace is created on the first active capacity unless the run is a cleanup preview
 * (see FabricIntegrationWorkspace). Job-running suites set its Fabric runtime with alignWorkspaceRuntime.
 */
object FabricTestConstants {

  val INTEGRATION_ENV: String = sys.env.getOrElse("INTEGRATION_ENV", "prod")

  private lazy val integrationAccount: String = sys.env.getOrElse("INTEGRATION_ACCOUNT",
    throw new IllegalArgumentException(
      "INTEGRATION_ACCOUNT environment variable must be set (format: username@tenant)"))

  private lazy val accountParts: Array[String] = {
    val parts = integrationAccount.split("@", 2)
    if (parts.length != 2) {
      throw new IllegalArgumentException(
        s"INTEGRATION_ACCOUNT must be in format 'username@tenant', got: $integrationAccount")
    }
    parts
  }

  lazy val INTEGRATION_USERNAME: String = accountParts(0)
  lazy val INTEGRATION_TENANT: String = accountParts(1)

  /**
   * The application ID of Microsoft PowerBI enterprise application for Fabric tests.
   */
  val INTEGRATION_APP_ID: String = "871c010f-5e61-4fb1-83ac-98610a7e9110"
  val INTEGRATION_REDIRECT_URI: String = "https://app.powerbi.com/signin"

  private lazy val workspacePrefix: String = sys.env.getOrElse("INTEGRATION_WORKSPACE_PREFIX",
    throw new IllegalArgumentException("INTEGRATION_WORKSPACE_PREFIX environment variable must be set"))

  private val sparkVersionSuffix: String = {
    val sparkMajorMinor = org.apache.spark.SPARK_VERSION.split('.').take(2).mkString(".")
    val scalaBinary = BuildInfo.scalaVersion.split('.').take(2).mkString(".")
    if (sparkMajorMinor == "4.3") {
      "spark4.3-scala2.13"
    } else if (scalaBinary == "2.13") {
      "spark4.0-scala2.13"
    } else {
      "spark3.5"
    }
  }

  private def integrationWorkspaceName: String = s"$workspacePrefix $INTEGRATION_USERNAME $sparkVersionSuffix"

  /**
   * Resolves the integration workspace ID at runtime by querying the Fabric API.
   * Looks for a workspace named "{prefix} {username} {sparkVersion}".
   * This lookup only reads, so cleanup previews can use it without changing the workspace.
   */
  def getIntegrationWorkspaceId(): String = {
    val client = FabricAuthenticatedHttpClient(INTEGRATION_APP_ID, INTEGRATION_REDIRECT_URI)
    FabricIntegrationWorkspace.find(integrationWorkspaceName, client.getRequest)
  }

  /** Resolves the workspace, creating it on an active capacity when it's missing and the run isn't a preview. */
  lazy val INTEGRATION_WORKSPACE_ID: String = {
    val client = FabricAuthenticatedHttpClient(INTEGRATION_APP_ID, INTEGRATION_REDIRECT_URI)
    FabricIntegrationWorkspace.resolve(
      integrationWorkspaceName,
      cleanupPreview = sys.env.get("SYNAPSEML_FABRIC_CLEANUP_DRY_RUN").contains("true"),
      client.getRequest,
      (uri, body) => client.postRequest(uri, body))
  }

  /**
   * Sets the workspace's default Fabric runtime to the one this Spark build needs (see FabricWorkspaceRuntime).
   * A recreated workspace starts on the default runtime, so tests that run jobs check it on every run.
   */
  def alignWorkspaceRuntime(workspaceId: String): Unit = {
    val client = FabricAuthenticatedHttpClient(INTEGRATION_APP_ID, INTEGRATION_REDIRECT_URI)
    FabricWorkspaceRuntime.align(
      workspaceId,
      org.apache.spark.SPARK_VERSION,
      client.getRequest,
      (uri, body) => client.patchRequest(uri, body))
  }
}
