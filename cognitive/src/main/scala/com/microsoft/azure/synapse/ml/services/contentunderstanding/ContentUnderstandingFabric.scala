// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.contentunderstanding

import com.microsoft.azure.synapse.ml.fabric.FabricClient
import com.microsoft.azure.synapse.ml.io.http.{HTTPRequestData, HeaderData}
import com.microsoft.azure.synapse.ml.logging.common.PlatformDetails
import com.microsoft.azure.synapse.ml.param.ServiceParam
import com.microsoft.azure.synapse.ml.services.{HasCognitiveServiceInput, HasCustomCogServiceDomain,
  ServiceAuthHeaders}
import com.microsoft.azure.synapse.ml.services.contentunderstanding.ContentUnderstandingTransport.WireResponse
import org.apache.http.HttpStatus
import org.apache.spark.ml.ComplexParamsWritable
import org.apache.spark.ml.param.Param
import org.apache.spark.sql.Row

import java.util.concurrent.CancellationException
import scala.util.control.NonFatal

/** Current and refreshed Fabric workload authorization headers. */
private[contentunderstanding] case class FabricAuth(current: () => String, refresh: String => String)

/** Keyless analysis on Fabric. When a stage has neither an endpoint nor credentials, it uses the workspace's AI
  * workload route and runtime identity. An endpoint on the stage or in AIDefaults switches to the caller's resource.
  * Credentials need that explicit endpoint, so none is ever sent to the workspace route.
  */
private[contentunderstanding] trait ContentUnderstandingFabric extends HasCognitiveServiceInput
  with HasCustomCogServiceDomain with ComplexParamsWritable {

  // The workspace route belongs to the runtime that loads a stage, so saving must not pin the saving workspace.
  // An endpoint set on the stage is an explicit param and is still saved.
  override def paramsWithImplicitDefaults: Set[Param[_]] = super.paramsWithImplicitDefaults + url

  override def setDefaultInternalEndpoint(value: String): this.type =
    setDefault(url, ContentUnderstandingFabricAuth.endpointUrl(value))

  if (PlatformDetails.runningOnFabric()) setDefaultInternalEndpoint(FabricClient.MLWorkloadEndpointAI)

  protected def fabricEndpoint: Option[String] = if (PlatformDetails.runningOnFabric()) {
    Some(ContentUnderstandingFabricAuth.endpointUrl(FabricClient.MLWorkloadEndpointAI))
  } else {
    None
  }

  protected def currentFabricAuthHeader: String = FabricClient.getCognitiveMWCTokenAuthHeader

  protected def refreshFabricAuthHeader(rejected: String): String =
    FabricClient.refreshCognitiveMWCTokenAuthHeader(rejected)

  private[contentunderstanding] def usesFabricEndpoint: Boolean = isDefined(url) && fabricEndpoint.contains(getUrl)

  private[contentunderstanding] def usesImplicitFabricEndpoint: Boolean = !isSet(url) && usesFabricEndpoint

  // Preparation runs in a Spark UDF, so it only marks implicit auth. The guarded exchange acquires the token.
  override protected def getFabricFallbackAuthHeader(row: Row): Option[String] =
    if (usesImplicitFabricEndpoint && lacksExplicitAuthCredential(row)) {
      Some(ContentUnderstandingFabricAuth.PendingAuthorization)
    } else {
      None
    }

  override protected def supportsImplicitFabricAuthRetry: Boolean = usesImplicitFabricEndpoint

  private def hasCredentialHeader(headers: Option[Map[String, String]]): Boolean =
    ServiceAuthHeaders.hasEmbeddedCredential(headers, subscriptionKeyHeaderName, aadHeaderName)

  /** A credential, including a default or a column binding, must not be sent to the workspace route. */
  private[contentunderstanding] def validateFabricCredentials(): Unit = {
    def value[T](param: ServiceParam[T]): Option[Either[T, String]] = get(param).orElse(getDefault(param))
    val credential = Seq(subscriptionKey, AADToken, CustomAuthHeader).exists(value(_).isDefined) ||
      hasCredentialHeader(value(customHeaders).flatMap(_.left.toOption))
    require(!usesImplicitFabricEndpoint || !credential, ContentUnderstandingFabricAuth.ExplicitCredentialsError)
  }

  /** A row that carries its own credential on the workspace route fails as InvalidInput before sending. */
  private[contentunderstanding] def validateFabricRowCredentials(row: Row): Unit =
    require(!usesImplicitFabricEndpoint ||
      (lacksExplicitAuthCredential(row) && !hasCredentialHeader(getCustomHeaders(row))),
      ContentUnderstandingFabricAuth.ExplicitCredentialsError)

  private[contentunderstanding] def fabricAuth: Option[FabricAuth] = if (usesImplicitFabricEndpoint) {
    Some(FabricAuth(() => currentFabricAuthHeader, refreshFabricAuthHeader _))
  } else {
    None
  }
}

private[contentunderstanding] object ContentUnderstandingFabricAuth {
  // A non-secret stand-in for the workload token. exchange always replaces it and never sends it.
  val PendingAuthorization = "MwcToken pending-fabric-workload-token"

  val ExplicitCredentialsError: String = "Explicit credentials need an explicit endpoint; call " +
    "setEndpoint(resourceRoot), or remove them to use the Fabric workspace route."

  def endpointUrl(root: String): String =
    root.stripSuffix("/") + "/cognitive" + ContentUnderstandingProtocol.AnalyzersPath

  private def withAuthorization(data: HTTPRequestData, value: String): HTTPRequestData =
    data.copy(headers = data.headers.filterNot(_.name.equalsIgnoreCase("Authorization")) :+
      HeaderData("Authorization", value))

  private def notSent: WireResponse = WireResponse(0, "", None, None, Some(ContentUnderstandingProtocol.diagnostic(
    "FabricAuthenticationError", "Could not acquire a Fabric workload token; the request was not sent.")),
    transportFailure = true, notSent = true)

  private def token(value: => String): Either[WireResponse, String] = {
    try {
      Option(value).filter(ServiceAuthHeaders.nonBlank).toRight(notSent)
    } catch {
      case error: CancellationException => throw error
      case error: InterruptedException => throw error
      case NonFatal(_) => Left(notSent)
    }
  }

  private def pending(data: HTTPRequestData): Boolean = data.headers.exists(header =>
    header.name.equalsIgnoreCase("Authorization") && header.value == PendingAuthorization)

  /** Sends an implicit Fabric request with the current workload token. A 401 without an operation handle is a
    * definite rejection, so one replay with a refreshed token is safe. Explicit credentials are never refreshed.
    * A token placeholder without the stage's workload identity fails closed instead of being sent.
    */
  def exchange(auth: Option[FabricAuth], data: HTTPRequestData, budget: ContentUnderstandingBudget)
              (send: HTTPRequestData => WireResponse): WireResponse =
    auth.filter(_ => data.usesFabricAuth) match {
      case None => if (pending(data)) notSent else send(data)
      case Some(fabric) => token(fabric.current()).fold(identity, current => {
        val response = send(withAuthorization(data, current))
        if (response.httpStatus == HttpStatus.SC_UNAUTHORIZED && response.location.isEmpty &&
          response.diagnostic.isEmpty && !response.transportFailure && budget.remainingMs > 0) {
          token(fabric.refresh(current)).fold(identity, refreshed => send(withAuthorization(data, refreshed)))
        } else {
          response
        }
      })
    }
}
