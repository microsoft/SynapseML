// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services

import com.microsoft.azure.synapse.ml.codegen.Wrappable
import com.microsoft.azure.synapse.ml.core.contracts.HasOutputCol
import com.microsoft.azure.synapse.ml.core.schema.DatasetExtensions
import com.microsoft.azure.synapse.ml.fabric.FabricClient
import com.microsoft.azure.synapse.ml.io.http._
import com.microsoft.azure.synapse.ml.logging.SynapseMLLogging
import com.microsoft.azure.synapse.ml.logging.common.PlatformDetails
import com.microsoft.azure.synapse.ml.param.{GlobalKey, GlobalParams, HasGlobalParams, ServiceParam, TypedArrayParam}
import com.microsoft.azure.synapse.ml.stages.{DropColumns, Lambda}
import org.apache.commons.lang.StringUtils
import org.apache.http.NameValuePair
import org.apache.http.client.methods.{HttpEntityEnclosingRequestBase, HttpPost, HttpRequestBase}
import org.apache.http.client.utils.URLEncodedUtils
import org.apache.http.entity.AbstractHttpEntity
import org.apache.http.impl.client.CloseableHttpClient
import org.apache.spark.ml.param._
import org.apache.spark.ml.{ComplexParamsWritable, NamespaceInjections, PipelineModel, Transformer}
import org.apache.spark.sql.functions.{col, lit, struct}
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, Dataset, Row}
import spray.json.DefaultJsonProtocol._

import java.net.URI
import java.util.UUID
import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.language.existentials

// scalastyle:off file.size.limit
trait HasServiceParams extends Params {
  def getVectorParam(p: ServiceParam[_]): String = {
    this.getOrDefault(p).right.get
  }

  def getScalarParam[T](p: ServiceParam[T]): T = {
    this.getOrDefault(p).left.get
  }

  def setVectorParam[T](p: ServiceParam[T], value: String): this.type = {
    set(p, Right(value))
  }

  def setScalarParam[T](p: ServiceParam[T], value: T): this.type = {
    set(p, Left(value))
  }

  def getVectorParam(name: String): String = {
    getVectorParam(this.getParam(name).asInstanceOf[ServiceParam[_]])
  }

  def getScalarParam[T](name: String): T = {
    getScalarParam(this.getParam(name).asInstanceOf[ServiceParam[T]])
  }

  def setVectorParam(name: String, value: String): this.type = {
    setVectorParam(this.getParam(name).asInstanceOf[ServiceParam[_]], value)
  }

  def setScalarParam[T](name: String, value: T): this.type = {
    setScalarParam(this.getParam(name).asInstanceOf[ServiceParam[T]], value)
  }

  protected def getVectorParamMap: Map[String, String] = this.params.flatMap {
    case p: ServiceParam[_] =>
      get(p).orElse(getDefault(p)).flatMap(v =>
        v.right.toOption.map(colName => (p.name, colName)))
    case _ => None
  }.toMap

  protected def getRequiredParams: Array[ServiceParam[_]] = this.params.filter {
    case p: ServiceParam[_] if p.isRequired => true
    case _ => false
  }.map(_.asInstanceOf[ServiceParam[_]])

  protected def getUrlParams: Array[ServiceParam[_]] = this.params.filter {
    case p: ServiceParam[_] if p.isURLParam => true
    case _ => false
  }.map(_.asInstanceOf[ServiceParam[_]])

  protected def emptyParamData[T](row: Row, p: ServiceParam[T]): Boolean = {
    if (get(p).isEmpty && getDefault(p).isEmpty) {
      true
    } else {
      val value = getOrDefault(p)
      value match {
        case Left(_) => false
        case Right(colName) =>
          Option(row.get(row.fieldIndex(colName))).isEmpty
        case _ => true
      }
    }
  }

  protected def shouldSkip(row: Row): Boolean = getRequiredParams.exists { p =>
    emptyParamData(row, p)
  }

  // Spark returns mutable collections (e.g. mutable.ArraySeq) for array and map columns. Under
  // Scala 2.13 the unqualified Seq and Map aliases denote the immutable variants, so letting a
  // mutable value reach a call site typed as Seq or Map fails the checkcast at runtime.
  private def asImmutableCollection(value: Any): Any = value match {
    case s: scala.collection.Seq[_] if !s.isInstanceOf[scala.collection.immutable.Seq[_]] => s.toIndexedSeq
    case m: scala.collection.Map[_, _] if !m.isInstanceOf[scala.collection.immutable.Map[_, _]] => m.toMap
    case other => other
  }

  protected def getValueOpt[T](row: Row, p: ServiceParam[T]): Option[T] = {
    get(p).orElse(getDefault(p)).flatMap {
      case Right(colName) => Option(row.getAs[Any](colName)).map(asImmutableCollection(_).asInstanceOf[T])
      case Left(value) => Some(value)
    }
  }


  protected def getValue[T](row: Row, p: ServiceParam[T]): T =
    getValueOpt(row, p).get

  protected def getValueAnyOpt(row: Row, p: ServiceParam[_]): Option[Any] = {
    get(p).orElse(getDefault(p)).flatMap {
      case Right(colName) => Option(row.get(row.fieldIndex(colName)))
      case Left(value) => Some(value)
    }
  }


  protected def getValueAny(row: Row, p: ServiceParam[_]): Any =
    getValueAnyOpt(row, p).get

  protected def getValueMap(row: Row, excludes: Set[ServiceParam[_]] = Set()): Map[String, Any] = {
    this.params.flatMap {
      case p: ServiceParam[_] if !excludes(p) =>
        getValueOpt(row, p).map(v => (p.name, v))
      case _ => None
    }.toMap
  }
}

case object OpenAISubscriptionKey extends GlobalKey[Either[String, String]]

trait HasSubscriptionKey extends HasServiceParams {
  val subscriptionKey = new ServiceParam[String](
    this, "subscriptionKey", "the API key to use")

  GlobalParams.registerParam(subscriptionKey, OpenAISubscriptionKey)

  def getSubscriptionKey: String = getScalarParam(subscriptionKey)

  def setSubscriptionKey(v: String): this.type = {
    setScalarParam(subscriptionKey, v)
  }

  def getSubscriptionKeyCol: String = getVectorParam(subscriptionKey)

  def setSubscriptionKeyCol(v: String): this.type = setVectorParam(subscriptionKey, v)

  private[ml] def setDefaultSubscriptionKey(v: String): this.type = setDefault(subscriptionKey -> Left(v))

}

trait HasAADToken extends HasServiceParams {
  // scalastyle:off field.name
  val AADToken = new ServiceParam[String](
    this, "AADToken", "AAD Token used for authentication"
  )
  // scalastyle:on field.name

  def setAADToken(v: String): this.type = {
    setScalarParam(AADToken, v)
  }

  def getAADToken: String = getScalarParam(AADToken)

  def setAADTokenCol(v: String): this.type = setVectorParam(AADToken, v)

  def getAADTokenCol: String = getVectorParam(AADToken)

  def setDefaultAADToken(v: String): this.type = {
    setDefault(AADToken -> Left(v))
  }
}

trait HasCustomAuthHeader extends HasServiceParams {
  // scalastyle:off field.name
  val CustomAuthHeader = new ServiceParam[String](
    this, "CustomAuthHeader", "A Custom Value for Authorization Header"
  )
  // scalastyle:on field.name

  def setCustomAuthHeader(v: String): this.type = {
    setScalarParam(CustomAuthHeader, v)
  }

  def getCustomAuthHeader: String = getScalarParam(CustomAuthHeader)

  def setCustomAuthHeaderCol(v: String): this.type = setVectorParam(CustomAuthHeader, v)

  def getCustomAuthHeaderCol: String = getVectorParam(CustomAuthHeader)

  def setDefaultCustomAuthHeader(v: String): this.type = {
    setDefault(CustomAuthHeader -> Left(v))
  }
}

trait HasCustomHeaders extends HasServiceParams {

  // Normalize at the param's own JSON boundary so every persistence path is null-safe, not only the
  // dedicated setters. setScalarParam(customHeaders, v), setScalarParam("customHeaders", v), and
  // Params.set(customHeaders, Left(v)) all store the raw value that ComplexParamsWritable later feeds
  // to jsonEncode on save (and jsonDecode on load); a null map, null header name, or null header value
  // would otherwise NPE / trip Spray JSON's require(x ne null) right here. The explicit
  // ServiceParam[Map[String, String]] type annotation keeps the public field/getter JVM descriptor
  // unchanged despite the anonymous subclass. Setters and build() reapply the same normalization as
  // defense in depth. Normalization is silent (drops null entries) rather than throwing, so validation
  // errors never render header values.
  val customHeaders: ServiceParam[Map[String, String]] =
    new ServiceParam[Map[String, String]](
      this, "customHeaders", "Map of Custom Header Key-Value Tuples.") {
      override def jsonEncode(value: Either[Map[String, String], String]): String =
        super.jsonEncode(value.left.map(m => ServiceAuthHeaders.sanitizeHeaderMap(m)))

      override def jsonDecode(json: String): Either[Map[String, String], String] =
        super.jsonDecode(json).left.map(m => ServiceAuthHeaders.sanitizeHeaderMap(m))
    }

  def setCustomHeaders(v: Map[String, String]): this.type = {
    // Normalize before storing so a null map, null header name, or null header value can never reach
    // setScalarParam and later NPE ComplexParamsWritable/Spray JSON persistence: a null map becomes
    // empty and null-named or null-valued entries are dropped. build() reapplies this at the shared
    // boundary as defense in depth. Public signature and legitimate headers are unchanged.
    setScalarParam(customHeaders, ServiceAuthHeaders.sanitizeHeaderMap(v))
  }

  def getCustomHeaders: Map[String, String] = getScalarParam(customHeaders)

  def setCustomHeadersCol(value: String): this.type = setVectorParam(customHeaders, value)

  def getCustomHeadersCol: String = getVectorParam(customHeaders)

  // For Pyspark compatibility accept Java HashMap as input to parameter
  // py4J only natively supports conversions from Python Dict to Java HashMap. A null HashMap is
  // handled here (never dereferenced) and null keys/values are dropped by the Scala overload above.
  def setCustomHeaders(v: java.util.HashMap[String, String]): this.type = {
    setCustomHeaders(Option(v).map(_.asScala.toMap).getOrElse(Map.empty[String, String]))
  }
}

trait HasTelemHeaders extends HasServiceParams {

  private[ml] val telemHeaders = new ServiceParam[Map[String, String]](
    this, "telemHeaders", "Map of Custom Header Key-Value Tuples."
  )

  private[ml] def setTelemHeaders(v: Map[String, String]): this.type = {
    setScalarParam(telemHeaders, v)
  }

  // For Pyspark compatibility accept Java HashMap as input to parameter
  // py4J only natively supports conversions from Python Dict to Java HashMap
  private[ml] def setTelemHeaders(v: java.util.HashMap[String, String]): this.type = {
    setTelemHeaders(v.asScala.toMap)
  }

  setDefault(telemHeaders -> Left(Map("x-ai-telemetry-properties"->
    s"""{
       |"OriginatingService": "SynapseML",
       |"ClientArtifactType": "Spark",
       |"OperationName": "${this.getClass.getName}"
       |}""".stripMargin.replaceAll("\n", ""))))

}


trait HasCustomCogServiceDomain extends Wrappable with HasURL with HasUrlPath {
  def setCustomServiceName(v: String): this.type = {
    setUrl(s"https://$v.cognitiveservices.azure.com/" + urlPath.stripPrefix("/"))
  }

  def setEndpoint(v: String): this.type = {
    setUrl(v + urlPath.stripPrefix("/"))
  }

  override def getUrl: String = this.getOrDefault(url)

  def setDefaultInternalEndpoint(v: String): this.type = setDefault(
    url, v + s"/cognitive/${this.internalServiceType}/" + urlPath.stripPrefix("/"))

  private[ml] def internalServiceType: String = ""

  def getInternalServiceType: String = internalServiceType

  override def pyAdditionalMethods: String = super.pyAdditionalMethods + {
    """def setCustomServiceName(self, value):
      |    self._java_obj = self._java_obj.setCustomServiceName(value)
      |    self._set(url=self._java_obj.getUrl())
      |    return self
      |
      |def setEndpoint(self, value):
      |    self._java_obj = self._java_obj.setEndpoint(value)
      |    self._set(url=self._java_obj.getUrl())
      |    return self
      |
      |def setDefaultInternalEndpoint(self, value):
      |    self._java_obj = self._java_obj.setDefaultInternalEndpoint(value)
      |    self._setDefault(url=self._java_obj.getDefault(self._java_obj.getParam("url")).get())
      |    return self
      |
      |def _transform(self, dataset: DataFrame) -> DataFrame:
      |    return super()._transform(dataset)
      |""".stripMargin
  }

}

case object OpenAIApiVersion extends GlobalKey[Either[String, String]]

trait HasAPIVersion extends HasServiceParams {
  val apiVersion: ServiceParam[String] = new ServiceParam[String](
    this, "apiVersion", "version of the api", isRequired = true, isURLParam = true) {
    override val payloadName: String = "api-version"
  }

  GlobalParams.registerParam(apiVersion, OpenAIApiVersion)

  def getApiVersion: String = getScalarParam(apiVersion)

  def setApiVersion(v: String): this.type = setScalarParam(apiVersion, v)

  def getApiVersionCol: String = getVectorParam(apiVersion)

  def setApiVersionCol(v: String): this.type = setVectorParam(apiVersion, v)

}

object URLEncodingUtils {

  private case class NameValuePairInternal(t: (String, String)) extends NameValuePair {
    override def getName: String = t._1

    override def getValue: String = t._2
  }

  def format(m: Map[String, String]): String = {
    URLEncodedUtils.format(m.toList.map(NameValuePairInternal).asJava, "UTF-8")
  }
}

private[ml] object ServiceAuthHeaders {
  private[ml] case class Resolution(headers: Map[String, String],
                                    usesFabricFallback: Boolean,
                                    usesSubscriptionKey: Boolean)

  private[ml] def nonBlank(value: String): Boolean = value != null && value.trim.nonEmpty

  // Normalize a header map from any caller (a writer-supplied java.util.HashMap included) into a
  // null-safe Scala map that is safe both to store as a Spark param (ComplexParamsWritable/Spray
  // JSON reject null keys and values, NPE-ing persistence) and to emit as HTTP headers: a null map
  // collapses to empty, and any entry with a null name or null value is dropped. Non-null values are
  // preserved verbatim; callers decide how to treat blank or auth-named entries. Setters normalize
  // with this before setScalarParam, and build() reapplies it at the shared boundary as defense in
  // depth.
  private[ml] def sanitizeHeaderMap(headers: Map[String, String]): Map[String, String] =
    Option(headers).getOrElse(Map.empty[String, String])
      .filter { case (name, value) => name != null && value != null }

  // Option overload for the shared boundary: a null outer Option, None, Some(null), or a null
  // underlying map all collapse to empty before the same null-key/null-value normalization.
  private def sanitizeHeaderMap(headers: Option[Map[String, String]]): Map[String, String] =
    sanitizeHeaderMap(Option(headers).flatten.orNull)

  private[ml] def hasEmbeddedCredential(headers: Option[Map[String, String]], keyHeader: String,
                                        aadHeader: String): Boolean =
    sanitizeHeaderMap(headers).exists { case (name, value) =>
      (name.equalsIgnoreCase(keyHeader) || name.equalsIgnoreCase(aadHeader)) && nonBlank(value) }

  private def addContentType(headers: mutable.Map[String, String], value: String): Unit = {
    headers.keys.filter(_.equalsIgnoreCase("Content-Type")).toSeq.foreach(headers.remove)
    headers += ("Content-Type" -> value)
  }

  // Deterministically select a non-blank credential embedded in customHeaders for one canonical
  // auth header name, canonicalizing its casing. Blank values are ignored and mixed-case duplicates
  // resolve by sorted header name, so an empty entry can never suppress a valid credential.
  private def embeddedCredential(customHeaders: Map[String, String],
                                 canonicalName: String): Option[(String, String)] =
    customHeaders.toSeq
      .collect {
        case (name, value) if name.equalsIgnoreCase(canonicalName) && nonBlank(value) => name -> value
      }
      .sortBy(_._1)
      .headOption
      .map { case (_, value) => canonicalName -> value }

  def resolve(subscriptionKey: Option[String],
              subscriptionKeyHeaderName: String,
              aadHeaderName: String,
              aadToken: Option[String],
              customAuthHeader: Option[String],
              customHeaders: Option[Map[String, String]],
              fabricFallbackAuthHeader: => Option[String],
              telemHeaders: Option[Map[String, String]],
              contentType: Option[String]): Resolution = {
    val providedCustomHeaders = sanitizeHeaderMap(customHeaders)

    // Header names that carry credentials in this context, compared case-insensitively.
    def isAuthHeaderName(name: String): Boolean =
      name.equalsIgnoreCase(subscriptionKeyHeaderName) || name.equalsIgnoreCase(aadHeaderName)

    // Select one non-blank credential and retain its source even when the auth header names coincide.
    // The by-name Fabric fallback is evaluated only when no explicit or embedded credential exists.
    val explicitAuth: Option[((String, String), Boolean)] = subscriptionKey.filter(nonBlank)
      .map(value => (subscriptionKeyHeaderName -> value) -> true)
      .orElse(aadToken.filter(nonBlank).map(value => (aadHeaderName -> ("Bearer " + value)) -> false))
      .orElse(customAuthHeader.filter(nonBlank).map(value => (aadHeaderName -> value) -> false))
      .orElse(embeddedCredential(providedCustomHeaders, subscriptionKeyHeaderName).map(_ -> true))
      .orElse(embeddedCredential(providedCustomHeaders, aadHeaderName).map(_ -> false))
    val explicitAuthHeader = explicitAuth.map(_._1)
    val fabricAuthHeader = if (explicitAuthHeader.isDefined) {
      None
    } else {
      fabricFallbackAuthHeader.filter(nonBlank).map(value => aadHeaderName -> value)
    }
    val authHeader = explicitAuthHeader.orElse(fabricAuthHeader)

    // Generic headers never carry auth: strip api-key/Authorization entries (any casing) so they
    // can neither override the resolved credential nor duplicate it under a different case.
    val headers = mutable.Map.empty[String, String]
    providedCustomHeaders.foreach { case (headerName, headerValue) =>
      if (!isAuthHeaderName(headerName)) {
        headers += (headerName -> headerValue)
      }
    }
    authHeader.foreach { case (headerName, headerValue) =>
      headers += (headerName -> headerValue)
    }
    // Telemetry/generic headers never carry auth: sanitize the map and strip any
    // api-key/Authorization entry (any casing) so telemetry can neither override the one resolved
    // credential nor duplicate it under a different case. Non-auth telemetry headers are preserved.
    sanitizeHeaderMap(telemHeaders).foreach { case (headerName, headerValue) =>
      if (!isAuthHeaderName(headerName)) {
        headers += (headerName -> headerValue)
      }
    }
    contentType.filterNot(StringUtils.isEmpty).foreach(value => addContentType(headers, value))

    Resolution(
      new scala.collection.immutable.TreeMap[String, String]() ++ headers,
      usesFabricFallback = fabricAuthHeader.isDefined,
      usesSubscriptionKey = explicitAuth.exists(_._2))
  }

  def build(subscriptionKey: Option[String],
            subscriptionKeyHeaderName: String,
            aadHeaderName: String,
            aadToken: Option[String],
            customAuthHeader: Option[String],
            customHeaders: Option[Map[String, String]],
            fabricFallbackAuthHeader: => Option[String],
            telemHeaders: Option[Map[String, String]],
            contentType: Option[String]): Map[String, String] = {
    resolve(
      subscriptionKey,
      subscriptionKeyHeaderName,
      aadHeaderName,
      aadToken,
      customAuthHeader,
      customHeaders,
      fabricFallbackAuthHeader,
      telemHeaders,
      contentType).headers
  }
}

trait HasCognitiveServiceInput extends HasURL with HasSubscriptionKey with HasAADToken with HasCustomAuthHeader
  with HasCustomHeaders with HasTelemHeaders with SynapseMLLogging {

  val customUrlRoot: Param[String] = new Param[String](
    this, "customUrlRoot", "The custom URL root for the service. " +
      "This will not append OpenAI specific model path completions (i.e. /chat/completions) to the URL.")

  def getCustomUrlRoot: String = $(customUrlRoot)

  def setCustomUrlRoot(v: String): this.type = set(customUrlRoot, v)

  protected def paramNameToPayloadName(p: Param[_]): String = p match {
    case p: ServiceParam[_] => p.payloadName
    case _ => p.name
  }

  override def getUrl: String = this.getOrDefault(url)

  protected def prepareUrlRoot: Row => String = {
    _ => getUrl
  }

  protected def prepareUrl: Row => String = {
    val urlParams: Array[ServiceParam[Any]] =
      getUrlParams.asInstanceOf[Array[ServiceParam[Any]]];
    // This semicolon is needed to avoid argument confusion
    { row: Row =>
      val appended = if (!urlParams.isEmpty) {
        "?" + URLEncodingUtils.format(urlParams.flatMap(p =>
          getValueOpt(row, p).map(v => paramNameToPayloadName(p) -> p.toValueString(v))
        ).toMap)
      } else {
        ""
      }
      if (get(customUrlRoot).nonEmpty) {
        $(customUrlRoot)
      } else {
        prepareUrlRoot(row) + appended
      }
    }
  }

  protected def prepareEntity: Row => Option[AbstractHttpEntity]

  protected def prepareMethod(): HttpRequestBase = new HttpPost()

  protected val subscriptionKeyHeaderName = "Ocp-Apim-Subscription-Key"

  protected val aadHeaderName = "Authorization"

  // Header ServiceParams may become sequences during automatic batching. Payload ServiceParams
  // continue to use getValueOpt so document-aligned values such as text and language stay batched.
  private def getHeaderStringValueOpt(row: Row, param: ServiceParam[String]): Option[String] =
    ServiceHeaderValues.stringValue(getValueAnyOpt(row, param), param.name)

  private def getHeaderMapValueOpt(
      row: Row,
      param: ServiceParam[Map[String, String]]): Option[Map[String, String]] =
    ServiceHeaderValues.mapValue(getValueAnyOpt(row, param), param.name)

  protected def contentType: Row => String = { _ => "application/json" }

  protected def getCustomAuthHeader(row: Row): Option[String] = {
    getHeaderStringValueOpt(row, CustomAuthHeader)
  }

  // The automatic Fabric fallback is eligible only when the request carries no explicit subscription
  // key, AAD token, or custom auth header for this row, each counting only when non-blank (matching
  // ServiceAuthHeaders.build, which discards blank values), so a blank/whitespace/null value can
  // never mark the fallback ineligible and leave the writer or a non-Search cognitive consumer
  // unauthenticated on Fabric. This gate intentionally does NOT parse customHeaders: precedence over
  // a credential embedded in customHeaders is enforced by ServiceAuthHeaders.build, which evaluates
  // the by-name fallback only after the embedded-credential step, so the fallback (and any token it
  // fetches) is never reached when a non-blank embedded api-key/Authorization is present.
  private[ml] def lacksExplicitAuthCredential(row: Row): Boolean =
    !Seq(subscriptionKey, AADToken, CustomAuthHeader)
      .exists(param => getHeaderStringValueOpt(row, param).isDefined)

  // The automatic Fabric fallback is the lowest-priority credential. It is supplied by-name to
  // ServiceAuthHeaders.build and therefore invoked only when build's precedence chain finds no
  // higher-priority credential (subscription key, AAD token, explicit custom-auth header, or a
  // credential embedded in customHeaders); it never overrides any of them. Because the token is
  // fetched lazily inside that chain, a Fabric token-acquisition failure can never fail header
  // preparation when a higher-priority credential is present.
  protected def getFabricFallbackAuthHeader(row: Row): Option[String] = {
    if (lacksExplicitAuthCredential(row) && PlatformDetails.runningOnFabric()) {
      logInfo("Using Default AAD Token On Fabric")
      Option(FabricClient.getCognitiveMWCTokenAuthHeader)
    } else {
      None
    }
  }

  protected def getCustomHeaders(row: Row): Option[Map[String, String]] = {
    getHeaderMapValueOpt(row, customHeaders)
  }

  protected def supportsImplicitFabricAuthRetry: Boolean = false

  protected def addHeaders(req: HttpRequestBase,
                           row: Row,
                           addContentType: Boolean = true): Unit = {

    val resolution = resolveServiceAuthHeaders(row, addContentType, getFabricFallbackAuthHeader(row))
    req.removeHeaders(HTTPRequestData.FabricAuthMarkerHeader)
    resolution.headers.foreach { case (headerName, headerValue) =>
      if (!HTTPRequestData.isFabricAuthMarker(headerName)) {
        req.addHeader(headerName, headerValue)
      }
    }
    if (resolution.usesFabricFallback && supportsImplicitFabricAuthRetry) {
      req.addHeader(HTTPRequestData.FabricAuthMarkerHeader, "true")
    }
  }

  // Returns a list of key-value pairs representing the headers
  protected def getHeaders(row: Row, addContentType: Boolean = true): Map[String, String] = {
    buildServiceAuthHeaders(row, addContentType, getFabricFallbackAuthHeader(row))
  }

  // Assembles the final auth/custom/telemetry header map. The Fabric fallback is passed in by-name
  // (rather than read here) so the shared credential-precedence resolution can be exercised in tests
  // without a live Fabric environment, and so production's getFabricFallbackAuthHeader(row) is
  // evaluated lazily -- only if ServiceAuthHeaders.build's precedence chain reaches it.
  private[ml] def buildServiceAuthHeaders(row: Row,
                                          addContentType: Boolean,
                                          fabricFallbackAuthHeader: => Option[String]): Map[String, String] = {
    resolveServiceAuthHeaders(row, addContentType, fabricFallbackAuthHeader).headers
  }

  // A key that is only a default, such as a scoped AIDefaults key, is a fallback: any other credential for the
  // row wins, whether an AAD token, a custom auth header, or a credential embedded in the custom headers.
  private[ml] def defaultKeyYields(token: Option[String], customAuth: Option[String],
                                   custom: Option[Map[String, String]]): Boolean =
    !isSet(subscriptionKey) && (Seq(token, customAuth).flatten.exists(ServiceAuthHeaders.nonBlank) ||
      ServiceAuthHeaders.hasEmbeddedCredential(custom, subscriptionKeyHeaderName, aadHeaderName))

  private def resolveServiceAuthHeaders(
      row: Row,
      addContentType: Boolean,
      fabricFallbackAuthHeader: => Option[String]): ServiceAuthHeaders.Resolution = {
    val key = getHeaderStringValueOpt(row, subscriptionKey)
    val (token, customAuth, custom) = (getHeaderStringValueOpt(row, AADToken), getCustomAuthHeader(row),
      getCustomHeaders(row))
    ServiceAuthHeaders.resolve(key.filterNot(_ => defaultKeyYields(token, customAuth, custom)),
      subscriptionKeyHeaderName, aadHeaderName, token, customAuth, custom, fabricFallbackAuthHeader,
      getHeaderMapValueOpt(row, telemHeaders), if (addContentType) Option(contentType(row)) else None)
  }

  protected def inputFunc(schema: StructType): Row => Option[HttpRequestBase] = {
    val rowToUrl = prepareUrl
    val rowToEntity = prepareEntity;
    { row: Row =>
      if (shouldSkip(row)) {
        None
      } else {
        val req = prepareMethod()
        req.setURI(new URI(rowToUrl(row)))
        addHeaders(req, row)

        req match {
          case er: HttpEntityEnclosingRequestBase =>
            rowToEntity(row).foreach(er.setEntity)
          case _ =>
        }
        Some(req)
      }
    }
  }

  protected def getInternalInputParser(schema: StructType): HTTPInputParser = {
    new CustomInputParser().setNullableUDF(inputFunc(schema))
  }
}

trait HasInternalJsonOutputParser {

  protected def responseDataType: DataType

  protected def getInternalOutputParser(schema: StructType): HTTPOutputParser = {
    new JSONOutputParser().setDataType(responseDataType)
  }
}

trait HasUrlPath {
  def urlPath: String
}

trait HasSetLinkedService extends Wrappable with HasURL with HasSubscriptionKey with HasUrlPath {
  override def pyAdditionalMethods: String = super.pyAdditionalMethods + {
    """
      |def setLinkedService(self, value):
      |    self._java_obj = self._java_obj.setLinkedService(value)
      |    self._set(url=self._java_obj.getUrl())
      |    self._paramMap.pop(self.subscriptionKey, None)
      |    if self.hasParam("subscriptionRegion"):
      |        self._paramMap.pop(self.subscriptionRegion, None)
      |    if self.hasParam("serviceName"):
      |        self._set(serviceName=self._java_obj.getServiceName())
      |    return self
      |""".stripMargin
  }


  def setLinkedService(v: String): this.type = {
    val classPath = "mssparkutils.cognitiveService"
    val cognitiveServiceClassLoader = new java.net.URLClassLoader(
      Array(new java.io.File(classPath).toURI.toURL),
      getClass.getClassLoader
    )
    val linkedServiceClass = cognitiveServiceClassLoader.loadClass("mssparkutils.cognitiveService")
    val endpointMethod = linkedServiceClass.getMethod("getEndpoint", v.getClass)
    val keyMethod = linkedServiceClass.getMethod("getKey", v.getClass)
    val endpoint = endpointMethod.invoke(linkedServiceClass, v).toString
    val key = keyMethod.invoke(linkedServiceClass, v).toString
    setUrl(endpoint + urlPath)
    setSubscriptionKey(key)
  }
}

trait HasSetLinkedServiceUsingLocation extends HasSetLinkedService with HasSetLocation {
  override def setLinkedService(v: String): this.type = {
    val classPath = "mssparkutils.cognitiveService"
    val cognitiveServiceClassLoader = new java.net.URLClassLoader(
      Array(new java.io.File(classPath).toURI.toURL),
      getClass.getClassLoader
    )
    val linkedServiceClass = cognitiveServiceClassLoader.loadClass("mssparkutils.cognitiveService")
    val locationMethod = linkedServiceClass.getMethod("getLocation", v.getClass)
    val keyMethod = linkedServiceClass.getMethod("getKey", v.getClass)
    val location = locationMethod.invoke(linkedServiceClass, v).toString
    val key = keyMethod.invoke(linkedServiceClass, v).toString
    setLocation(location)
    setSubscriptionKey(key)
  }
}

trait HasSetLocation extends Wrappable with HasURL with HasUrlPath with DomainHelper {
  override def pyAdditionalMethods: String = super.pyAdditionalMethods + {
    """
      |def setLocation(self, value):
      |    self._java_obj = self._java_obj.setLocation(value)
      |    self._set(url=self._java_obj.getUrl())
      |    if self.hasParam("subscriptionRegion"):
      |        self._paramMap.pop(self.subscriptionRegion, None)
      |    return self
      |""".stripMargin
  }

  def setLocation(v: String): this.type = {
    val domain = getLocationDomain(v)
    setUrl(s"https://$v.api.cognitive.microsoft.$domain/" + urlPath.stripPrefix("/"))
  }
}

trait DomainHelper {

  protected def getLocationDomain(location: String): String = {
    val usGovRegions = Array("usgovarizona", "usgovvirginia")
    val cnVianet = Array("chinaeast2", "chinanorth")
    val domain = location match {
      case v if usGovRegions.contains(v) => "us"
      case v if cnVianet.contains(v) => "cn"
      case _ => "com"
    }
    domain
  }
}

abstract class CognitiveServicesBaseNoHandler(val uid: String) extends Transformer
  with ConcurrencyParams with HasOutputCol
  with HasURL with ComplexParamsWritable
  with HasSubscriptionKey with HasErrorCol
  with HasAADToken with HasCustomCogServiceDomain
  with SynapseMLLogging with HasGlobalParams {

  setDefault(
    outputCol -> (this.uid + "_output"),
    errorCol -> (this.uid + "_error")
  )

  if (PlatformDetails.runningOnFabric()) {
    setDefaultInternalEndpoint(FabricClient.MLWorkloadEndpointML)
  }

  protected def handlingFunc(client: CloseableHttpClient,
                             request: HTTPRequestData): HTTPResponseData

  protected def getInternalInputParser(schema: StructType): HTTPInputParser

  protected def getInternalOutputParser(schema: StructType): HTTPOutputParser

  protected def getInternalTransformer(schema: StructType): PipelineModel = {
    val dynamicParamColName = DatasetExtensions.findUnusedColumnName("dynamic", schema)
    val badColumns = getVectorParamMap.values.toSet.diff(schema.fieldNames.toSet)
    assert(badColumns.isEmpty,
      s"Could not find dynamic columns: $badColumns in columns: ${schema.fieldNames.toSet}")

    val missingRequiredParams = this.getRequiredParams.filter {
      p => this.get(p).isEmpty && this.getDefault(p).isEmpty
    }
    assert(missingRequiredParams.isEmpty,
      s"Missing required params: ${missingRequiredParams.map(s => s.name).mkString("(", ", ", ")")}")

    val dynamicParamCols = getVectorParamMap.values.toList.map(col) match {
      case Nil => Seq(lit(false).alias("placeholder"))
      case l => l
    }

    val stages = Array(
      Lambda(_.withColumn(dynamicParamColName, struct(dynamicParamCols: _*))),
      new SimpleHTTPTransformer()
        .setInputCol(dynamicParamColName)
        .setOutputCol(getOutputCol)
        .setInputParser(getInternalInputParser(schema))
        .setOutputParser(getInternalOutputParser(schema))
        .setHandler(handlingFunc _)
        .setConcurrency(getConcurrency)
        .setConcurrentTimeout(get(concurrentTimeout))
        .setTimeout(getTimeout)
        .setErrorCol(getErrorCol),
      new DropColumns().setCol(dynamicParamColName)
    )

    NamespaceInjections.pipelineModel(stages)
  }

  override def transform(dataset: Dataset[_]): DataFrame = {
    transferGlobalParamsToParamMap()
    logTransform[DataFrame](getInternalTransformer(dataset.schema).transform(dataset), dataset.columns.length
    )
  }

  override def copy(extra: ParamMap): Transformer = defaultCopy(extra)

  override def transformSchema(schema: StructType): StructType = {
    getInternalTransformer(schema).transformSchema(schema)
  }
}

abstract class CognitiveServicesBase(uid: String) extends
  CognitiveServicesBaseNoHandler(uid) with HasHandler
