// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.param

import org.apache.spark.annotation.DeveloperApi
import org.apache.spark.ml.param.{Param, ParamPair, Params}
import spray.json.{DefaultJsonProtocol, JsValue, JsonFormat, _}
import scala.collection.immutable.ListMap

import scala.collection.JavaConverters._

object AnyJsonFormat extends DefaultJsonProtocol {

  //scalastyle:off cyclomatic.complexity
  implicit def anyFormat: JsonFormat[Any] = {
    def throwFailure(any: Any): Nothing = {
      val valueType = if (any == null) "null" else any.getClass.toString
      throw new IllegalArgumentException(s"Cannot serialize $any of type $valueType")
    }

    new JsonFormat[Any] {
      def write(any: Any): JsValue = any match {
        case v if v == null => JsNull
        case v: JsValue => v
        case v: Int => v.toJson
        case v: Long => v.toJson
        case v: Short => v.toJson
        case v: Byte => v.toJson
        case v: Float => v.toJson
        case v: Double => v.toJson
        case v: BigDecimal => JsNumber(v)
        case v: java.math.BigDecimal => JsNumber(BigDecimal(v))
        case v: String => v.toJson
        case v: Boolean => v.toJson
        case v: Integer => v.toLong.toJson
        case v: scala.collection.Seq[_] => seqFormat[Any].write(v)
        case v: Map[_, _] => {
          val fields = v.toSeq.map {
            case (key: String, value) => key -> write(value)
            case (key, _) => throwFailure(key)
          }
          // mapFormat rebuilds larger objects as HashMap, losing schema property order.
          JsObject(ListMap(fields: _*))
        }
        case _ => throwFailure(any)
      }

      def read(value: JsValue): Any = value match {
        case JsNull => Option.empty[AnyRef].orNull
        case v: JsNumber =>
          val num = v.value
          num match {
            case _ if num.isValidInt => num.toInt
            case _ if num.isValidLong => num.toLong
            case _ if num.isDecimalDouble => num.toDouble
            case _ => num
          }
        case v: JsString => v.value
        case v: JsBoolean => v.value
        case v: JsArray => listFormat[Any].read(value)
        case v: JsObject => mapFormat[String, Any].read(value)
        case _ => throw new IllegalArgumentException(s"Cannot deserialize ${value}")
      }
    }
  }
  //scalastyle:on cyclomatic.complexity
}

/** :: DeveloperApi ::
  * Specialized generic version of `Param[Array[_]]` for Java.
  */
@DeveloperApi
class UntypedArrayParam(parent: Params, name: String, doc: String, isValid: Array[Any] => Boolean)
  extends Param[Array[Any]](parent, name, doc, isValid) with WrappableParam[Array[Any]] {
    import AnyJsonFormat._

  def this(parent: Params, name: String, doc: String) =
    this(parent, name, doc, (_: Array[Any]) => true)

  def w(value: java.util.ArrayList[_]): ParamPair[Array[Any]] =
    w(value.asScala.toArray.asInstanceOf[Array[Any]])

  def w(value: java.util.List[_]): ParamPair[Array[Any]] =
    w(value.asScala.toArray.asInstanceOf[Array[Any]])

  override def jsonEncode(value: Array[Any]): String = {
    value.toJson.compactPrint
  }

  override def jsonDecode(json: String): Array[Any] = {
    json.parseJson.convertTo[Array[Any]]
  }

}
