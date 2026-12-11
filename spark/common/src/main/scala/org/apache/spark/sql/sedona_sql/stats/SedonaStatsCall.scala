/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.spark.sql.sedona_sql.stats

import java.nio.charset.StandardCharsets

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.unsafe.types.UTF8String

import scala.collection.JavaConverters._

/**
 * A call of a Sedona statistics function, as the Python stats API sends it to a Spark Connect
 * server in the parameter of a `sedona_stats` hint.
 *
 * @param function
 *   name of the function, such as `dbscan`
 * @param arguments
 *   the arguments of the function, as the text of a JSON object
 */
case class SedonaStatsCall(function: String, arguments: String) {

  @transient private lazy val args: Map[String, Any] =
    SedonaStatsCall.mapper
      .readValue(arguments, classOf[java.util.Map[String, Any]])
      .asScala
      .toMap

  private def value(key: String): Any = {
    if (!args.contains(key)) {
      throw new IllegalArgumentException(s"$function needs argument $key")
    }
    args(key)
  }

  private def wrongType(key: String, kind: String) =
    new IllegalArgumentException(s"$function argument $key must be $kind")

  def double(key: String): Double = value(key) match {
    case n: java.lang.Number => n.doubleValue()
    case _ => throw wrongType(key, "a number")
  }

  def int(key: String): Int = value(key) match {
    case n: java.lang.Integer => n.intValue()
    case n: java.lang.Long if n.longValue().isValidInt => n.intValue()
    case _ => throw wrongType(key, "an integer")
  }

  def bool(key: String): Boolean = value(key) match {
    case b: java.lang.Boolean => b.booleanValue()
    case _ => throw wrongType(key, "a boolean")
  }

  def string(key: String): String = value(key) match {
    case s: String => s
    case _ => throw wrongType(key, "a string")
  }

  def stringOrNull(key: String): String = value(key) match {
    case null => null
    case s: String => s
    case _ => throw wrongType(key, "a string or null")
  }

  def stringsOrNull(key: String): Seq[String] = value(key) match {
    case null => null
    case list: java.util.List[_] if list.asScala.forall(_.isInstanceOf[String]) =>
      list.asScala.map(_.asInstanceOf[String]).toList
    case _ => throw wrongType(key, "a list of strings or null")
  }
}

/**
 * A decoded `sedona_stats` hint: the call, and the name of its marker column (see
 * [[SedonaStatsCall.MarkerColumn]]). The name differs from call to call, so it is not part of the
 * call. A [[SedonaStats]] node holds only the call, and two calls of a function with the same
 * arguments on the same input have the same plan, so the cached result of one serves the other.
 */
case class SedonaStatsHint(call: SedonaStatsCall, marker: String)

object SedonaStatsCall {

  /** Name of the hint that carries a call. Spark compares hint names without case. */
  val HintName = "sedona_stats"

  /** Name of the only column of the relation that the `probe` function resolves to. */
  val ProbeColumn = "sedona_stats_probe"

  /**
   * Start of the name of a column that is true in every row of a resolved call. The Python stats
   * API keeps the rows where it is true and drops it. If the hint is dropped, for example because
   * `spark.sql.optimizer.disableHints` was set after the call, the column does not exist and the
   * query fails instead of returning its input.
   *
   * The Python stats API sends a name of its own for each call, which starts with this. A Spark
   * Connect server analyzes a call on the result of another call in one pass, and there the
   * filter on a shared name would find the column of the other call.
   */
  val MarkerColumn = "sedona_stats_hint_resolved"

  private val mapper = new ObjectMapper()

  private def notPayload =
    new IllegalArgumentException(s"$HintName parameter is not a hex-encoded JSON object")

  private def toJava(value: Any): Any = value match {
    case seq: Seq[_] => seq.map(toJava).asJava
    case map: Map[_, _] => map.map { case (k, v) => k.toString -> toJava(v) }.asJava
    case other => other
  }

  /**
   * Encodes a call the way the Python stats API does: the hexadecimal UTF-8 bytes of the JSON
   * object `{"function": ..., "args": {...}, "marker": ...}`, where `marker` is optional.
   * Hexadecimal digits pass through Spark 3.5 Connect, which reads a string hint parameter as a
   * column name and splits it at dots.
   */
  def encode(function: String, args: Map[String, Any], marker: Option[String] = None): String = {
    val call = Map("function" -> function, "args" -> args) ++ marker.map("marker" -> _)
    val json = mapper.writeValueAsString(toJava(call))
    json.getBytes(StandardCharsets.UTF_8).map(b => f"${b & 0xff}%02x").mkString
  }

  /**
   * Decodes the parameters of a `sedona_stats` hint. Spark Connect 4.0 and later and
   * `Dataset.hint` pass the parameter as a string literal, Spark Connect 3.5 as a column name.
   */
  def decode(parameters: Seq[Any]): SedonaStatsHint = {
    val hex = parameters match {
      case Seq(Literal(s: UTF8String, _)) => s.toString
      case Seq(UnresolvedAttribute(Seq(s))) => s
      case Seq(s: String) => s
      case Seq(s: UTF8String) => s.toString
      case _ =>
        throw new IllegalArgumentException(s"$HintName takes one string parameter")
    }
    if (hex.length % 2 != 0 || !hex.forall(c => Character.digit(c, 16) >= 0)) throw notPayload
    val bytes = hex.grouped(2).map(Integer.parseInt(_, 16).toByte).toArray
    val root =
      try mapper.readTree(new String(bytes, StandardCharsets.UTF_8))
      catch { case _: java.io.IOException => throw notPayload }
    if (root == null || !root.isObject) throw notPayload
    val function = root.get("function")
    val args = root.get("args")
    val marker = root.get("marker")
    if (function == null || !function.isTextual || args == null || !args.isObject ||
      (marker != null && !marker.isTextual)) {
      throw notPayload
    }
    SedonaStatsHint(
      SedonaStatsCall(function.asText(), mapper.writeValueAsString(args)),
      if (marker == null) MarkerColumn else marker.asText())
  }
}
