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
package org.apache.spark.sql.sedona_sql.strategy.join

import org.apache.sedona.common.S2Geography.Geography
import org.apache.sedona.common.geography.{Constructors, Functions}
import org.apache.sedona.core.enums.IndexType
import org.apache.sedona.core.serde.SedonaKryoRegistrator
import org.apache.sedona.core.spatialRddTool.IndexBuilder
import org.apache.spark.SparkConf
import org.apache.spark.serializer.{JavaSerializer, KryoSerializer, Serializer}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.types.{DataType, IntegerType}
import org.locationtech.jts.geom.{Envelope, Geometry}
import org.locationtech.jts.index.SpatialIndex
import org.scalatest.funsuite.AnyFunSuite

import scala.collection.JavaConverters._

/**
 * How the index of a geography broadcast spatial join travels: it is built in a task, returned to
 * the driver as the result of that task, and broadcast from there.
 */
class BroadcastGeographyJoinIndexSuite extends AnyFunSuite {

  private def geography(wkt: String): Geography = Constructors.geogFromWKT(wkt, 4326)

  private def row(id: Int): UnsafeRow =
    UnsafeProjection.create(Array[DataType](IntegerType)).apply(InternalRow(id)).copy()

  private def shape(wkt: String, id: Int, radius: Double, expand: Boolean): Geometry =
    JoinedGeometry.geographyJoinShape(geography(wkt), row(id), radius, expand)

  private val kryoConf =
    new SparkConf().set("spark.kryo.registrator", classOf[SedonaKryoRegistrator].getName)

  test("a join shape is only created for a non-NULL, non-empty geography") {
    assert(JoinedGeometry.geographyJoinShape(null, row(0), 0.0, expand = false) === null)
    for (wkt <- Seq(
        "POINT EMPTY",
        "LINESTRING EMPTY",
        "POLYGON EMPTY",
        "GEOMETRYCOLLECTION EMPTY"))
      assert(shape(wkt, 0, 500.0, expand = true) === null, wkt)
    val point = shape("POINT(0 0)", 7, 500.0, expand = false)
    val envelope = point.getEnvelopeInternal
    assert(envelope.covers(0.0, 0.0) && envelope.getWidth < 1e-9, envelope)
    // 500 m is 0.0045 degrees of a great circle
    val expanded = shape("POINT(0 0)", 7, 500.0, expand = true).getEnvelopeInternal
    assert(expanded.covers(new Envelope(-0.004, 0.004, -0.004, 0.004)), expanded)
    val payload = point.getUserData.asInstanceOf[GeographyJoinShape]
    assert((payload.srid, payload.row.getInt(0), payload.radius) === (4326, 7, 500.0))
    assert(Functions.distance(payload.geog, geography("POINT(0 0)")) === 0.0)
  }

  for ((name, serializer) <- Seq[(String, Serializer)](
      ("Java", new JavaSerializer(new SparkConf())),
      ("Kryo", new KryoSerializer(kryoConf)))) {

    test(s"the broadcast index can be refined after $name serialization") {
      val shapes = Seq("POINT(1 1)", "POINT(1.001 1)", "POINT(0 0)").zipWithIndex.map {
        case (wkt, id) => shape(wkt, id, 500.0, expand = true)
      }
      val index = new IndexBuilder[Geometry](IndexType.RTREE).call(shapes.iterator.asJava).next()
      val instance = serializer.newInstance()
      val copy = instance.deserialize[SpatialIndex](instance.serialize(index))
      val query = geography("POINT(1 1)")
      val matches = copy
        .query(shape("POINT(1 1)", 9, 0.0, expand = false).getEnvelopeInternal)
        .asScala
        .map(_.asInstanceOf[Geometry].getUserData.asInstanceOf[GeographyJoinShape])
        .filter(candidate => Functions.dWithin(candidate.geog, query, candidate.radius))
      assert(matches.map(_.row.getInt(0)).toSet === Set(0, 1))
      assert(matches.map(_.geog.getSRID).toSet === Set(4326))
    }
  }
}
