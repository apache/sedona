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

import org.apache.sedona.common.S2Geography.{Geography, WKBGeography, WKBWriter => GeographyWKBWriter}
import org.apache.sedona.common.geography.GeographyKnnIndex
import org.apache.sedona.common.sphere.Haversine
import org.apache.spark.sql.catalyst.expressions.UnsafeRow
import org.locationtech.jts.geom.{Envelope, Geometry, GeometryFactory}
import org.locationtech.jts.io.ByteOrderValues

/**
 * Payload stored in `userData` on each Geography index entry. Carries both the Geography (for S2
 * predicate refinement) and the original row (for the join output). For `ST_DWithin` joins,
 * `radius` carries the per-row distance threshold from the row that produced this shape; for
 * non-distance predicates it remains 0.0.
 *
 * The index of a broadcast join is the result of a task before it is broadcast, so the payload
 * keeps the Geography as WKB with its SRID, which every Spark serializer can ship, and rebuilds
 * the Geography from them once per JVM, as [[GeographyKnnInput]] does.
 */
final class GeographyJoinShape private (
    val wkb: Array[Byte],
    val srid: Int,
    val row: UnsafeRow,
    val radius: Double,
    @transient private val source: Geography)
    extends Serializable {

  @transient lazy val geog: Geography =
    if (source != null) source else WKBGeography.fromWKB(wkb, srid)
}

object GeographyJoinShape {

  def apply(geog: Geography, row: UnsafeRow, radius: Double = 0.0): GeographyJoinShape = {
    val wkb = geog match {
      case wkbGeography: WKBGeography => wkbGeography.getWKBBytes
      case _ => new GeographyWKBWriter(2, ByteOrderValues.BIG_ENDIAN, false).write(geog)
    }
    new GeographyJoinShape(wkb, geog.getSRID, row, radius, geog)
  }
}

/**
 * Utility functions for generating geometries for spatial join.
 */
object JoinedGeometry {

  private val DEFAULT_FACTORY = new GeometryFactory()

  /**
   * The shape that places a Geography in a join index: a JTS Geometry whose envelope covers the
   * Geography's lat/lng bounding rectangle, expanded by `radius` meters when `expand` is set,
   * with the Geography and its row as [[GeographyJoinShape]] user data. When the rectangle wraps
   * the antimeridian we expand to the full longitude range [-180, 180]; this is a coarse filter
   * that keeps the planar index simple (apache/sedona-db PR #775 made the same trade-off; #782
   * tracks the eventual split-at-±180 optimisation).
   *
   * @return
   *   the shape, or null for a NULL or empty Geography, which matches nothing, as an empty
   *   geometry has no envelope in a planar index
   */
  def geographyJoinShape(
      geog: Geography,
      row: UnsafeRow,
      radius: Double,
      expand: Boolean): Geometry = {
    val bounds = GeographyKnnIndex.bounds(geog)
    if (bounds == null) {
      null
    } else {
      val envelope = DEFAULT_FACTORY.toGeometry(GeographyKnnIndex.toEnvelope(bounds))
      val shape =
        if (expand) geometryToExpandedEnvelope(envelope, radius, isGeography = true)
        else envelope
      shape.setUserData(GeographyJoinShape(geog, row, radius))
      shape
    }
  }

  /**
   * Convert the given geometry to an envelope expanded by distance.
   * @param geom
   *   the geometry to expand
   * @param distance
   *   the distance to expand
   * @param isGeography
   *   whether the geometry is on a sphere
   * @return
   *   the expanded envelope
   */
  def geometryToExpandedEnvelope(
      geom: Geometry,
      distance: Double,
      isGeography: Boolean): Geometry = {
    val envelope = geom.getEnvelopeInternal.copy()
    val expandedEnvelope = if (isGeography) {
      expandEnvelopeForGeography(envelope, distance)
    } else {
      val newEnvelope = envelope.copy()
      newEnvelope.expandBy(distance)
      newEnvelope
    }
    geom.getFactory.toGeometry(expandedEnvelope)
  }

  /**
   * Expand the given envelope by the given distance in meter.
   *
   * @param envelope
   *   the envelope to expand
   * @param distance
   *   in meter
   */
  private def expandEnvelopeForGeography(envelope: Envelope, distance: Double): Envelope = {
    // Use the polar radius of the spheroid as the radius of the sphere so that the expanded
    // envelope upper-bounds both spherical and spheroidal distances.
    Haversine.expandEnvelope(envelope, distance, Haversine.EARTH_POLAR_RADIUS)
  }
}
