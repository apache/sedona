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

import org.apache.sedona.common.raster.WGS84Envelopes
import org.apache.sedona.common.utils.RasterUtils
import org.geotools.coverage.grid.GridCoverage2D
import org.locationtech.jts.geom.Geometry

/**
 * The shapes a join on a raster predicate puts into its index: the area in WGS84 that a raster or
 * a geometry lies in.
 */
object JoinedGeometryRaster {
  import TraitJoinQueryBase.{CRSOfAValue, CRSOnTheGlobe, LocalCRS, NoCRS}

  // Keep GridCoverage2D out of the method signatures on TraitJoinQueryBase. Java resolves
  // those signatures when deserializing the vector join lambdas, even without GeoTools.
  private[join] def crsOfARaster(raster: GridCoverage2D): CRSOfAValue = {
    val crs = raster.getCoordinateReferenceSystem
    if (!RasterUtils.hasCRS(crs)) NoCRS
    else if (RasterUtils.isLocalCRS(crs)) LocalCRS(crs)
    else CRSOnTheGlobe
  }

  /**
   * Convert the given raster to an envelope in WGS84 CRS.
   *
   * @param raster
   *   the raster to convert
   * @return
   *   the envelope in WGS84 CRS, in two parts for a raster across the antimeridian
   */
  def rasterToWGS84Envelope(raster: GridCoverage2D): Geometry = WGS84Envelopes.ofRaster(raster)

  /**
   * Convert the given geometry to an envelope in WGS84 CRS.
   *
   * @param geom
   *   the geometry to convert
   * @return
   *   the geometry itself if it is in WGS84 or has no SRID, otherwise its envelope in WGS84 CRS
   */
  def geometryToWGS84Envelope(geom: Geometry): Geometry = WGS84Envelopes.ofGeometry(geom)
}
