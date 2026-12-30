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

import org.apache.sedona.core.enums.IndexType
import org.apache.sedona.sql.TestBaseScala
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.util.AccumulatorContext
import org.locationtech.jts.index.SpatialIndex

class SpatialIndexExecSuite extends TestBaseScala {
  describe("Building a broadcast index on points") {
    for {
      raster <- Seq(false, true)
      distance <- Seq(None, Some(Literal(1.0)))
    } {
      val predicate = if (raster) "raster" else "vector"
      val join = if (distance.isDefined) "distance join" else "join"
      val action = if (raster) "registers" else "skips"
      it(s"$action the CRS accumulator for a $predicate $join") {
        val points = sparkSession
          .sql("SELECT ST_SetSRID(ST_Point(CAST(id AS DOUBLE), 0D), 4326) FROM range(2)")
          .queryExecution
          .executedPlan
        val index = SpatialIndexExec(
          points,
          points.output.head,
          IndexType.RTREE,
          isRasterPredicate = raster,
          isGeography = false,
          distance = distance)

        // Include reading the result so it cannot trigger a late registration on vector joins.
        val start = AccumulatorContext.newId()
        val broadcast = index.executeBroadcast[SpatialIndex]()
        try {
          val crs = index.crsOfItsValues
          val registered = (start until AccumulatorContext.newId()).exists { id =>
            AccumulatorContext
              .get(id)
              .exists(_.isInstanceOf[TraitJoinQueryBase.CRSOfAColumnSoFar])
          }
          assert(registered === raster)
          if (raster) assert(crs.withACRS)
          else assert(crs === TraitJoinQueryBase.noValues)
        } finally {
          broadcast.destroy()
        }
      }
    }
  }
}
