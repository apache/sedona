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
package org.apache.sedona.benchmark

import org.apache.sedona.common.{Functions, FunctionsGeoTools, FunctionsProj4}
import org.apache.sedona.core.spatialRDD.SpatialRDD
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession
import org.locationtech.jts.geom.{Coordinate, Geometry, GeometryFactory, PrecisionModel}
import org.locationtech.jts.operation.buffer.BufferParameters

import java.lang.management.ManagementFactory

/**
 * Compare both directions between WGS 84 and Web Mercator or UTM zone 18N, plus 100 m spheroidal
 * buffers on cached points and lines. Reports median elapsed time and median task-thread
 * allocations per input geometry. Use a clean Maven package build so a previous shaded jar cannot
 * supply stale classes. Set GT to the GeoTools wrapper jar and run from the repository root with
 * a matching Spark installation on HotSpot.
 * {{{
 * jar cf /tmp/crs-bench.jar -C spark/common/target/test-classes org/apache/sedona/benchmark
 * spark-submit --master 'local[2]' --driver-memory 1500m \
 *   --jars "$(ls spark-shaded/target/sedona-spark-shaded-*.jar),$GT" \
 *   --class org.apache.sedona.benchmark.VectorCrsBenchmark /tmp/crs-bench.jar
 * }}}
 */
object VectorCrsBenchmark {
  private val Warmups = 6
  private val Runs = 9

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().getOrCreate()
    try {
      spark.sparkContext.setLogLevel("ERROR")
      for ((vertices, transforms, buffers) <- Seq(
          (1, 240000, 14000),
          (128, 16384, 1600),
          (1024, 2048, 256))) {
        for ((source, target) <- Seq(4326 -> 3857, 3857 -> 4326, 4326 -> 32618, 32618 -> 4326)) {
          val operation = s"EPSG:$source -> EPSG:$target"
          compare(spark, vertices, transforms, source, operation) { (input, _) =>
            val spatial = new SpatialRDD[Geometry]()
            spatial.rawSpatialRDD = input.toJavaRDD()
            spatial.CRSTransform(s"EPSG:$source", s"EPSG:$target")
            spatial.rawSpatialRDD.rdd
          }
        }
        compare(spark, vertices, buffers, 4326, "buffer") { (input, mode) =>
          if (mode == "all") {
            input.map(g => FunctionsGeoTools.bufferSpheroid(g, 100, new BufferParameters()))
          } else {
            input.map(g => Functions.buffer(g, 100, true))
          }
        }
      }
    } finally {
      spark.stop()
    }
  }

  private def geometry(row: Int, vertices: Int): Geometry = {
    val factory = new GeometryFactory(new PrecisionModel(), 4326)
    if (vertices == 1) factory.createPoint(new Coordinate(-73.98 + row * 1e-6, 40.72))
    else {
      factory.createLineString(Array.tabulate(vertices) { i =>
        new Coordinate(-74 + i * 1e-4, 40.72 + 0.001 * math.sin(i * 0.03) + row * 1e-6)
      })
    }
  }

  // Count allocations on each Spark task thread as it pulls results through the lazy iterator.
  private def consume(rows: RDD[Geometry]): (Double, Long) = {
    rows
      .mapPartitions { results =>
        val bean = ManagementFactory.getThreadMXBean.asInstanceOf[com.sun.management.ThreadMXBean]
        val thread = Thread.currentThread().getId
        val before = bean.getThreadAllocatedBytes(thread)
        require(before >= 0, "Enable thread allocation tracking to measure bytes per geometry")
        var checksum = 0.0
        while (results.hasNext) {
          val g = results.next()
          val coordinate = g.getCoordinate
          checksum += coordinate.x + coordinate.y + g.getNumPoints
        }
        Iterator.single((checksum, bean.getThreadAllocatedBytes(thread) - before))
      }
      .reduce((a, b) => (a._1 + b._1, a._2 + b._2))
  }

  private def compare(
      spark: SparkSession,
      vertices: Int,
      count: Int,
      source: Int,
      operation: String)(build: (RDD[Geometry], String) => RDD[Geometry]): Unit = {
    // Materialize projected inputs before timing so the inverse benchmark starts in meters.
    val wgs84 = spark.sparkContext.parallelize(0 until count, 4).map(geometry(_, vertices))
    val input =
      if (source == 4326) wgs84
      else wgs84.map(g => FunctionsProj4.transform(g, s"EPSG:$source"))
    input.cache()
    try {
      require(input.count() == count)
      val outputs = Seq("all", "none").map { mode =>
        spark.conf.set("spark.sedona.crs.geotools", mode)
        build(input, mode)
      }

      val times = Array.ofDim[Double](2, Runs)
      val bytes = Array.ofDim[Long](2, Runs)
      val sums = new Array[Double](2)
      for (run <- -Warmups until Runs) {
        // Alternate the order to avoid always timing one backend first.
        for (turn <- 0 to 1) {
          val backend = (run + Warmups + turn) % 2
          val start = System.nanoTime()
          val (sum, allocated) = consume(outputs(backend))
          val elapsed = System.nanoTime() - start
          sums(backend) = sum
          if (run >= 0) {
            times(backend)(run) = elapsed / 1e6
            bytes(backend)(run) = allocated / count
          }
        }
        require(
          math.abs(sums(0) - sums(1)) <= math.abs(sums(0)) * 1e-8,
          s"Output checksums differ: ${sums(0)} and ${sums(1)}")
      }
      for ((name, i) <- Seq("GeoTools", "proj4sedona").zipWithIndex) {
        val ms = times(i).sorted.apply(Runs / 2)
        val allocated = bytes(i).sorted.apply(Runs / 2)
        println(
          f"$name $operation n=$count vertices=$vertices median=$ms%.2f ms $allocated B/row")
      }
    } finally {
      input.unpersist(blocking = true)
    }
  }
}
