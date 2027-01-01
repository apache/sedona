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
package org.apache.sedona.sql

import io.minio.{ListObjectsArgs, MakeBucketArgs, MinioClient}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.{DataFrame, Row}
import org.scalatest.matchers.should.Matchers
import org.testcontainers.containers.MinIOContainer
import org.testcontainers.utility.DockerImageName

import java.io.FileInputStream

case class Node(id: Long, latitude: Double, longitude: Double, tags: Map[String, String])

class OsmReaderTest extends TestBaseScala with Matchers {
  val networkPath: String = resourceFolder + "osmpbf/network.osm.pbf"
  val densePath: String = resourceFolder + "osmpbf/dense.pbf"
  val nodesPath: String = resourceFolder + "osmpbf/nodes.pbf"
  private val entityCount = 64000L + 4000L + 200L

  import sparkSession.implicits._

  describe("Loading OSM data") {
    it("should load OSM data from local file") {
      sparkSession.read
        .format("osmpbf")
        .load(networkPath)
        .createOrReplaceTempView("osm")

      val cnt = sparkSession
        .sql("SELECT * FROM osm")
        .count()

      cnt shouldBe entityCount
    }

    it("should read 64-bit node IDs across multiple dense blocks without gaps or duplicates") {
      val nodes = sparkSession.read
        .format("osmpbf")
        .load(networkPath)
        .where("kind = 'node'")

      verifyIds(nodes, 5000000001L)
    }

    it("should read all way groups in a single headerless OSMData block") {
      val ways = sparkSession.read
        .format("osmpbf")
        .load(resourceFolder + "osmpbf/way-groups.pbf")

      ways.count() shouldBe 64000L
      verifyIds(ways.where("kind = 'way' AND version IS NULL"), 6000000001L)
    }

    for ((encoding, path) <- Seq("normal" -> nodesPath, "dense" -> densePath)) {
      it(s"should parse $encoding nodes") {
        sparkSession.read
          .format("osmpbf")
          .load(path)
          .select("id", "location.*", "tags")
          .selectExpr(
            "id",
            "ROUND(latitude, 2) AS latitude",
            "ROUND(longitude, 2) AS longitude",
            "tags")
          .as[Node]
          .collect() should contain theSameElementsAs Array(
          Node(5000000001L, 12.12, -37.77, Map("amenity" -> "cafe", "name" -> "Test Café")),
          Node(5000000002L, 12.12, -37.76, Map.empty),
          Node(5000000003L, 12.12, -37.75, Map("amenity" -> "bakery")))
      }
    }

    it("should be able to read from osm file on s3") {
      val container = new MinIOContainer(
        DockerImageName
          .parse("pgsty/minio:RELEASE.2026-08-04T00-00-00Z")
          .asCompatibleSubstituteFor("minio/minio"))

      container.start()

      val minioClient = createMinioClient(container)
      val makeBucketRequest = MakeBucketArgs
        .builder()
        .bucket("sedona-osm")
        .build()

      minioClient.makeBucket(makeBucketRequest)

      adjustSparkSession(sparkSessionMinio, container)

      val inputPath: String = prepareFile("network.osm.pbf", networkPath, minioClient)

      minioClient
        .listObjects(ListObjectsArgs.builder().bucket("sedona-osm").build())
        .forEach(obj => println(obj.get().objectName()))

      sparkSessionMinio.read
        .format("osmpbf")
        .load(inputPath)
        .createOrReplaceTempView("osm")

      val cnt = sparkSessionMinio
        .sql("SELECT * FROM osm")
        .count()

      cnt shouldBe entityCount
    }

    it("should properly assign values") {
      val osmData = sparkSession.read
        .format("osmpbf")
        .load(networkPath)

      osmData
        .groupBy("kind")
        .count()
        .as[(String, Long)]
        .collect()
        .toMap shouldEqual Map("node" -> 64000L, "way" -> 4000L, "relation" -> 200L)

      osmData.filter("tags is not null").count() shouldEqual entityCount

      val bounds = osmData
        .selectExpr("min(location.longitude)", "max(location.latitude)")
        .head()
      bounds.getDouble(0) shouldBe (-37.7654321 +- 1e-10)
      bounds.getDouble(1) shouldBe (12.3224567 +- 1e-10)

      osmData
        .where("id = 6000000001")
        .select("tags")
        .as[Map[String, String]]
        .head() shouldEqual Map(
        "name" -> "Test Lane",
        "surface" -> "gravel",
        "highway" -> "service")

      // make sure the nodes match with refs
      val nodes = osmData.where("kind == 'node'").as("n")
      val ways = osmData.where("kind == 'way'").as("w")
      val relations = osmData.where("kind == 'relation'").as("rel")

      ways
        .selectExpr("explode(refs) AS ref")
        .alias("w2")
        .join(nodes, col("w2.ref") === col("n.id"))
        .count() shouldEqual 64000L

      ways
        .selectExpr("explode(refs) AS ref", "id")
        .alias("w2")
        .join(nodes, col("w2.ref") === col("n.id"))
        .groupBy("w2.id")
        .count()
        .count() shouldEqual (ways.count())

      relations
        .selectExpr("explode(refs) AS ref", "id")
        .alias("r")
        .join(nodes, col("r.ref") === col("n.id"))
        .groupBy("r.id")
        .count()
        .count() shouldEqual 100L

      relations
        .selectExpr("explode(refs) AS ref", "id")
        .alias("r")
        .join(ways, col("r.ref") === col("w.id"))
        .groupBy("r.id")
        .count()
        .count() shouldEqual 100L

      relations
        .selectExpr("explode(refs) AS ref", "id")
        .alias("r1")
        .join(relations.as("r2"), col("r1.ref") === col("r2.id"))
        .groupBy("r1.id")
        .count()
        .count() shouldEqual 100L

      val route = relations
        .where("id = 7000000001")
        .select("refs", "ref_types", "ref_roles")
        .head()

      route.getSeq[Long](0) shouldEqual Seq(5000000001L, 6000000001L, 5000000032L, 6000000002L)
      route.getSeq[String](1) shouldEqual Seq("NODE", "WAY", "NODE", "WAY")
      route.getSeq[String](2) shouldEqual Seq("start", "forward", "end", "backward")

      // Every other way follows its row of the grid in reverse order.
      ways
        .where("id = 6000000002")
        .select("refs")
        .head()
        .getSeq[Long](0) shouldEqual (5000000032L to 5000000017L by -1L)
    }

    it("should parse metadata fields (changeset, timestamp, uid, user, version)") {
      val osmData = sparkSession.read
        .format("osmpbf")
        .load(networkPath)

      // All entities should have version, timestamp, changeset populated
      val totalCount = osmData.count()
      val withMetadata = osmData
        .filter("version is not null and timestamp is not null and changeset is not null")
        .count()

      withMetadata shouldEqual totalCount

      // Verify timestamp values are reasonable (after year 2000, before year 2100)
      val timestamps = osmData
        .selectExpr("min(timestamp)", "max(timestamp)")
        .collect()
        .head

      val minTimestamp = timestamps.getTimestamp(0)
      val maxTimestamp = timestamps.getTimestamp(1)

      minTimestamp.after(java.sql.Timestamp.valueOf("2000-01-01 00:00:00")) shouldBe true
      maxTimestamp.before(java.sql.Timestamp.valueOf("2100-01-01 00:00:00")) shouldBe true

      // Verify version is positive
      val minVersion = osmData
        .selectExpr("min(version)")
        .collect()
        .head
        .getInt(0)

      minVersion should be >= 1

      // Verify changeset is non-negative
      val minChangeset = osmData
        .selectExpr("min(changeset)")
        .collect()
        .head
        .getLong(0)

      minChangeset should be >= 0L

      // Verify metadata works for each entity kind
      for (kind <- Seq("node", "way", "relation")) {
        val kindData = osmData.filter(s"kind == '$kind'")
        val kindWithMeta = kindData
          .filter("version is not null and timestamp is not null")
          .count()

        kindWithMeta shouldEqual kindData.count()
      }
    }

    it("should include metadata fields in schema for dense nodes") {
      val denseData = sparkSession.read
        .format("osmpbf")
        .load(densePath)

      // Verify schema includes the new fields
      val fieldNames = denseData.schema.fieldNames
      fieldNames should contain("changeset")
      fieldNames should contain("timestamp")
      fieldNames should contain("uid")
      fieldNames should contain("user")
      fieldNames should contain("version")
      fieldNames should contain("visible")

      // The last node changes author back, exercising negative uid and user_sid deltas.
      val edits = denseData
        .orderBy("id")
        .selectExpr("changeset", "unix_seconds(timestamp)", "uid", "user", "version", "visible")
        .as[(Long, Long, Int, String, Int, Boolean)]
        .collect()

      edits shouldEqual Array(
        (100000L, 1700000000L, 42, "writer-a", 1, true),
        (100001L, 1700000001L, 43, "writer-b", 2, true),
        (100002L, 1700000002L, 42, "writer-a", 3, true))
    }

    it("should include metadata fields in schema for normal nodes") {
      val nodesData = sparkSession.read
        .format("osmpbf")
        .load(nodesPath)

      // Verify schema includes the new fields
      val fieldNames = nodesData.schema.fieldNames
      fieldNames should contain("changeset")
      fieldNames should contain("timestamp")
      fieldNames should contain("uid")
      fieldNames should contain("user")
      fieldNames should contain("version")
      fieldNames should contain("visible")
    }

    it("should handle file splits where last partition has no block boundary (GH-2781)") {
      // Force small splits so the last partition starts inside the final PBF block,
      // where no OSMData header exists. Without the fix, this causes EOFException.
      withConf(Map("spark.sql.files.maxPartitionBytes" -> "4096")) {
        val df = sparkSession.read
          .format("osmpbf")
          .load(networkPath)

        assert(df.rdd.getNumPartitions > 1)
        df.count() shouldBe entityCount
      }
    }

    it("should not lose precision due to float to double conversion") {
      // Test for accuracy loss bug in NodeExtractor and DenseNodeExtractor
      val node = sparkSession.read
        .format("osmpbf")
        .load(nodesPath)
        .where("kind == 'node'")
        .select("location.latitude", "location.longitude")
        .first()

      val latitude = node.getDouble(0)
      val longitude = node.getDouble(1)

      // Check that coordinates maintain precision beyond float limits
      val latAsFloat = latitude.toFloat
      val lonAsFloat = longitude.toFloat

      // If there's a difference, it indicates potential precision loss from float arithmetic
      val latDiff = Math.abs(latitude - latAsFloat)
      val lonDiff = Math.abs(longitude - lonAsFloat)

      // For high-precision coordinates, there should be some difference
      (latDiff > 1e-10 || lonDiff > 1e-10) shouldBe true
    }
  }

  // A contiguous range of unique IDs checks every group boundary and block reset.
  private def verifyIds(data: DataFrame, first: Long): Unit = {
    data
      .selectExpr("count(*)", "count(distinct id)", "min(id)", "max(id)")
      .head() shouldEqual Row(64000L, 64000L, first, first + 63999L)
  }

  private def prepareFile(name: String, path: String, minioClient: MinioClient): String = {
    val fis = new FileInputStream(path);
    putFileIntoBucket("sedona-osm", name, fis, minioClient)

    s"s3a://sedona-osm/$name"
  }

}
