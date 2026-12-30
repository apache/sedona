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
package org.apache.sedona.viz.sql

import org.apache.sedona.viz.core.{ImageGenerator, ImageSerializableWrapper}
import org.apache.sedona.viz.utils.ImageType

class standardVizOperatorTest extends VizTestBase {

  describe("SedonaViz SQL function Test") {

    it("propagates nulls in required visualization inputs") {
      val row = sparkSession
        .sql("""
        |SELECT ST_EncodeImage(NULL), ST_TileName(NULL, 1), ST_TileName(pixels[0], NULL),
        |       ST_Colorize(NULL, 2D), ST_Colorize(1L, NULL), ST_Colorize(1L, 2L, NULL),
        |       ST_Pixelize(NULL, 10, 10, bounds), ST_Pixelize(point, NULL, 10, bounds),
        |       ST_Pixelize(point, 10, NULL, bounds), ST_Pixelize(point, 10, 10, NULL)
        |FROM (SELECT *, ST_Pixelize(point, 10, 10, bounds) AS pixels
        |      FROM (SELECT ST_Point(1, 2) AS point, ST_PolygonFromEnvelope(0, 0, 10, 10) AS bounds))
        |""".stripMargin)
        .head()
      assert(row.toSeq.forall(_ == null))
    }

    it("ignores null weights for uniform colors and the unused fifth pixelization argument") {
      val row = sparkSession
        .sql("""
        |SELECT ST_Colorize(NULL, NULL, 'red'),
        |       size(ST_Pixelize(ST_Point(1, 2), 10, 10, ST_PolygonFromEnvelope(0, 0, 10, 10), NULL))
        |""".stripMargin)
        .head()
      assert(row.getInt(0) == java.awt.Color.RED.getRGB)
      assert(row.getInt(1) == 1)
    }

    it("renders missing weights as transparent without erasing observed pixels") {
      val row = sparkSession
        .sql("""
          |WITH pixels AS (
          |  SELECT ST_Pixelize(ST_Point(x, 0.5), 2, 1, ST_PolygonFromEnvelope(0, 0, 2, 1))[0] AS pixel,
          |         weight
          |  FROM VALUES (0.5, NULL), (1.5, 2D), (1.5, NULL) AS observations(x, weight)
          |)
          |SELECT ST_Render(pixel, ST_Colorize(weight, 2D)), ST_Colorize(2D, 2D)
          |FROM pixels
          |""".stripMargin)
        .head()
      val image = row.getAs[ImageSerializableWrapper](0).getImage
      assert(image.getWidth == 2 && image.getHeight == 1)
      assert(image.getRGB(0, 0) == 0)
      assert(image.getRGB(1, 0) == row.getInt(1))
    }

    it("retains the tile dimensions when all weights are null") {
      val image = sparkSession
        .sql("""
          |WITH pixels AS (
          |  SELECT ST_Pixelize(ST_Point(x, 0.5), 4, 2, ST_PolygonFromEnvelope(0, 0, 4, 2))[0] AS pixel,
          |         CAST(NULL AS DOUBLE) AS weight
          |  FROM VALUES (0.5), (1.5) AS observations(x)
          |)
          |SELECT ST_Render(pixel, ST_Colorize(weight, (SELECT max(weight) FROM pixels)), 1)
          |FROM pixels
          |""".stripMargin)
        .head()
        .getAs[ImageSerializableWrapper](0)
        .getImage
      assert(image.getWidth == 2 && image.getHeight == 1)
      assert(image.getRGB(0, 0) == 0 && image.getRGB(1, 0) == 0)
    }

    it("Generate a single image") {
      sparkSession
        .sql("""
          |SELECT pixel, shape FROM pointtable
          |LATERAL VIEW EXPLODE(ST_Pixelize(shape, 256, 256, ST_PolygonFromEnvelope(-126.790180,24.863836,-64.630926,50.000)) ) AS pixel
        """.stripMargin)
        .createOrReplaceTempView("pixels")
      sparkSession
        .sql("""
          |SELECT pixel, count(*) as weight
          |FROM pixels
          |GROUP BY pixel
        """.stripMargin)
        .createOrReplaceTempView("pixelaggregates")
      sparkSession
        .sql("""
          |SELECT ST_Render(pixel, ST_Colorize(weight, (SELECT max(weight) FROM pixelaggregates), 'red')) AS image
          |FROM pixelaggregates
        """.stripMargin)
        .createOrReplaceTempView("images")
      var image =
        sparkSession.table("images").take(1)(0)(0).asInstanceOf[ImageSerializableWrapper].getImage
      var imageGenerator = new ImageGenerator
      imageGenerator.SaveRasterImageAsLocalFile(
        image,
        System.getProperty("user.dir") + "/target/points",
        ImageType.PNG)
      val imageString = sparkSession.sql("""
          |SELECT ST_EncodeImage(image)
          |FROM images
        """.stripMargin)
      imageString.show(1)
    }

    it("Generate a single image using a fat query") {
      sparkSession
        .sql("""
          |SELECT ST_Envelope_Aggr(shape) as bound FROM pointtable
        """.stripMargin)
        .createOrReplaceTempView("boundtable")
      sparkSession
        .sql("""
          |SELECT pixel, shape FROM pointtable
          |LATERAL VIEW
          | EXPLODE(
          |  ST_Pixelize(
          |   ST_Transform(shape, 'epsg:4326','epsg:3857'),
          |   256,
          |   256,
          |   (SELECT ST_Transform(bound, 'epsg:4326','epsg:3857') FROM boundtable)
          |  )) AS pixel
        """.stripMargin)
        .createOrReplaceTempView("pixels")
      sparkSession.sql("""
          |CREATE OR REPLACE TEMP VIEW pixelaggregates AS
          |SELECT pixel, count(*) as weight
          |FROM pixels
          |GROUP BY pixel
        """.stripMargin)
      val images = sparkSession.sql("""
          |SELECT
          | ST_EncodeImage(ST_Render(pixel, ST_Colorize(weight, (SELECT max(weight) FROM pixelaggregates)))) AS image,
          | (SELECT ST_AsText(bound) FROM boundtable) AS boundary
          |FROM pixelaggregates
        """.stripMargin)
      images.show(1)
    }

    it("Passed the pipeline on points") {
      sparkSession
        .sql("""
          |SELECT pixel, shape FROM pointtable
          |LATERAL VIEW EXPLODE(ST_Pixelize(shape, 1000, 800, ST_PolygonFromEnvelope(-126.790180,24.863836,-64.630926,50.000))) AS pixel
        """.stripMargin)
        .createOrReplaceTempView("pixels")
      sparkSession.sql("""
          |CREATE OR REPLACE TEMP VIEW pixelaggregates AS
          |SELECT pixel, count(*) as weight
          |FROM pixels
          |GROUP BY pixel
        """.stripMargin)
      val pixelaggregates = sparkSession.table("pixelaggregates")
      pixelaggregates.show(1)
    }

    it("Passed the pipeline on polygons") {
      sparkSession
        .sql("""
          |SELECT pixel, rate, shape FROM usdata
          |LATERAL VIEW EXPLODE(ST_Pixelize(shape, 1000, 1000, ST_PolygonFromEnvelope(-126.790180,24.863836,-64.630926,50.000))) AS pixel
        """.stripMargin)
        .createOrReplaceTempView("pixels")
      sparkSession.sql("""
          |CREATE OR REPLACE TEMP VIEW pixelaggregates AS
          |SELECT pixel, count(*) as weight
          |FROM pixels
          |GROUP BY pixel
        """.stripMargin)
      val imageDf = sparkSession.sql("""
          |SELECT ST_Render(pixel, ST_Colorize(weight, (SELECT max(weight) FROM pixelaggregates))) AS image
          |FROM pixelaggregates
        """.stripMargin)
      var image = imageDf.take(1)(0)(0).asInstanceOf[ImageSerializableWrapper].getImage
      var imageGenerator = new ImageGenerator
      imageGenerator.SaveRasterImageAsLocalFile(
        image,
        System.getProperty("user.dir") + "/target/polygons",
        ImageType.PNG)
    }

    it("Passed ST_TileName") {
      var zoomLevel = 2
      sparkSession
        .sql("""
          |SELECT pixel, shape FROM pointtable
          |LATERAL VIEW EXPLODE(ST_Pixelize(shape, 1000, 1000, ST_PolygonFromEnvelope(-126.790180,24.863836,-64.630926,50.000))) AS pixel
        """.stripMargin)
        .createOrReplaceTempView("pixels")
      sparkSession.sql("""
          |CREATE OR REPLACE TEMP VIEW pixelaggregates AS
          |SELECT pixel, count(*) as weight
          |FROM pixels
          |GROUP BY pixel
        """.stripMargin)
      sparkSession
        .sql(s"""
          |SELECT pixel, weight, ST_TileName(pixel, $zoomLevel) AS pid
          |FROM pixelaggregates
        """.stripMargin)
        .createOrReplaceTempView("pixel_weights")
      val images = sparkSession.sql(s"""
          |SELECT ST_Render(pixel, ST_Colorize(weight, (SELECT max(weight) FROM pixelaggregates)), $zoomLevel) AS image
          |FROM pixel_weights
          |GROUP BY pid
        """.stripMargin)
      images.show(1)
    }
  }
}
