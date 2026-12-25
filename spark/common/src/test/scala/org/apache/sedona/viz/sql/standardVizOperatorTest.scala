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
import org.apache.sedona.viz.utils.{ImageType, Pixel}
import org.apache.spark.sql.functions.{col, expr}
import org.apache.spark.sql.sedona_viz.expressions.ST_Render
import org.apache.spark.sql.types.ArrayType

class standardVizOperatorTest extends VizTestBase {

  describe("SedonaViz SQL function Test") {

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

    it("ST_Render puts every pixel of every partition in the image") {
      val (width, height) = (60, 40)
      // One color for each pixel, spread over partitions so that the partial images are merged
      val pixels = sparkSession
        .range(0, width * height, 1, 4)
        .select(
          expr(s"""explode(ST_Pixelize(
               |  ST_Point(id % $width + 0.5D, floor(id / $width) + 0.5D), $width, $height,
               |  ST_PolygonFromEnvelope(0D, 0D, ${width}D, ${height}D)))""".stripMargin)
            .as("pixel"),
          expr("cast(id as int) - 16777216").as("color"))
        .cache()
      val expected = pixels.collect().map(row => (row.getAs[Pixel](0), row.getInt(1)))
      assert(expected.map(_._2).distinct.length == width * height)

      val image = pixels
        .selectExpr("ST_Render(pixel, color)")
        .first()
        .getAs[ImageSerializableWrapper](0)
        .getImage
      assert((image.getWidth, image.getHeight) == (width, height))
      expected.foreach { case (pixel, color) =>
        assert(image.getRGB(pixel.getX.intValue, height - pixel.getY.intValue - 1) == color)
      }

      val tiles = pixels
        .withColumn("tile", expr("ST_TileName(pixel, 1)"))
        .groupBy(col("tile"))
        .agg(expr("ST_Render(pixel, color, 1)"))
        .collect()
      assert(tiles.length == 4)
      val tileColors = tiles.flatMap { row =>
        val tile = row.getAs[ImageSerializableWrapper](1).getImage
        assert((tile.getWidth, tile.getHeight) == (width / 2, height / 2))
        for (x <- 0 until tile.getWidth; y <- 0 until tile.getHeight) yield tile.getRGB(x, y)
      }
      assert(tileColors.sorted.sameElements(expected.map(_._2).sorted))
      pixels.unpersist()
    }

    it("ST_Render keeps the last color of a pixel") {
      val image = sparkSession
        .range(0, 100, 1, 1)
        .selectExpr(
          "explode(ST_Pixelize(ST_Point(0.5D, 0.5D), 4, 4, ST_PolygonFromEnvelope(0D, 0D, 4D, 4D))) AS pixel",
          "cast(id as int) - 16777216 AS color")
        .selectExpr("ST_Render(pixel, color)")
        .first()
        .getAs[ImageSerializableWrapper](0)
        .getImage
      val colors = for (x <- 0 until 4; y <- 0 until 4) yield image.getRGB(x, y)
      assert(colors.filter(_ != 0) == Seq(99 - 16777216))
    }

    it("ST_Render has no array in its buffer") {
      // Spark converts a whole array field each time an aggregate function reads or writes it, so
      // an array of pixels would make the time quadratic in the number of pixels.
      assert(!ST_Render().bufferSchema.exists(_.dataType.isInstanceOf[ArrayType]))
    }
  }
}
