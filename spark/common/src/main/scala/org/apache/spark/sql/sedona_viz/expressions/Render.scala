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
package org.apache.spark.sql.sedona_viz.expressions

import java.awt.image.BufferedImage
import java.nio.ByteBuffer
import org.apache.sedona.viz.core.ImageSerializableWrapper
import org.apache.sedona.viz.utils.Pixel
import org.apache.spark.internal.Logging
import org.apache.spark.sql.Row
import org.apache.spark.sql.expressions.{MutableAggregationBuffer, UserDefinedAggregateFunction}
import org.apache.spark.sql.sedona_viz.UDT.{ImageWrapperUDT, PixelUDT}
import org.apache.spark.sql.types.{BinaryType, DataType, IntegerType, StructType}

case class ST_Render() extends UserDefinedAggregateFunction with Logging {
  // This is the input fields for your aggregate function.
  override def inputSchema: org.apache.spark.sql.types.StructType = new StructType()
    .add("Pixel", new PixelUDT)
    .add("Color", IntegerType)
    .add("Zoom Level", IntegerType, nullable = true)

  // The pixels so far are packed as (x, y, color) in a byte array with room to grow. Spark hands a
  // binary buffer field over as is, but copies an array field on every read and every write, which
  // makes adding pixels one by one quadratic.
  override def bufferSchema: StructType = new StructType()
    .add("Pixels", BinaryType)
    .add("PixelCount", IntegerType)
    .add("ResolutionX", IntegerType)
    .add("ResolutionY", IntegerType)

  private val PIXEL_BYTES = 3 * Integer.BYTES
  private val MAX_BUFFER_BYTES = Int.MaxValue - 15L

  override def toString: String = s" **${ST_Render.getClass.getName}**  "

  override def dataType: DataType = new ImageWrapperUDT

  override def deterministic: Boolean = true

  override def initialize(buffer: MutableAggregationBuffer): Unit = {
    buffer(0) = new Array[Byte](0)
    buffer(1) = 0
    buffer(2) = 0
    buffer(3) = 0
  }

  override def update(buffer: MutableAggregationBuffer, input: Row): Unit = {
    val inputPixel = input.getAs[Pixel](0)
    var color = input.getInt(1)
    var numPartOnAxis = 1.0
    // If the user gives a zoom level, then we cut the images to tiles
    if (input.length == 3) numPartOnAxis = Math.pow(2, input.getInt(2))
    val reversedY = inputPixel.getResolutionY - inputPixel.getY - 1
    val truncatedResX = inputPixel.getResolutionX / numPartOnAxis
    val truncatedResY = inputPixel.getResolutionY / numPartOnAxis
    val x = inputPixel.getX.intValue() % truncatedResX.intValue()
    val y = reversedY.intValue() % truncatedResY.intValue()

    assert(truncatedResX > 0)
    assert(truncatedResY > 0)
    appendPixels(buffer, 1)(_.putInt(x).putInt(y).putInt(color))
    buffer(2) = truncatedResX.intValue()
    buffer(3) = truncatedResY.intValue()
  }

  override def merge(buffer1: MutableAggregationBuffer, buffer2: Row): Unit = {
    val leftResX = buffer1.getInt(2)
    val leftResY = buffer1.getInt(3)
    val rightResX = buffer2.getInt(2)
    val rightResY = buffer2.getInt(3)
    val rightCount = buffer2.getInt(1)
    appendPixels(buffer1, rightCount)(
      _.put(buffer2.getAs[Array[Byte]](0), 0, rightCount * PIXEL_BYTES))
    assert(Math.max(leftResX, rightResX) > 0)
    assert(Math.max(leftResY, rightResY) > 0)
    buffer1(2) = Math.max(leftResX, rightResX)
    buffer1(3) = Math.max(leftResY, rightResY)
  }

  /**
   * Makes room for more pixels at the end of the buffer, and stores the pixels that are written.
   */
  private def appendPixels(buffer: MutableAggregationBuffer, added: Int)(
      write: ByteBuffer => Unit): Unit = {
    var pixels = buffer.getAs[Array[Byte]](0)
    val count = buffer.getInt(1)
    val start = count * PIXEL_BYTES
    val needed = Math.multiplyExact(Math.addExact(count, added), PIXEL_BYTES)
    if (needed > pixels.length) {
      // Doubling keeps the copying linear in the number of pixels
      val doubled = Math.min(pixels.length * 2L, MAX_BUFFER_BYTES).toInt
      pixels = java.util.Arrays.copyOf(pixels, Math.max(needed, doubled))
    }
    write(ByteBuffer.wrap(pixels, start, needed - start))
    buffer(0) = pixels
    buffer(1) = count + added
  }

  override def evaluate(buffer: Row): Any = {
    val pixels = ByteBuffer.wrap(buffer.getAs[Array[Byte]](0))
    val w = buffer.getAs[Int](2)
    val h = buffer.getAs[Int](3)
    val bufferedImage = new BufferedImage(w, h, BufferedImage.TYPE_INT_ARGB)
    for (_ <- 0 until buffer.getInt(1)) {
      bufferedImage.setRGB(pixels.getInt(), pixels.getInt(), pixels.getInt())
    }
    new ImageSerializableWrapper(bufferedImage)
  }
}
