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
package org.apache.spark.sql.sedona_sql.expressions.raster

import org.apache.sedona.sql.TestBaseScala
import org.apache.sedona.sql.UDF.Catalog
import org.apache.spark.sql.sedona_sql.expressions.DeprecationWarning

class DeprecatedBandArrayFunctionSuite extends TestBaseScala {

  // Each deprecated function, a call of it, and the result that call has always returned. In the
  // calls, a = [1, 2, 3, 4] and b = [4, 2, 1, 4].
  private val calls: Seq[(String, String, Any)] = Seq(
    ("RS_Add", "RS_Add(a, b)", Seq(5.0, 4.0, 4.0, 8.0)),
    ("RS_Array", "RS_Array(3, 2.0D)", Seq(2.0, 2.0, 2.0)),
    ("RS_Subtract", "RS_Subtract(a, b)", Seq(3.0, 0.0, -2.0, 0.0)),
    ("RS_Multiply", "RS_Multiply(a, b)", Seq(4.0, 4.0, 3.0, 16.0)),
    ("RS_Divide", "RS_Divide(a, b)", Seq(0.25, 1.0, 3.0, 1.0)),
    ("RS_MultiplyFactor", "RS_MultiplyFactor(a, 3)", Seq(3.0, 6.0, 9.0, 12.0)),
    ("RS_Modulo", "RS_Modulo(a, 3.0D)", Seq(1.0, 2.0, 0.0, 1.0)),
    ("RS_SquareRoot", "RS_SquareRoot(a)", Seq(1.0, 1.41, 1.73, 2.0)),
    ("RS_BitwiseAnd", "RS_BitwiseAND(a, b)", Seq(0.0, 2.0, 1.0, 4.0)),
    ("RS_BitwiseOr", "RS_BitwiseOR(a, b)", Seq(5.0, 2.0, 3.0, 4.0)),
    ("RS_LogicalDifference", "RS_LogicalDifference(a, b)", Seq(1.0, 0.0, 3.0, 0.0)),
    ("RS_LogicalOver", "RS_LogicalOver(RS_Subtract(a, b), b)", Seq(3.0, 2.0, -2.0, 4.0)),
    ("RS_Normalize", "RS_Normalize(a)", Seq(0.0, 85.0, 170.0, 255.0)),
    ("RS_NormalizedDifference", "RS_NormalizedDifference(a, b)", Seq(0.6, 0.0, -0.5, 0.0)),
    ("RS_Mean", "RS_Mean(a)", 2.5),
    ("RS_Mode", "RS_Mode(b)", Seq(4.0)),
    ("RS_FetchRegion", "RS_FetchRegion(a, array(0, 0, 1, 0), array(2, 2))", Seq(1.0, 3.0)),
    ("RS_GreaterThan", "RS_GreaterThan(a, 2.0D)", Seq(0.0, 0.0, 1.0, 1.0)),
    ("RS_GreaterThanEqual", "RS_GreaterThanEqual(a, 2.0D)", Seq(0.0, 1.0, 1.0, 1.0)),
    ("RS_LessThan", "RS_LessThan(a, 2.0D)", Seq(1.0, 0.0, 0.0, 0.0)),
    ("RS_LessThanEqual", "RS_LessThanEqual(a, 2.0D)", Seq(1.0, 1.0, 0.0, 0.0)),
    ("RS_CountValue", "RS_CountValue(b, 4.0D)", 2))

  it("marks the map algebra functions on band arrays, and no other function, as deprecated") {
    val marked = Catalog.expressions.collect {
      case (identifier, info, _)
          if classOf[DeprecatedBandArrayFunction]
            .isAssignableFrom(Class.forName(info.getClassName)) =>
        identifier.funcName
    }
    assert(marked.toSet == calls.map(_._1).toSet)
  }

  it("keeps the results of the deprecated functions and warns about each of them") {
    calls.foreach { case (name, call, expected) =>
      withClue(call) {
        val result = sparkSession
          .sql(s"""
            |SELECT $call
            |FROM (SELECT array(1.0D, 2.0D, 3.0D, 4.0D) AS a, array(4.0D, 2.0D, 1.0D, 4.0D) AS b)
            |""".stripMargin)
          .head()
          .get(0)
        assert(result == expected)
        assert(DeprecationWarning.hasWarned(name))
      }
    }
  }
}
