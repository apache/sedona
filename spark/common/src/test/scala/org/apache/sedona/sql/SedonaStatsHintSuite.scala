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

import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.sedona_sql.stats.SedonaStatsCall
import org.apache.spark.unsafe.types.UTF8String

class SedonaStatsHintSuite extends TestBaseScala {

  describe("payload") {
    it("decodes all three parameter forms") {
      val hex = SedonaStatsCall.encode(
        "moran",
        Map("idColumn" -> "a.b`c", "valueColumn" -> "värde", "twoTailed" -> true))
      Seq(
        SedonaStatsCall.decode(Seq(Literal(UTF8String.fromString(hex)))),
        SedonaStatsCall.decode(Seq(UnresolvedAttribute(Seq(hex)))),
        SedonaStatsCall.decode(Seq(hex))).foreach { call =>
        assert(call.function == "moran")
        assert(call.string("idColumn") == "a.b`c")
        assert(call.string("valueColumn") == "värde")
        assert(call.bool("twoTailed"))
      }
    }

    it("reads nulls, integers and string lists") {
      val call = SedonaStatsCall.decode(
        Seq(
          SedonaStatsCall.encode(
            "distance_band",
            Map(
              "geometry" -> null,
              "minPts" -> 2,
              "epsilon" -> 1,
              "savedAttributes" -> Seq("id", "geometry")))))
      assert(call.stringOrNull("geometry") == null)
      assert(call.int("minPts") == 2)
      assert(call.double("epsilon") == 1.0)
      assert(call.stringsOrNull("savedAttributes") == Seq("id", "geometry"))
    }

    it("rejects bad parameters") {
      val noParameter = intercept[IllegalArgumentException](SedonaStatsCall.decode(Seq.empty))
      assert(noParameter.getMessage == "sedona_stats takes one string parameter")

      val notHex = intercept[IllegalArgumentException](SedonaStatsCall.decode(Seq("zz")))
      assert(notHex.getMessage == "sedona_stats parameter is not a hex-encoded JSON object")

      val call =
        SedonaStatsCall.decode(Seq(SedonaStatsCall.encode("dbscan", Map("minPts" -> 2.5))))
      val notInteger = intercept[IllegalArgumentException](call.int("minPts"))
      assert(notInteger.getMessage == "dbscan argument minPts must be an integer")

      val missing = intercept[IllegalArgumentException](call.string("x"))
      assert(missing.getMessage == "dbscan needs argument x")
    }
  }
}
