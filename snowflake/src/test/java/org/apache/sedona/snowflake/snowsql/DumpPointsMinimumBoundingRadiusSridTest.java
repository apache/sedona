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
package org.apache.sedona.snowflake.snowsql;

import static org.junit.Assert.assertEquals;

import org.apache.sedona.common.Constructors;
import org.apache.sedona.snowflake.snowsql.udtfs.ST_MinimumBoundingRadius;
import org.junit.Test;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.io.ParseException;

public class DumpPointsMinimumBoundingRadiusSridTest {

  private static byte[] line() throws ParseException {
    return GeometrySerde.serialize(Constructors.geomFromWKT("LINESTRING (0 0, 4 0, 4 4)", 4326));
  }

  @Test
  public void dumpPointsKeepsSrid() throws ParseException {
    Geometry points = GeometrySerde.deserialize(UDFs.ST_DumpPoints(line()));
    assertEquals("MULTIPOINT ((0 0), (4 0), (4 4))", points.toText());
    assertEquals(4326, points.getSRID());
  }

  @Test
  public void minimumBoundingRadiusKeepsSrid() throws ParseException {
    ST_MinimumBoundingRadius.OutputRow row =
        new ST_MinimumBoundingRadius().process(line()).findFirst().get();
    Geometry center = GeometrySerde.deserialize(row.center);
    assertEquals("POINT (2 2)", center.toText());
    assertEquals(4326, center.getSRID());
    assertEquals(Math.sqrt(8), row.radius, 1e-9);
  }
}
