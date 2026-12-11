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
import static org.junit.Assert.assertNull;

import org.apache.sedona.common.Constructors;
import org.junit.Test;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.io.ParseException;

public class GeomFromEWKTAndShortestLineTest {

  @Test
  public void geomFromEWKTKeepsTheSridOfItsPrefix() throws ParseException {
    Geometry withSrid =
        GeometrySerde.deserialize(UDFs.ST_GeomFromEWKT("SRID=4269;POINT(40.7128 -74.0060)"));
    assertEquals("POINT (40.7128 -74.006)", withSrid.toText());
    assertEquals(4269, withSrid.getSRID());

    Geometry withoutSrid = GeometrySerde.deserialize(UDFs.ST_GeomFromEWKT("POINT(1 2)"));
    assertEquals("POINT (1 2)", withoutSrid.toText());
    assertEquals(0, withoutSrid.getSRID());

    assertEquals(4269, UDFs.ST_SRID(UDFs.ST_GeomFromEWKT("SRID=4269;POINT(1 2)")));
  }

  @Test
  public void shortestLineGivesTheDocumentedLines() throws ParseException {
    assertEquals("LINESTRING (0 0, 3 4)", shortestLine("POINT (0 0)", "POINT (3 4)"));
    assertEquals(
        "LINESTRING (0 1, 0 0)",
        shortestLine("POINT (0 1)", "LINESTRING (0 0, 1 0, 2 0, 3 0, 4 0, 5 0)"));
  }

  @Test
  public void shortestLineWithAnEmptyGeometryIsNull() throws ParseException {
    byte[] point = wkb("POINT (0 1)");
    byte[] empty = wkb("POLYGON EMPTY");
    assertNull(UDFs.ST_ShortestLine(point, empty));
    assertNull(UDFs.ST_ShortestLine(empty, point));
  }

  @Test
  public void shortestLineOnGeoJson() throws ParseException {
    String line =
        UDFsV2.ST_ShortestLine(
            GeometrySerde.serGeoJson(Constructors.geomFromWKT("POINT (0 1)", 0)),
            GeometrySerde.serGeoJson(
                Constructors.geomFromWKT("LINESTRING (0 0, 1 0, 2 0, 3 0, 4 0, 5 0)", 0)));
    assertEquals("LINESTRING (0 1, 0 0)", GeometrySerde.deserGeoJson(line).toText());
  }

  private static byte[] wkb(String wkt) throws ParseException {
    return GeometrySerde.serialize(Constructors.geomFromWKT(wkt, 0));
  }

  private static String shortestLine(String wkt1, String wkt2) throws ParseException {
    return GeometrySerde.deserialize(UDFs.ST_ShortestLine(wkb(wkt1), wkb(wkt2))).toText();
  }
}
