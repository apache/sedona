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

/** Distance UDFs return NULL for an empty geometry, as the Spark and Flink functions do. */
public class EmptyGeometryDistanceTest {

  @Test
  public void distanceToAnEmptyGeometryIsNull() throws ParseException {
    Geometry line = Constructors.geomFromWKT("LINESTRING (0 0, 1 1, 2 2)", 0);
    Geometry other = Constructors.geomFromWKT("LINESTRING (0 0, 1 1, 3 3)", 0);
    Geometry empty = Constructors.geomFromWKT("POLYGON EMPTY", 0);

    byte[] lineWkb = GeometrySerde.serialize(line);
    byte[] emptyWkb = GeometrySerde.serialize(empty);
    assertNull(UDFs.ST_Distance(lineWkb, emptyWkb));
    assertNull(UDFs.ST_Distance(emptyWkb, lineWkb));
    assertNull(UDFs.ST_HausdorffDistance(lineWkb, emptyWkb));
    assertNull(UDFs.ST_HausdorffDistance(lineWkb, emptyWkb, 0.5));
    assertEquals(
        1.4142135623730951,
        UDFs.ST_HausdorffDistance(lineWkb, GeometrySerde.serialize(other)),
        1e-12);

    String lineJson = GeometrySerde.serGeoJson(line);
    String emptyJson = GeometrySerde.serGeoJson(empty);
    assertNull(UDFsV2.ST_Distance(lineJson, emptyJson));
    assertNull(UDFsV2.ST_Distance(emptyJson, lineJson));
    assertNull(UDFsV2.ST_HausdorffDistance(lineJson, emptyJson));
    assertNull(UDFsV2.ST_HausdorffDistance(lineJson, emptyJson, 0.5));
    assertEquals(
        1.4142135623730951,
        UDFsV2.ST_HausdorffDistance(lineJson, GeometrySerde.serGeoJson(other)),
        1e-12);
  }

  @Test
  public void distance3dWithAnEmptyGeometryIsNull() throws ParseException {
    Geometry point = Constructors.geomFromWKT("POINT Z (1 1 1)", 0);
    Geometry origin = Constructors.geomFromWKT("POINT Z (0 0 0)", 0);
    Geometry empty = Constructors.geomFromWKT("POLYGON EMPTY", 0);

    byte[] pointWkb = GeometrySerde.serialize(point);
    byte[] emptyWkb = GeometrySerde.serialize(empty);
    assertNull(UDFs.ST_3DDistance(pointWkb, emptyWkb));
    assertNull(UDFs.ST_3DDistance(emptyWkb, pointWkb));
    assertEquals(
        Math.sqrt(3), UDFs.ST_3DDistance(GeometrySerde.serialize(origin), pointWkb), 1e-12);

    String pointJson = GeometrySerde.serGeoJson(point);
    String emptyJson = GeometrySerde.serGeoJson(empty);
    assertNull(UDFsV2.ST_3DDistance(pointJson, emptyJson));
    assertNull(UDFsV2.ST_3DDistance(emptyJson, pointJson));
    assertEquals(
        Math.sqrt(3), UDFsV2.ST_3DDistance(GeometrySerde.serGeoJson(origin), pointJson), 1e-12);
  }

  @Test
  public void maxDistanceAndLongestLineWithAnEmptyGeometryAreNull() throws ParseException {
    Geometry point = Constructors.geomFromWKT("POINT (0 0)", 0);
    Geometry other = Constructors.geomFromWKT("POINT (3 4)", 0);
    Geometry empty = Constructors.geomFromWKT("POLYGON EMPTY", 0);

    byte[] pointWkb = GeometrySerde.serialize(point);
    byte[] emptyWkb = GeometrySerde.serialize(empty);
    assertNull(UDFs.ST_MaxDistance(pointWkb, emptyWkb));
    assertNull(UDFs.ST_MaxDistance(emptyWkb, pointWkb));
    assertNull(UDFs.ST_LongestLine(pointWkb, emptyWkb));
    assertNull(UDFs.ST_LongestLine(emptyWkb, pointWkb));
    assertEquals(5.0, UDFs.ST_MaxDistance(pointWkb, GeometrySerde.serialize(other)), 1e-12);

    String pointJson = GeometrySerde.serGeoJson(point);
    String emptyJson = GeometrySerde.serGeoJson(empty);
    assertNull(UDFsV2.ST_MaxDistance(pointJson, emptyJson));
    assertNull(UDFsV2.ST_MaxDistance(emptyJson, pointJson));
    assertNull(UDFsV2.ST_LongestLine(pointJson, emptyJson));
    assertNull(UDFsV2.ST_LongestLine(emptyJson, pointJson));
    assertEquals(5.0, UDFsV2.ST_MaxDistance(pointJson, GeometrySerde.serGeoJson(other)), 1e-12);
  }

  @Test
  public void azimuthWithAnEmptyGeometryIsNull() throws ParseException {
    Geometry point = Constructors.geomFromWKT("POINT (0 0)", 0);
    Geometry other = Constructors.geomFromWKT("POINT (1 1)", 0);
    Geometry empty = Constructors.geomFromWKT("POINT EMPTY", 0);

    byte[] pointWkb = GeometrySerde.serialize(point);
    byte[] emptyWkb = GeometrySerde.serialize(empty);
    assertNull(UDFs.ST_Azimuth(pointWkb, emptyWkb));
    assertNull(UDFs.ST_Azimuth(emptyWkb, pointWkb));
    assertNull(UDFs.ST_Azimuth(emptyWkb, emptyWkb));
    assertEquals(Math.PI / 4, UDFs.ST_Azimuth(pointWkb, GeometrySerde.serialize(other)), 1e-12);

    String pointJson = GeometrySerde.serGeoJson(point);
    String emptyJson = GeometrySerde.serGeoJson(empty);
    assertNull(UDFsV2.ST_Azimuth(pointJson, emptyJson));
    assertNull(UDFsV2.ST_Azimuth(emptyJson, pointJson));
    assertNull(UDFsV2.ST_Azimuth(emptyJson, emptyJson));
    assertEquals(Math.PI / 4, UDFsV2.ST_Azimuth(pointJson, GeometrySerde.serGeoJson(other)), 1e-12);
  }
}
