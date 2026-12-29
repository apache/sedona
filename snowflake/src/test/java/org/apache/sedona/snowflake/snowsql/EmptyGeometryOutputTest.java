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
import org.apache.sedona.snowflake.snowsql.udtfs.ST_MaximumInscribedCircle;
import org.junit.Test;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.io.ParseException;

/** Verify scalar and table function results for empty geometries. */
public class EmptyGeometryOutputTest {

  @Test
  public void maximumInscribedCircleEmitsNoRowsForAnEmptyPolygon() throws ParseException {
    ST_MaximumInscribedCircle function = new ST_MaximumInscribedCircle();
    Geometry empty = Constructors.geomFromWKT("POLYGON EMPTY", 0);
    Geometry square = Constructors.geomFromWKT("POLYGON ((0 0, 0 2, 2 2, 2 0, 0 0))", 0);
    assertEquals(0, function.process(GeometrySerde.serialize(empty)).count());
    assertEquals(1, function.process(GeometrySerde.serialize(square)).count());
  }

  @Test
  public void projectionAndLineEditingReturnNullForMissingCoordinates() throws ParseException {
    Geometry emptyPoint = Constructors.geomFromWKT("POINT EMPTY", 0);
    Geometry emptyLine = Constructors.geomFromWKT("LINESTRING EMPTY", 0);
    Geometry point = Constructors.geomFromWKT("POINT (1 1)", 0);
    Geometry line = Constructors.geomFromWKT("LINESTRING (0 0, 2 0)", 0);

    byte[] emptyPointWkb = GeometrySerde.serialize(emptyPoint);
    byte[] emptyLineWkb = GeometrySerde.serialize(emptyLine);
    assertNull(UDFs.ST_Project(emptyPointWkb, 2, 0));
    assertNull(UDFs.ST_Project(emptyPointWkb, 2, 0, true));
    assertNull(UDFs.ST_AddPoint(GeometrySerde.serialize(line), emptyPointWkb, -1));
    assertNull(UDFs.ST_AddPoint(emptyLineWkb, GeometrySerde.serialize(point), 0));
    assertNull(UDFs.ST_SetPoint(GeometrySerde.serialize(line), 0, emptyPointWkb));
    assertNull(UDFs.ST_SetPoint(emptyLineWkb, 0, GeometrySerde.serialize(point)));

    String emptyPointJson = GeometrySerde.serGeoJson(emptyPoint);
    String emptyLineJson = GeometrySerde.serGeoJson(emptyLine);
    assertNull(UDFsV2.ST_Project(emptyPointJson, 2, 0));
    assertNull(UDFsV2.ST_Project(emptyPointJson, 2, 0, true));
    assertNull(UDFsV2.ST_AddPoint(GeometrySerde.serGeoJson(line), emptyPointJson, -1));
    assertNull(UDFsV2.ST_AddPoint(emptyLineJson, GeometrySerde.serGeoJson(point), 0));
    assertNull(UDFsV2.ST_SetPoint(GeometrySerde.serGeoJson(line), 0, emptyPointJson));
    assertNull(UDFsV2.ST_SetPoint(emptyLineJson, 0, GeometrySerde.serGeoJson(point)));
  }

  @Test
  public void emptyGeohashesAndAbsentZAreNullForBothEncodings() throws ParseException {
    Geometry empty = Constructors.geomFromWKT("POINT EMPTY", 0);
    Geometry xy = Constructors.geomFromWKT("POINT (0 0)", 0);
    assertNull(UDFs.ST_GeoHash(GeometrySerde.serialize(empty), 5));
    assertNull(UDFsV2.ST_GeoHash(GeometrySerde.serGeoJson(empty), 5));
    assertEquals("s0000", UDFs.ST_GeoHash(GeometrySerde.serialize(xy), 5));
    assertEquals("s0000", UDFsV2.ST_GeoHash(GeometrySerde.serGeoJson(xy), 5));
    assertNull(UDFs.ST_Z(GeometrySerde.serialize(xy)));
    assertNull(UDFsV2.ST_Z(GeometrySerde.serGeoJson(xy)));
  }

  @Test
  public void hausdorffDistanceKeepsNonEmptyParts() throws ParseException {
    Geometry origin = Constructors.geomFromWKT("POINT (0 0)", 0);
    Geometry mixed = Constructors.geomFromWKT("GEOMETRYCOLLECTION (POINT EMPTY, POINT (3 4))", 0);
    assertEquals(
        5.0,
        UDFs.ST_HausdorffDistance(GeometrySerde.serialize(mixed), GeometrySerde.serialize(origin)),
        0.0);
    assertEquals(
        5.0,
        UDFsV2.ST_HausdorffDistance(
            GeometrySerde.serGeoJson(mixed), GeometrySerde.serGeoJson(origin)),
        0.0);
  }

  @Test
  public void gmlAndKmlOfAnEmptyPointAreNull() throws ParseException {
    Geometry empty = Constructors.geomFromWKT("POINT EMPTY", 0);
    byte[] emptyWkb = GeometrySerde.serialize(empty);
    assertNull(UDFs.ST_AsGML(emptyWkb));
    assertNull(UDFs.ST_AsKML(emptyWkb));

    String emptyJson = GeometrySerde.serGeoJson(empty);
    assertNull(UDFsV2.ST_AsGML(emptyJson));
    assertNull(UDFsV2.ST_AsKML(emptyJson));

    Geometry point = Constructors.geomFromWKT("POINT (1 2)", 0);
    String kml = "<Point>\n  <coordinates>1.0,2.0</coordinates>\n</Point>\n";
    assertEquals(kml, UDFs.ST_AsKML(GeometrySerde.serialize(point)));
    assertEquals(kml, UDFsV2.ST_AsKML(GeometrySerde.serGeoJson(point)));
  }
}
