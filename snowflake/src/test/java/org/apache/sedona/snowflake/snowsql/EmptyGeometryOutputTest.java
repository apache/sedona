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

/**
 * ST_AsGML, ST_AsKML and ST_GeoHash return NULL for an empty geometry, as the Spark and Flink
 * functions do.
 */
public class EmptyGeometryOutputTest {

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

  @Test
  public void geoHashOfAnEmptyPointIsNull() throws ParseException {
    Geometry empty = Constructors.geomFromWKT("POINT EMPTY", 0);
    assertNull(UDFs.ST_GeoHash(GeometrySerde.serialize(empty), 5));
    assertNull(UDFsV2.ST_GeoHash(GeometrySerde.serGeoJson(empty), 5));

    Geometry point = Constructors.geomFromWKT("POINT (1 1)", 0);
    assertEquals("s00tw", UDFs.ST_GeoHash(GeometrySerde.serialize(point), 5));
    assertEquals("s00tw", UDFsV2.ST_GeoHash(GeometrySerde.serGeoJson(point), 5));
  }
}
