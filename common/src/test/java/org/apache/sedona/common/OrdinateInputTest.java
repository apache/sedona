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
package org.apache.sedona.common;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

import org.apache.sedona.common.geometrySerde.CoordinateType;
import org.apache.sedona.common.geometrySerde.GeometrySerializer;
import org.junit.Test;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.io.ParseException;

public class OrdinateInputTest {
  @Test
  public void accessorsReturnNullOnlyForAbsentOrdinates() throws ParseException {
    assertOrdinates(Constructors.point(1, 2), null, null);
    assertOrdinates(Constructors.makePoint(1.0, 2.0, null, null), null, null);
    assertOrdinates(Constructors.geomFromEWKT("POINT (1 2)"), null, null);
    assertOrdinates(Constructors.geomFromEWKT("POINT Z (1 2 3)"), 3.0, null);
    assertOrdinates(Constructors.geomFromEWKT("POINT M (1 2 4)"), null, 4.0);
    assertOrdinates(Constructors.geomFromEWKT("POINT ZM (1 2 3 4)"), 3.0, 4.0);
  }

  @Test
  public void explicitlyDeclaredNaNIsAnOrdinate() throws ParseException {
    assertOrdinates(Constructors.geomFromEWKT("POINT Z (1 2 NaN)"), Double.NaN, null);
    assertOrdinates(Constructors.makePointM(1, 2, Double.NaN), null, Double.NaN);
    assertOrdinates(Constructors.geomFromEWKT("POINT ZM (1 2 NaN 4)"), Double.NaN, 4.0);
    assertOrdinates(Constructors.geomFromEWKT("POINT ZM (1 2 3 NaN)"), 3.0, Double.NaN);
  }

  @Test
  public void pointConstructorsDeclareZEvenWhenNaN() {
    Geometry withSrid = Constructors.pointZ(1, 2, Double.NaN, 4326);
    assertEquals(4326, withSrid.getSRID());
    for (Geometry point :
        new Geometry[] {withSrid, Constructors.makePoint(1.0, 2.0, Double.NaN, null)}) {
      assertEquals(CoordinateType.XYZ, GeometrySerializer.getCoordinateType(point));
      assertOrdinates(point, Double.NaN, null);
      assertOrdinates(Functions.setSRID(point, 3857), Double.NaN, null);
    }
  }

  @Test
  public void accessorsIgnoreNonPointsAndEmptyPoints() throws ParseException {
    for (String wkt :
        new String[] {
          "POINT ZM EMPTY",
          "MULTIPOINT ZM ((1 2 3 4))",
          "GEOMETRYCOLLECTION (POINT Z (1 2 3), POINT M (1 2 4))"
        }) {
      Geometry geometry = Constructors.geomFromEWKT(wkt);
      assertNull(wkt, Functions.z(geometry));
      assertNull(wkt, Functions.m(geometry));
    }
  }

  private static void assertOrdinates(Geometry original, Double z, Double m) {
    Geometry restored = GeometrySerializer.deserialize(GeometrySerializer.serialize(original));
    assertEquals(original.getSRID(), restored.getSRID());
    for (Geometry point : new Geometry[] {original, restored}) {
      assertEquals("Z", z, Functions.z(point));
      assertEquals("M", m, Functions.m(point));
    }
  }
}
