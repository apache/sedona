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

import static org.junit.Assert.*;

import org.junit.Test;
import org.locationtech.jts.geom.Geometry;

public class EmptyComponentTest {
  @Test
  public void distance3dIgnoresEmptyPointsInEitherArgument() throws Exception {
    Geometry origin = Constructors.geomFromEWKT("POINT Z (0 0 0)");
    for (String wkt :
        new String[] {
          "MULTIPOINT Z (EMPTY, (1 2 2))",
          "GEOMETRYCOLLECTION (GEOMETRYCOLLECTION (POINT EMPTY), POINT Z (1 2 2))"
        }) {
      Geometry points = Constructors.geomFromEWKT(wkt);
      assertEquals(wkt, 3.0, Functions.distance3d(origin, points), 0.0);
      assertEquals(wkt, 3.0, Functions.distance3d(points, origin), 0.0);
    }
  }

  @Test
  public void dWithin3dIgnoresEmptyPolygonsAtTheDistanceThreshold() throws Exception {
    Geometry lower = Constructors.geomFromEWKT("POLYGON Z ((1 1 1, 3 1 1, 3 3 1, 1 1 1))");
    Geometry upper =
        Constructors.geomFromEWKT("MULTIPOLYGON Z (EMPTY, ((1 1 2, 3 1 2, 3 3 2, 1 1 2)))");
    assertTrue(Predicates.dWithin3D(upper, lower, 1));
    assertTrue(Predicates.dWithin3D(lower, upper, 1));
    assertFalse(Predicates.dWithin3D(upper, lower, 0.5));
  }

  @Test
  public void lineSubstringPreservesEmptyResultsAndSkipsEmptyParts() throws Exception {
    Geometry empty = Constructors.geomFromEWKT("MULTILINESTRING (EMPTY, EMPTY)");
    assertTrue(Functions.lineSubString(empty, 0.25, 1).isEmpty());

    Geometry lines = Constructors.geomFromEWKT("MULTILINESTRING (EMPTY, (1 2, 5 2), EMPTY)");
    assertEquals("LINESTRING (2 2, 4 2)", Functions.lineSubString(lines, 0.25, 0.75).toText());
  }

  @Test
  public void lineInterpolationStartsAtTheFirstNonemptyPart() throws Exception {
    Geometry lines = Constructors.geomFromEWKT("MULTILINESTRING (EMPTY, (1 2, 5 2), EMPTY)");
    assertEquals("POINT (1 2)", Functions.lineInterpolatePoint(lines, 0).toText());
    assertEquals("POINT (5 2)", Functions.lineInterpolatePoint(lines, 1).toText());

    Geometry empty = Constructors.geomFromEWKT("MULTILINESTRING (EMPTY, EMPTY)");
    assertEquals("POINT EMPTY", Functions.lineInterpolatePoint(empty, 0).toText());
  }
}
