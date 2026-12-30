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
package org.apache.sedona.common.simplify;

import java.util.Arrays;
import java.util.Objects;
import org.apache.sedona.common.annotations.PassEmpty;
import org.apache.sedona.common.geometryObjects.Circle;
import org.apache.sedona.common.utils.GeomUtils;
import org.locationtech.jts.geom.*;

public class GeometryCollectionSimplifier extends BaseSimplifier {

  @PassEmpty
  public static Geometry simplify(
      GeometryCollection geom, boolean preserveCollapsed, double epsilon) {

    Geometry[] simplifiedSubGeoms =
        Arrays.stream(GeomUtils.getSubGeometries(geom))
            .map(
                subGeom -> {
                  if (subGeom instanceof Circle) {
                    return CircleSimplifier.simplify((Circle) subGeom, preserveCollapsed, epsilon);
                  } else if (subGeom instanceof LineString) {
                    return LineStringSimplifier.simplify(
                        (LineString) subGeom, preserveCollapsed, epsilon);
                  } else if (subGeom instanceof Point) {
                    return subGeom;
                  } else if (subGeom instanceof Polygon) {
                    return PolygonSimplifier.simplify(
                        (Polygon) subGeom, preserveCollapsed, epsilon);
                  } else if (subGeom instanceof GeometryCollection) {
                    return simplify((GeometryCollection) subGeom, preserveCollapsed, epsilon);
                  } else {
                    return null;
                  }
                })
            .filter(Objects::nonNull)
            .toArray(Geometry[]::new);

    String[] distinctGeometries =
        Arrays.stream(simplifiedSubGeoms)
            .map(Geometry::getGeometryType)
            .distinct()
            .toArray(String[]::new);
    GeometryFactory geometryFactory = geom.getFactory();
    if (distinctGeometries.length == 1) {
      switch (distinctGeometries[0]) {
        case Geometry.TYPENAME_LINESTRING:
          return geometryFactory.createMultiLineString(
              Arrays.stream(simplifiedSubGeoms)
                  .map(x -> (LineString) x)
                  .toArray(LineString[]::new));
        case Geometry.TYPENAME_POLYGON:
          return geometryFactory.createMultiPolygon(
              Arrays.stream(simplifiedSubGeoms).map(x -> (Polygon) x).toArray(Polygon[]::new));
        case Geometry.TYPENAME_POINT:
          return geometryFactory.createMultiPoint(
              Arrays.stream(simplifiedSubGeoms).map(x -> (Point) x).toArray(Point[]::new));
      }
    }
    return geometryFactory.createGeometryCollection(simplifiedSubGeoms);
  }
}
