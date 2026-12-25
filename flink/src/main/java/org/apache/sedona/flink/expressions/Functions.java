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
package org.apache.sedona.flink.expressions;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.annotation.InputGroup;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.DataTypeFactory;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.inference.InputTypeStrategies;
import org.apache.flink.table.types.inference.InputTypeStrategy;
import org.apache.flink.table.types.inference.TypeInference;
import org.apache.flink.table.types.inference.TypeStrategies;
import org.apache.flink.table.types.inference.TypeStrategy;
import org.apache.sedona.common.S2Geography.Geography;
import org.apache.sedona.common.annotations.PassNull;
import org.apache.sedona.common.geometryObjects.Box2D;
import org.apache.sedona.common.geometryObjects.Box3D;
import org.apache.sedona.common.utils.HilbertDistance;
import org.apache.sedona.flink.Box2DTypeSerializer;
import org.apache.sedona.flink.Box3DTypeSerializer;
import org.apache.sedona.flink.GeographyTypeSerializer;
import org.apache.sedona.flink.GeometryArrayTypeSerializer;
import org.apache.sedona.flink.GeometryDoublePairTypeSerializer;
import org.apache.sedona.flink.GeometryTypeSerializer;
import org.geotools.api.referencing.FactoryException;
import org.geotools.api.referencing.operation.TransformException;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.operation.buffer.BufferParameters;

public class Functions {
  // Flink passes the same Geometry object of a column to every call in a query, and some common
  // functions change the geometry they are given, so those get a copy.
  private static Geometry copyOf(Object o) {
    return o == null ? null : ((Geometry) o).copy();
  }

  public static class GeometryType extends ScalarFunction {
    @DataTypeHint("String")
    public String eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.geometryTypeWithMeasured(geom);
    }
  }

  public static class ST_LabelPoint extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.labelPoint(geom);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Integer") Integer gridResolution) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.labelPoint(geom, gridResolution);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Integer") Integer gridResolution,
        @DataTypeHint("Double") Double goodnessThreshold) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.labelPoint(geom, gridResolution, goodnessThreshold);
    }
  }

  public static class ST_Area extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.area(geom);
    }

    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeographyTypeSerializer.class,
                bridgedTo = org.apache.sedona.common.S2Geography.Geography.class)
            org.apache.sedona.common.S2Geography.Geography geog) {
      return org.apache.sedona.common.geography.Functions.area(geog);
    }
  }

  public static class ST_AreaSpheroid extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.sphere.Spheroid.area(geom);
    }
  }

  public static class ST_Azimuth extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o2) {
      Geometry geom1 = (Geometry) o1;
      Geometry geom2 = (Geometry) o2;
      return org.apache.sedona.common.Functions.azimuth(geom1, geom2);
    }
  }

  public static class ST_ApproximateMedialAxis extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.approximateMedialAxis(geom);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @PassNull @DataTypeHint("Integer") Integer maxVertices) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.approximateMedialAxis(geom, maxVertices);
    }
  }

  public static class ST_Boundary extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.boundary(geom);
    }
  }

  public static class ST_Buffer extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double radius)
        throws FactoryException, TransformException {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.buffer(geom, radius);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double radius,
        @DataTypeHint("Boolean") Boolean useSpheroid)
        throws FactoryException, TransformException {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.buffer(geom, radius, useSpheroid);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double radius,
        @DataTypeHint("Boolean") Boolean useSpheroid,
        @DataTypeHint("String") String params)
        throws FactoryException, TransformException {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.buffer(geom, radius, useSpheroid, params);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeographyTypeSerializer.class,
        bridgedTo = org.apache.sedona.common.S2Geography.Geography.class)
    public org.apache.sedona.common.S2Geography.Geography eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeographyTypeSerializer.class,
                bridgedTo = org.apache.sedona.common.S2Geography.Geography.class)
            org.apache.sedona.common.S2Geography.Geography geog,
        @DataTypeHint("Double") Double radius) {
      return org.apache.sedona.common.geography.Functions.buffer(geog, radius);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeographyTypeSerializer.class,
        bridgedTo = org.apache.sedona.common.S2Geography.Geography.class)
    public org.apache.sedona.common.S2Geography.Geography eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeographyTypeSerializer.class,
                bridgedTo = org.apache.sedona.common.S2Geography.Geography.class)
            org.apache.sedona.common.S2Geography.Geography geog,
        @DataTypeHint("Double") Double radius,
        @DataTypeHint("Boolean") Boolean useSpheroid) {
      return org.apache.sedona.common.geography.Functions.buffer(geog, radius, useSpheroid);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeographyTypeSerializer.class,
        bridgedTo = org.apache.sedona.common.S2Geography.Geography.class)
    public org.apache.sedona.common.S2Geography.Geography eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeographyTypeSerializer.class,
                bridgedTo = org.apache.sedona.common.S2Geography.Geography.class)
            org.apache.sedona.common.S2Geography.Geography geog,
        @DataTypeHint("Double") Double radius,
        @DataTypeHint("String") String parameters) {
      return org.apache.sedona.common.geography.Functions.buffer(geog, radius, parameters);
    }
  }

  public static class ST_BestSRID extends ScalarFunction {
    @DataTypeHint("Integer")
    public int eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.bestSRID(geom);
    }
  }

  public static class ST_ShiftLongitude extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = copyOf(o);
      return org.apache.sedona.common.Functions.shiftLongitude(geom);
    }
  }

  public static class ST_ClosestPoint extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object g1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object g2) {
      Geometry geom1 = (Geometry) g1;
      Geometry geom2 = (Geometry) g2;
      return org.apache.sedona.common.Functions.closestPoint(geom1, geom2);
    }
  }

  public static class ST_ShortestLine extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object g1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object g2) {
      Geometry geom1 = (Geometry) g1;
      Geometry geom2 = (Geometry) g2;
      return org.apache.sedona.common.Functions.shortestLine(geom1, geom2);
    }
  }

  public static class ST_OffsetCurve extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double distance) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.offsetCurve(geom, distance);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double distance,
        @DataTypeHint("Integer") Integer quadrantSegments) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.offsetCurve(geom, distance, quadrantSegments);
    }
  }

  public static class ST_Centroid extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.getCentroid(geom);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeographyTypeSerializer.class,
        bridgedTo = org.apache.sedona.common.S2Geography.Geography.class)
    public org.apache.sedona.common.S2Geography.Geography eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeographyTypeSerializer.class,
                bridgedTo = org.apache.sedona.common.S2Geography.Geography.class)
            org.apache.sedona.common.S2Geography.Geography geog) {
      return org.apache.sedona.common.geography.Functions.centroid(geog);
    }
  }

  public static class ST_Collect extends ScalarFunction {
    @Override
    public TypeInference getTypeInference(DataTypeFactory typeFactory) {
      DataType geometryType =
          DataTypes.RAW(Geometry.class, GeometryTypeSerializer.INSTANCE).nullable();
      DataType geographyType =
          DataTypes.RAW(Geography.class, GeographyTypeSerializer.INSTANCE).nullable();
      DataType geometryArrayType =
          DataTypes.ARRAY(geometryType).bridgedTo(Geometry[].class).nullable();
      DataType geographyArrayType =
          DataTypes.ARRAY(geographyType).bridgedTo(Geography[].class).nullable();

      InputTypeStrategy geometryPair =
          InputTypeStrategies.explicitSequence(geometryType, geometryType);
      InputTypeStrategy geographyPair =
          InputTypeStrategies.explicitSequence(geographyType, geographyType);
      InputTypeStrategy geometryArray = InputTypeStrategies.explicitSequence(geometryArrayType);
      InputTypeStrategy geographyArray = InputTypeStrategies.explicitSequence(geographyArrayType);
      Map<InputTypeStrategy, TypeStrategy> outputs = new LinkedHashMap<>();
      outputs.put(geometryPair, TypeStrategies.explicit(geometryType));
      outputs.put(geographyPair, TypeStrategies.explicit(geographyType));
      outputs.put(geometryArray, TypeStrategies.explicit(geometryType));
      outputs.put(geographyArray, TypeStrategies.explicit(geographyType));

      return TypeInference.newBuilder()
          .inputTypeStrategy(
              InputTypeStrategies.or(geometryPair, geographyPair, geometryArray, geographyArray))
          .outputTypeStrategy(TypeStrategies.mapping(outputs))
          .build();
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o2) {
      Geometry geom1 = (Geometry) o1;
      Geometry geom2 = (Geometry) o2;
      Geometry[] geoms = new Geometry[] {geom1, geom2};
      return org.apache.sedona.common.Functions.createMultiGeometry(geoms);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeographyTypeSerializer.class,
        bridgedTo = Geography.class)
    public Geography eval(@PassNull Geography geog1, @PassNull Geography geog2) {
      return org.apache.sedona.common.geography.Functions.createMultiGeography(
          new Geography[] {geog1, geog2});
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(Geometry[] geoms) {
      return org.apache.sedona.common.Functions.createMultiGeometry(geoms);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeographyTypeSerializer.class,
        bridgedTo = Geography.class)
    public Geography eval(Geography[] geographies) {
      return org.apache.sedona.common.geography.Functions.createMultiGeography(geographies);
    }
  }

  public static class ST_CollectionExtract extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.collectionExtract(geom);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @PassNull @DataTypeHint("Integer") Integer geoType) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.collectionExtract(geom, geoType);
    }
  }

  public static class ST_ConcaveHull extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double pctConvex) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.concaveHull(geom, pctConvex, false);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double pctConvex,
        @DataTypeHint("Boolean") Boolean allowHoles) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.concaveHull(geom, pctConvex, allowHoles);
    }
  }

  public static class ST_ConvexHull extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.convexHull(geom);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeographyTypeSerializer.class,
        bridgedTo = Geography.class)
    public Geography eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeographyTypeSerializer.class,
                bridgedTo = Geography.class)
            Geography geog) {
      return org.apache.sedona.common.geography.Functions.convexHull(geog);
    }
  }

  public static class ST_CrossesDateLine extends ScalarFunction {
    /** Constructor for relation checking without duplicate removal */
    public ST_CrossesDateLine() {}

    @DataTypeHint("Boolean")
    public Boolean eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.crossesDateLine(geom);
    }
  }

  public static class ST_Envelope extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.envelope(geom);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeographyTypeSerializer.class,
        bridgedTo = org.apache.sedona.common.S2Geography.Geography.class)
    public org.apache.sedona.common.S2Geography.Geography eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeographyTypeSerializer.class,
                bridgedTo = org.apache.sedona.common.S2Geography.Geography.class)
            org.apache.sedona.common.S2Geography.Geography geog,
        @DataTypeHint("Boolean") Boolean splitAtAntiMeridian) {
      return org.apache.sedona.common.geography.Functions.getEnvelope(geog, splitAtAntiMeridian);
    }
  }

  public static class ST_Box2D extends ScalarFunction {
    @DataTypeHint(value = "RAW", rawSerializer = Box2DTypeSerializer.class, bridgedTo = Box2D.class)
    public Box2D eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.box2D(geom);
    }
  }

  public static class ST_Box3D extends ScalarFunction {
    @DataTypeHint(value = "RAW", rawSerializer = Box3DTypeSerializer.class, bridgedTo = Box3D.class)
    public Box3D eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.box3D(geom);
    }
  }

  public static class ST_OrientedEnvelope extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = org.locationtech.jts.geom.Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = org.locationtech.jts.geom.Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.orientedEnvelope(geom);
    }
  }

  public static class ST_Expand extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint(value = "Double") Double uniformDelta) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.expand(geom, uniformDelta);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint(value = "Double") Double deltaX,
        @DataTypeHint(value = "Double") Double deltaY) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.expand(geom, deltaX, deltaY);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint(value = "Double") Double deltaX,
        @DataTypeHint(value = "Double") Double deltaY,
        @DataTypeHint(value = "Double") Double deltaZ) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.expand(geom, deltaX, deltaY, deltaZ);
    }

    @DataTypeHint(value = "RAW", rawSerializer = Box2DTypeSerializer.class, bridgedTo = Box2D.class)
    public Box2D eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = Box2DTypeSerializer.class,
                bridgedTo = Box2D.class)
            Box2D box,
        @DataTypeHint(value = "Double") Double uniformDelta) {
      return org.apache.sedona.common.Functions.expand(box, uniformDelta);
    }

    @DataTypeHint(value = "RAW", rawSerializer = Box2DTypeSerializer.class, bridgedTo = Box2D.class)
    public Box2D eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = Box2DTypeSerializer.class,
                bridgedTo = Box2D.class)
            Box2D box,
        @DataTypeHint(value = "Double") Double deltaX,
        @DataTypeHint(value = "Double") Double deltaY) {
      return org.apache.sedona.common.Functions.expand(box, deltaX, deltaY);
    }
  }

  public static class ST_Dimension extends ScalarFunction {
    @DataTypeHint("Integer")
    public Integer eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.dimension(geom);
    }
  }

  public static class ST_Difference extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o2) {
      Geometry geom1 = (Geometry) o1;
      Geometry geom2 = (Geometry) o2;
      return org.apache.sedona.common.Functions.difference(geom1, geom2);
    }
  }

  public static class ST_Distance extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o2) {
      Geometry geom1 = (Geometry) o1;
      Geometry geom2 = (Geometry) o2;
      return org.apache.sedona.common.Functions.distance(geom1, geom2);
    }

    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeographyTypeSerializer.class,
                bridgedTo = org.apache.sedona.common.S2Geography.Geography.class)
            org.apache.sedona.common.S2Geography.Geography g1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeographyTypeSerializer.class,
                bridgedTo = org.apache.sedona.common.S2Geography.Geography.class)
            org.apache.sedona.common.S2Geography.Geography g2) {
      return org.apache.sedona.common.geography.Functions.distance(g1, g2);
    }
  }

  public static class ST_DistanceSphere extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o2) {
      Geometry geom1 = (Geometry) o1;
      Geometry geom2 = (Geometry) o2;
      return org.apache.sedona.common.sphere.Haversine.distance(geom1, geom2);
    }

    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o2,
        @DataTypeHint("Double") Double radius) {
      Geometry geom1 = (Geometry) o1;
      Geometry geom2 = (Geometry) o2;
      return org.apache.sedona.common.sphere.Haversine.distance(geom1, geom2, radius);
    }
  }

  public static class ST_DistanceSpheroid extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o2) {
      Geometry geom1 = (Geometry) o1;
      Geometry geom2 = (Geometry) o2;
      return org.apache.sedona.common.sphere.Spheroid.distance(geom1, geom2);
    }
  }

  public static class ST_3DDistance extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o2) {
      Geometry geom1 = (Geometry) o1;
      Geometry geom2 = (Geometry) o2;
      return org.apache.sedona.common.Functions.distance3d(geom1, geom2);
    }
  }

  public static class ST_Dump extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryArrayTypeSerializer.class,
        bridgedTo = Geometry[].class)
    public Geometry[] eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom1 = (Geometry) o;
      return org.apache.sedona.common.Functions.dump(geom1);
    }
  }

  public static class ST_DumpPoints extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryArrayTypeSerializer.class,
        bridgedTo = Geometry[].class)
    public Geometry[] eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom1 = (Geometry) o;
      return org.apache.sedona.common.Functions.dumpPoints(geom1);
    }
  }

  public static class ST_EndPoint extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom1 = (Geometry) o;
      return org.apache.sedona.common.Functions.endPoint(geom1);
    }
  }

  public static class ST_GeometryType extends ScalarFunction {
    @DataTypeHint("String")
    public String eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.geometryType(geom);
    }

    @DataTypeHint("String")
    public String eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeographyTypeSerializer.class,
                bridgedTo = org.apache.sedona.common.S2Geography.Geography.class)
            org.apache.sedona.common.S2Geography.Geography geog) {
      return org.apache.sedona.common.geography.Functions.geometryType(geog);
    }
  }

  public static class ST_Intersection extends ScalarFunction {
    // Reflection cannot distinguish the Geometry and Geography RAW pair overloads, so define the
    // accepted same-type pairs and their return types explicitly.
    @Override
    public TypeInference getTypeInference(DataTypeFactory typeFactory) {
      DataType geometryType =
          DataTypes.RAW(Geometry.class, GeometryTypeSerializer.INSTANCE).nullable();
      DataType geographyType =
          DataTypes.RAW(Geography.class, GeographyTypeSerializer.INSTANCE).nullable();

      InputTypeStrategy geometryPair =
          InputTypeStrategies.explicitSequence(geometryType, geometryType);
      InputTypeStrategy geographyPair =
          InputTypeStrategies.explicitSequence(geographyType, geographyType);
      Map<InputTypeStrategy, TypeStrategy> outputs = new LinkedHashMap<>();
      outputs.put(geometryPair, TypeStrategies.explicit(geometryType));
      outputs.put(geographyPair, TypeStrategies.explicit(geographyType));

      return TypeInference.newBuilder()
          .inputTypeStrategy(InputTypeStrategies.or(geometryPair, geographyPair))
          .outputTypeStrategy(TypeStrategies.mapping(outputs))
          .build();
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object g1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object g2) {
      Geometry geom1 = (Geometry) g1;
      Geometry geom2 = (Geometry) g2;
      return org.apache.sedona.common.Functions.intersection(geom1, geom2);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeographyTypeSerializer.class,
        bridgedTo = Geography.class)
    public Geography eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeographyTypeSerializer.class,
                bridgedTo = Geography.class)
            Geography geog1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeographyTypeSerializer.class,
                bridgedTo = Geography.class)
            Geography geog2) {
      return org.apache.sedona.common.geography.Functions.intersection(geog1, geog2);
    }
  }

  public static class ST_Length extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.length(geom);
    }

    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeographyTypeSerializer.class,
                bridgedTo = org.apache.sedona.common.S2Geography.Geography.class)
            org.apache.sedona.common.S2Geography.Geography geog) {
      return org.apache.sedona.common.geography.Functions.length(geog);
    }
  }

  public static class ST_Length2D extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.length(geom);
    }
  }

  public static class ST_LengthSpheroid extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.sphere.Spheroid.length(geom);
    }
  }

  public static class ST_LineInterpolatePoint extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double fraction) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.lineInterpolatePoint(geom, fraction);
    }
  }

  public static class ST_LineLocatePoint extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object p) {
      Geometry geom = (Geometry) o;
      Geometry point = (Geometry) p;
      return org.apache.sedona.common.Functions.lineLocatePoint(geom, point);
    }
  }

  public static class ST_LocateAlong extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint(value = "Double") Double measure,
        @DataTypeHint(value = "Double") Double offset) {
      Geometry linear = (Geometry) o;
      return org.apache.sedona.common.Functions.locateAlong(linear, measure, offset);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint(value = "Double") Double measure) {
      Geometry linear = (Geometry) o;
      return org.apache.sedona.common.Functions.locateAlong(linear, measure);
    }
  }

  public static class ST_LongestLine extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object g1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object g2) {
      Geometry geom1 = (Geometry) g1;
      Geometry geom2 = (Geometry) g2;
      return org.apache.sedona.common.Functions.longestLine(geom1, geom2);
    }
  }

  public static class ST_YMin extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.yMin(geom);
    }

    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = Box2DTypeSerializer.class,
                bridgedTo = Box2D.class)
            Box2D box) {
      return org.apache.sedona.common.Functions.yMin(box);
    }

    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = Box3DTypeSerializer.class,
                bridgedTo = Box3D.class)
            Box3D box) {
      return org.apache.sedona.common.Functions.yMin(box);
    }
  }

  public static class ST_YMax extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.yMax(geom);
    }

    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = Box2DTypeSerializer.class,
                bridgedTo = Box2D.class)
            Box2D box) {
      return org.apache.sedona.common.Functions.yMax(box);
    }

    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = Box3DTypeSerializer.class,
                bridgedTo = Box3D.class)
            Box3D box) {
      return org.apache.sedona.common.Functions.yMax(box);
    }
  }

  public static class ST_ZMax extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.zMax(geom);
    }

    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = Box3DTypeSerializer.class,
                bridgedTo = Box3D.class)
            Box3D box) {
      return org.apache.sedona.common.Functions.zMax(box);
    }
  }

  public static class ST_ZMin extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.zMin(geom);
    }

    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = Box3DTypeSerializer.class,
                bridgedTo = Box3D.class)
            Box3D box) {
      return org.apache.sedona.common.Functions.zMin(box);
    }
  }

  public static class ST_NDims extends ScalarFunction {
    @DataTypeHint("Integer")
    public Integer eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.nDims(geom);
    }
  }

  public static class ST_FlipCoordinates extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = copyOf(o);
      return org.apache.sedona.common.Functions.flipCoordinates(geom);
    }
  }

  public static class ST_GeoHash extends ScalarFunction {
    @DataTypeHint("String")
    public String eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object geometry,
        Integer precision) {
      Geometry geom = (Geometry) geometry;
      return org.apache.sedona.common.Functions.geohash(geom, precision);
    }
  }

  public static class ST_GeoHashNeighbors extends ScalarFunction {
    @DataTypeHint("ARRAY<STRING>")
    public String[] eval(String geohash) {
      return org.apache.sedona.common.Functions.geohashNeighbors(geohash);
    }
  }

  public static class ST_GeoHashNeighbor extends ScalarFunction {
    @DataTypeHint("String")
    public String eval(String geohash, String direction) {
      return org.apache.sedona.common.Functions.geohashNeighbor(geohash, direction);
    }
  }

  public static class ST_Perimeter extends ScalarFunction {
    @DataTypeHint(value = "Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.perimeter(geom);
    }

    @DataTypeHint(value = "Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        Boolean use_spheroid) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.perimeter(geom, use_spheroid);
    }

    @DataTypeHint(value = "Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        Boolean use_spheroid,
        boolean lenient) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.perimeter(geom, use_spheroid, lenient);
    }
  }

  public static class ST_Perimeter2D extends ScalarFunction {
    @DataTypeHint(value = "Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.perimeter(geom);
    }

    @DataTypeHint(value = "Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        Boolean use_spheroid) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.perimeter(geom, use_spheroid);
    }

    @DataTypeHint(value = "Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        Boolean use_spheroid,
        boolean lenient) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.perimeter(geom, use_spheroid, lenient);
    }
  }

  public static class ST_PointOnSurface extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.pointOnSurface(geom);
    }
  }

  public static class ST_ReducePrecision extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Integer") Integer precisionScale) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.reducePrecision(geom, precisionScale);
    }
  }

  public static class ST_Reverse extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.reverse(geom);
    }
  }

  public static class ST_GeometryN extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        int n) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.geometryN(geom, n);
    }
  }

  public static class ST_InteriorRingN extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        int n) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.interiorRingN(geom, n);
    }
  }

  public static class ST_PointN extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        int n) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.pointN(geom, n);
    }
  }

  public static class ST_NPoints extends ScalarFunction {
    @DataTypeHint("Integer")
    public Integer eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.nPoints(geom);
    }

    @DataTypeHint("Integer")
    public Integer eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeographyTypeSerializer.class,
                bridgedTo = org.apache.sedona.common.S2Geography.Geography.class)
            org.apache.sedona.common.S2Geography.Geography geog) {
      return org.apache.sedona.common.geography.Functions.nPoints(geog);
    }
  }

  public static class ST_NumGeometries extends ScalarFunction {
    @DataTypeHint("Integer")
    public Integer eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.numGeometries(geom);
    }

    @DataTypeHint("Integer")
    public Integer eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeographyTypeSerializer.class,
                bridgedTo = org.apache.sedona.common.S2Geography.Geography.class)
            org.apache.sedona.common.S2Geography.Geography geog) {
      return org.apache.sedona.common.geography.Functions.numGeometries(geog);
    }
  }

  public static class ST_NumInteriorRings extends ScalarFunction {
    @DataTypeHint("Integer")
    public Integer eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.numInteriorRings(geom);
    }
  }

  public static class ST_NumInteriorRing extends ScalarFunction {
    @DataTypeHint("Integer")
    public Integer eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.numInteriorRings(geom);
    }
  }

  public static class ST_ExteriorRing extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.exteriorRing(geom);
    }
  }

  public static class ST_AsEWKT extends ScalarFunction {
    @DataTypeHint("String")
    public String eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.asEWKT(geom);
    }

    @DataTypeHint("String")
    public String eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeographyTypeSerializer.class,
                bridgedTo = org.apache.sedona.common.S2Geography.Geography.class)
            org.apache.sedona.common.S2Geography.Geography geog) {
      return org.apache.sedona.common.geography.Functions.asEWKT(geog);
    }
  }

  public static class ST_AsText extends ScalarFunction {
    @DataTypeHint("String")
    public String eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.asWKT(geom);
    }

    @DataTypeHint("String")
    public String eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = Box2DTypeSerializer.class,
                bridgedTo = Box2D.class)
            Box2D box) {
      return org.apache.sedona.common.Functions.box2dAsText(box);
    }

    @DataTypeHint("String")
    public String eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = Box3DTypeSerializer.class,
                bridgedTo = Box3D.class)
            Box3D box) {
      return org.apache.sedona.common.Functions.box3dAsText(box);
    }

    @DataTypeHint("String")
    public String eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeographyTypeSerializer.class,
                bridgedTo = org.apache.sedona.common.S2Geography.Geography.class)
            org.apache.sedona.common.S2Geography.Geography geog) {
      return org.apache.sedona.common.geography.Functions.asText(geog);
    }
  }

  public static class ST_AsEWKB extends ScalarFunction {
    @DataTypeHint("Bytes")
    public byte[] eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.asEWKB(geom);
    }
  }

  public static class ST_AsHEXEWKB extends ScalarFunction {
    @DataTypeHint("String")
    public String eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("String") String endian) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.asHexEWKB(geom, endian);
    }

    @DataTypeHint("String")
    public String eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.asHexEWKB(geom);
    }
  }

  public static class ST_AsBinary extends ScalarFunction {
    @DataTypeHint("Bytes")
    public byte[] eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.asEWKB(geom);
    }
  }

  public static class ST_AsGeoJSON extends ScalarFunction {
    @DataTypeHint("String")
    public String eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.asGeoJson(geom);
    }

    @DataTypeHint("String")
    public String eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        String type) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.asGeoJson(geom, type);
    }
  }

  public static class ST_AsGML extends ScalarFunction {
    @DataTypeHint("String")
    public String eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.asGML(geom);
    }
  }

  public static class ST_AsKML extends ScalarFunction {
    @DataTypeHint("String")
    public String eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.asKML(geom);
    }
  }

  public static class ST_Force_2D extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.force2D(geom);
    }
  }

  public static class ST_Force2D extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.force2D(geom);
    }
  }

  public static class ST_IsEmpty extends ScalarFunction {
    @DataTypeHint("Boolean")
    public boolean eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.isEmpty(geom);
    }
  }

  public static class ST_X extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.x(geom);
    }

    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeographyTypeSerializer.class,
                bridgedTo = org.apache.sedona.common.S2Geography.Geography.class)
            org.apache.sedona.common.S2Geography.Geography geog) {
      return org.apache.sedona.common.geography.Functions.x(geog);
    }
  }

  public static class ST_Y extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.y(geom);
    }

    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeographyTypeSerializer.class,
                bridgedTo = org.apache.sedona.common.S2Geography.Geography.class)
            org.apache.sedona.common.S2Geography.Geography geog) {
      return org.apache.sedona.common.geography.Functions.y(geog);
    }
  }

  public static class ST_Z extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.z(geom);
    }
  }

  public static class ST_Zmflag extends ScalarFunction {
    @DataTypeHint("Integer")
    public Integer eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.zmFlag(geom);
    }
  }

  public static class ST_XMax extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.xMax(geom);
    }

    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = Box2DTypeSerializer.class,
                bridgedTo = Box2D.class)
            Box2D box) {
      return org.apache.sedona.common.Functions.xMax(box);
    }

    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = Box3DTypeSerializer.class,
                bridgedTo = Box3D.class)
            Box3D box) {
      return org.apache.sedona.common.Functions.xMax(box);
    }
  }

  public static class ST_XMin extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.xMin(geom);
    }

    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = Box2DTypeSerializer.class,
                bridgedTo = Box2D.class)
            Box2D box) {
      return org.apache.sedona.common.Functions.xMin(box);
    }

    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = Box3DTypeSerializer.class,
                bridgedTo = Box3D.class)
            Box3D box) {
      return org.apache.sedona.common.Functions.xMin(box);
    }
  }

  public static class ST_BuildArea extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.buildArea(geom);
    }
  }

  public static class ST_SetSRID extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        int srid) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.setSRID(geom, srid);
    }
  }

  public static class ST_SRID extends ScalarFunction {
    @DataTypeHint("Integer")
    public Integer eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.getSRID(geom);
    }
  }

  public static class ST_IsClosed extends ScalarFunction {
    // Flink has historically returned false for a NULL geometry (see testIsClosedForNull).
    @DataTypeHint("Boolean")
    public boolean eval(
        @PassNull
            @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.isClosed(geom);
    }
  }

  public static class ST_IsLineStringCCW extends ScalarFunction {
    @DataTypeHint("Boolean")
    public boolean eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.isLineStringCCW(geom);
    }
  }

  public static class ST_IsPolygonCW extends ScalarFunction {
    @DataTypeHint("Boolean")
    public Boolean eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      if (o == null) {
        return null;
      }
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.isPolygonCW(geom);
    }
  }

  public static class ST_IsRing extends ScalarFunction {
    @DataTypeHint("Boolean")
    public boolean eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.isRing(geom);
    }
  }

  public static class ST_IsSimple extends ScalarFunction {
    @DataTypeHint("Boolean")
    public boolean eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.isSimple(geom);
    }
  }

  public static class ST_IsValid extends ScalarFunction {
    @DataTypeHint("Boolean")
    public boolean eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.isValid(geom);
    }

    @DataTypeHint("Boolean")
    public Boolean eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Integer") Integer flag) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.isValid(geom, flag);
    }
  }

  public static class ST_Normalize extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = copyOf(o);
      return org.apache.sedona.common.Functions.normalize(geom);
    }
  }

  public static class ST_AddMeasure extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(value = "Double") Double measureStart,
        @DataTypeHint(value = "Double") Double measureEnd) {
      Geometry geom = (Geometry) o1;
      return org.apache.sedona.common.Functions.addMeasure(geom, measureStart, measureEnd);
    }
  }

  public static class ST_AddPoint extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o2) {
      Geometry linestring = (Geometry) o1;
      Geometry point = (Geometry) o2;
      return org.apache.sedona.common.Functions.addPoint(linestring, point);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o2,
        int position) {
      Geometry linestring = (Geometry) o1;
      Geometry point = (Geometry) o2;
      return org.apache.sedona.common.Functions.addPoint(linestring, point, position);
    }
  }

  public static class ST_RemovePoint extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.removePoint(geom);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        int offset) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.removePoint(geom, offset);
    }
  }

  public static class ST_RemoveRepeatedPoints extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = copyOf(o);
      return org.apache.sedona.common.Functions.removeRepeatedPoints(geom);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        double tolerance) {
      Geometry geom = copyOf(o);
      return org.apache.sedona.common.Functions.removeRepeatedPoints(geom, tolerance);
    }
  }

  public static class ST_SetPoint extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        int position,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o2) {
      Geometry linestring = (Geometry) o1;
      Geometry point = (Geometry) o2;
      return org.apache.sedona.common.Functions.setPoint(linestring, position, point);
    }
  }

  public static class ST_LineFromMultiPoint extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.lineFromMultiPoint(geom);
    }
  }

  public static class ST_LineSegments extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryArrayTypeSerializer.class,
        bridgedTo = Geometry[].class)
    public Geometry[] eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.lineSegments(geometry);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryArrayTypeSerializer.class,
        bridgedTo = Geometry[].class)
    public Geometry[] eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint(value = "Boolean") Boolean lenient) {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.lineSegments(geometry, lenient);
    }
  }

  public static class ST_LineMerge extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.lineMerge(geom);
    }
  }

  public static class ST_LineSubstring extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double startFraction,
        @DataTypeHint("Double") Double endFraction) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.lineSubString(geom, startFraction, endFraction);
    }
  }

  public static class ST_HasM extends ScalarFunction {
    @DataTypeHint("Boolean")
    public Boolean eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.hasM(geom);
    }
  }

  public static class ST_HasZ extends ScalarFunction {
    @DataTypeHint("Boolean")
    public Boolean eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.hasZ(geom);
    }
  }

  public static class ST_M extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.m(geom);
    }
  }

  public static class ST_MMin extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.mMin(geom);
    }
  }

  public static class ST_MMax extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.mMax(geom);
    }
  }

  public static class ST_MakeLine extends ScalarFunction {
    // Reflection cannot distinguish the Geometry and Geography RAW pair overloads. Explicit
    // inference also keeps ARRAY<Geometry> type-safe; ARRAY<Geography> is intentionally
    // unsupported.
    @Override
    public TypeInference getTypeInference(DataTypeFactory typeFactory) {
      DataType geometryType =
          DataTypes.RAW(Geometry.class, GeometryTypeSerializer.INSTANCE).nullable();
      DataType geographyType =
          DataTypes.RAW(Geography.class, GeographyTypeSerializer.INSTANCE).nullable();
      DataType geometryArrayType =
          DataTypes.ARRAY(geometryType).bridgedTo(Geometry[].class).nullable();

      InputTypeStrategy geometryPair =
          InputTypeStrategies.explicitSequence(geometryType, geometryType);
      InputTypeStrategy geographyPair =
          InputTypeStrategies.explicitSequence(geographyType, geographyType);
      InputTypeStrategy geometryArray = InputTypeStrategies.explicitSequence(geometryArrayType);
      Map<InputTypeStrategy, TypeStrategy> outputs = new LinkedHashMap<>();
      outputs.put(geometryPair, TypeStrategies.explicit(geometryType));
      outputs.put(geographyPair, TypeStrategies.explicit(geographyType));
      outputs.put(geometryArray, TypeStrategies.explicit(geometryType));

      return TypeInference.newBuilder()
          .inputTypeStrategy(InputTypeStrategies.or(geometryPair, geographyPair, geometryArray))
          .outputTypeStrategy(TypeStrategies.mapping(outputs))
          .build();
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o2) {
      Geometry geom1 = (Geometry) o1;
      Geometry geom2 = (Geometry) o2;
      return org.apache.sedona.common.Functions.makeLine(geom1, geom2);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeographyTypeSerializer.class,
        bridgedTo = Geography.class)
    public Geography eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeographyTypeSerializer.class,
                bridgedTo = Geography.class)
            Geography geog1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeographyTypeSerializer.class,
                bridgedTo = Geography.class)
            Geography geog2) {
      return org.apache.sedona.common.geography.Functions.makeLine(geog1, geog2);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(Geometry[] geoms) {
      return org.apache.sedona.common.Functions.makeLine(geoms);
    }
  }

  public static class ST_MakePolygon extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @PassNull @DataTypeHint(inputGroup = InputGroup.ANY) Object o2) {
      Geometry outerLinestring = (Geometry) o1;
      Geometry[] interiorLinestrings = (Geometry[]) o2;
      return org.apache.sedona.common.Functions.makePolygon(outerLinestring, interiorLinestrings);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry linestring = (Geometry) o;
      return org.apache.sedona.common.Functions.makePolygon(linestring, null);
    }
  }

  public static class ST_Points extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1) {
      Geometry geom = (Geometry) o1;
      return org.apache.sedona.common.Functions.points(geom);
    }
  }

  public static class ST_Polygon extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @PassNull @DataTypeHint("Integer") Integer srid) {
      Geometry linestring = (Geometry) o1;
      return org.apache.sedona.common.Functions.makepolygonWithSRID(linestring, srid);
    }
  }

  public static class ST_Polygonize extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1) {
      Geometry geom = (Geometry) o1;
      return org.apache.sedona.common.Functions.polygonize(geom);
    }
  }

  public static class ST_Project extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(value = "Double") Double distance,
        @DataTypeHint(value = "Double") Double azimuth,
        @DataTypeHint("Boolean") Boolean lenient) {
      Geometry point = (Geometry) o1;
      return org.apache.sedona.common.Functions.project(point, distance, azimuth, lenient);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(value = "Double") Double distance,
        @DataTypeHint(value = "Double") Double azimuth) {
      Geometry point = (Geometry) o1;
      return org.apache.sedona.common.Functions.project(point, distance, azimuth);
    }
  }

  public static class ST_MakeValid extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Boolean") Boolean keepCollapsed) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.makeValid(geom, keepCollapsed);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.makeValid(geom, false);
    }
  }

  public static class ST_MaxDistance extends ScalarFunction {
    @DataTypeHint(value = "Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object g1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object g2) {
      Geometry geom1 = (Geometry) g1;
      Geometry geom2 = (Geometry) g2;
      return org.apache.sedona.common.Functions.maxDistance(geom1, geom2);
    }
  }

  public static class ST_MinimumClearance extends ScalarFunction {
    @DataTypeHint(value = "Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.minimumClearance(geometry);
    }
  }

  public static class ST_MinimumClearanceLine extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.minimumClearanceLine(geometry);
    }
  }

  public static class ST_MinimumBoundingCircle extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Integer") Integer quadrantSegments) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.minimumBoundingCircle(geom, quadrantSegments);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.minimumBoundingCircle(
          geom, BufferParameters.DEFAULT_QUADRANT_SEGMENTS * 6);
    }
  }

  public static class ST_MinimumBoundingRadius extends ScalarFunction {
    // A bare @DataTypeHint(value = "RAW") return type relies on Flink to build a Kryo serializer
    // automatically; under Flink 2.2.1 that path throws a ValidationException during type
    // inference. Every other RAW hint in this file avoids that by providing an explicit
    // serializer, so this does the same instead of depending on Flink's auto-derivation.
    // NOTE: this changed the wire format from the old auto-derived Kryo serializer (Sedona 2.0.0)
    // — stateful Table/SQL jobs with this result in their state cannot restore from a checkpoint
    // or savepoint taken before this change. See release notes for Sedona 2.0.0.
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryDoublePairTypeSerializer.class,
        bridgedTo = Pair.class)
    public Pair<Geometry, Double> eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.minimumBoundingRadius(geom);
    }
  }

  public static class ST_Multi extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.createMultiGeometryFromOneElement(geom);
    }
  }

  public static class ST_StartPoint extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.startPoint(geom);
    }
  }

  public static class ST_StraightSkeleton extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.straightSkeleton(geom);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @PassNull @DataTypeHint("Integer") Integer maxVertices) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.straightSkeleton(geom, maxVertices);
    }
  }

  public static class ST_Split extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o2) {
      Geometry input = (Geometry) o1;
      Geometry blade = (Geometry) o2;
      return org.apache.sedona.common.Functions.split(input, blade);
    }
  }

  public static class ST_Snap extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o2,
        @DataTypeHint("Double") Double tolerance) {
      Geometry input = (Geometry) o1;
      Geometry reference = (Geometry) o2;
      return org.apache.sedona.common.Functions.snap(input, reference, tolerance);
    }
  }

  public static class ST_S2CellIDs extends ScalarFunction {
    @DataTypeHint(value = "ARRAY<BIGINT>")
    public Long[] eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("INT") Integer level) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.s2CellIDs(geom, level);
    }
  }

  public static class ST_S2ToGeom extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryArrayTypeSerializer.class,
        bridgedTo = Geometry[].class)
    public Geometry[] eval(@DataTypeHint(value = "ARRAY<BIGINT>") Long[] cellIds) {
      return org.apache.sedona.common.Functions.s2ToGeom(
          Arrays.stream(cellIds).mapToLong(Long::longValue).toArray());
    }
  }

  public static class ST_H3CellIDs extends ScalarFunction {
    @DataTypeHint(value = "ARRAY<BIGINT>")
    public Long[] eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("INT") Integer level,
        @DataTypeHint("Boolean") Boolean fullCover) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.h3CellIDs(geom, level, fullCover);
    }
  }

  public static class ST_H3CellDistance extends ScalarFunction {
    @DataTypeHint(value = "BIGINT")
    public Long eval(@DataTypeHint("BIGINT") Long cell1, @DataTypeHint("BIGINT") Long cell2) {
      return org.apache.sedona.common.Functions.h3CellDistance(cell1, cell2);
    }
  }

  public static class ST_HilbertDistance extends ScalarFunction {
    @DataTypeHint("BIGINT")
    public Long eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("DOUBLE") Double xmin,
        @DataTypeHint("DOUBLE") Double ymin,
        @DataTypeHint("DOUBLE") Double xmax,
        @DataTypeHint("DOUBLE") Double ymax,
        @DataTypeHint("INT") Integer level) {
      if (o == null
          || xmin == null
          || ymin == null
          || xmax == null
          || ymax == null
          || level == null) {
        return null;
      }
      Geometry geometry = (Geometry) o;
      return HilbertDistance.compute(geometry, xmin, ymin, xmax, ymax, level);
    }
  }

  public static class ST_H3KRing extends ScalarFunction {
    @DataTypeHint(value = "ARRAY<BIGINT>")
    public Long[] eval(
        @DataTypeHint("BIGINT") Long cell,
        @DataTypeHint("INTEGER") Integer k,
        @DataTypeHint("Boolean") Boolean exactRing) {
      return org.apache.sedona.common.Functions.h3KRing(cell, k, exactRing);
    }
  }

  public static class ST_H3ToPoint extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(@DataTypeHint("BIGINT") Long cell) {
      if (cell == null) {
        return null;
      }
      return org.apache.sedona.common.Functions.h3ToPoint(cell);
    }
  }

  public static class ST_H3ToGeom extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryArrayTypeSerializer.class,
        bridgedTo = Geometry[].class)
    public Geometry[] eval(@DataTypeHint(value = "ARRAY<BIGINT>") Long[] cells) {
      return org.apache.sedona.common.Functions.h3ToGeom(
          Arrays.stream(cells).mapToLong(Long::longValue).toArray());
    }
  }

  public static class ST_H3ToParent extends ScalarFunction {
    @DataTypeHint(value = "BIGINT")
    public Long eval(
        @DataTypeHint("BIGINT") Long cell, @DataTypeHint("INTEGER") Integer resolution) {
      if (cell == null || resolution == null) {
        return null;
      }
      return org.apache.sedona.common.Functions.h3ToParent(cell, resolution);
    }
  }

  public static class ST_H3ToChildren extends ScalarFunction {
    @DataTypeHint(value = "ARRAY<BIGINT>")
    public Long[] eval(
        @DataTypeHint("BIGINT") Long cell, @DataTypeHint("INTEGER") Integer resolution) {
      if (cell == null || resolution == null) {
        return null;
      }
      return org.apache.sedona.common.Functions.h3ToChildren(cell, resolution);
    }
  }

  public static class ST_H3Uncompact extends ScalarFunction {
    @DataTypeHint(value = "ARRAY<BIGINT>")
    public Long[] eval(
        @DataTypeHint("ARRAY<BIGINT>") Long[] cells, @DataTypeHint("INTEGER") Integer resolution) {
      if (cells == null || resolution == null) {
        return null;
      }
      return org.apache.sedona.common.Functions.h3Uncompact(
          Arrays.stream(cells).mapToLong(Long::longValue).toArray(), resolution);
    }
  }

  public static class ST_H3ToCenterChild extends ScalarFunction {
    @DataTypeHint(value = "BIGINT")
    public Long eval(
        @DataTypeHint("BIGINT") Long cell, @DataTypeHint("INTEGER") Integer resolution) {
      if (cell == null || resolution == null) {
        return null;
      }
      return org.apache.sedona.common.Functions.h3ToCenterChild(cell, resolution);
    }
  }

  public static class ST_H3Compact extends ScalarFunction {
    @DataTypeHint(value = "ARRAY<BIGINT>")
    public Long[] eval(@DataTypeHint("ARRAY<BIGINT>") Long[] cells) {
      if (cells == null) {
        return null;
      }
      return org.apache.sedona.common.Functions.h3Compact(
          Arrays.stream(cells).mapToLong(Long::longValue).toArray());
    }
  }

  // =========================================================================
  // Bing Tile functions
  // =========================================================================

  public static class ST_BingTile extends ScalarFunction {
    @DataTypeHint("STRING")
    public String eval(
        @DataTypeHint("INT") Integer tileX,
        @DataTypeHint("INT") Integer tileY,
        @DataTypeHint("INT") Integer zoomLevel) {
      return org.apache.sedona.common.Functions.bingTile(tileX, tileY, zoomLevel);
    }
  }

  public static class ST_BingTileAt extends ScalarFunction {
    @DataTypeHint("STRING")
    public String eval(
        @DataTypeHint("DOUBLE") Double longitude,
        @DataTypeHint("DOUBLE") Double latitude,
        @DataTypeHint("INT") Integer zoomLevel) {
      return org.apache.sedona.common.Functions.bingTileAt(longitude, latitude, zoomLevel);
    }
  }

  public static class ST_BingTilesAround extends ScalarFunction {
    @DataTypeHint("ARRAY<STRING>")
    public String[] eval(
        @DataTypeHint("DOUBLE") Double longitude,
        @DataTypeHint("DOUBLE") Double latitude,
        @DataTypeHint("INT") Integer zoomLevel) {
      return org.apache.sedona.common.Functions.bingTilesAround(longitude, latitude, zoomLevel);
    }
  }

  public static class ST_BingTileZoomLevel extends ScalarFunction {
    @DataTypeHint("INT")
    public Integer eval(@DataTypeHint("STRING") String quadKey) {
      return org.apache.sedona.common.Functions.bingTileZoomLevel(quadKey);
    }
  }

  public static class ST_BingTileX extends ScalarFunction {
    @DataTypeHint("INT")
    public Integer eval(@DataTypeHint("STRING") String quadKey) {
      return org.apache.sedona.common.Functions.bingTileX(quadKey);
    }
  }

  public static class ST_BingTileY extends ScalarFunction {
    @DataTypeHint("INT")
    public Integer eval(@DataTypeHint("STRING") String quadKey) {
      return org.apache.sedona.common.Functions.bingTileY(quadKey);
    }
  }

  public static class ST_BingTilePolygon extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(@DataTypeHint("STRING") String quadKey) {
      return org.apache.sedona.common.Functions.bingTilePolygon(quadKey);
    }
  }

  public static class ST_BingTileCellIDs extends ScalarFunction {
    @DataTypeHint("ARRAY<STRING>")
    public String[] eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("INT") Integer zoomLevel) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.bingTileCellIDs(geom, zoomLevel);
    }
  }

  public static class ST_BingTileToGeom extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryArrayTypeSerializer.class,
        bridgedTo = Geometry[].class)
    public Geometry[] eval(@DataTypeHint("ARRAY<STRING>") String[] quadKeys) {
      return org.apache.sedona.common.Functions.bingTileToGeom(quadKeys);
    }
  }

  public static class ST_Simplify extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double distanceTolerance) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.simplify(geom, distanceTolerance);
    }
  }

  public static class ST_SimplifyPreserveTopology extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double distanceTolerance) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.simplifyPreserveTopology(geom, distanceTolerance);
    }
  }

  public static class ST_SimplifyVW extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double distanceTolerance) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.simplifyVW(geom, distanceTolerance);
    }
  }

  public static class ST_SimplifyPolygonHull extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double vertexFactor,
        @DataTypeHint("Boolean") Boolean isOuter) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.simplifyPolygonHull(geom, vertexFactor, isOuter);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double vertexFactor) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.simplifyPolygonHull(geom, vertexFactor);
    }
  }

  public static class ST_Subdivide extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryArrayTypeSerializer.class,
        bridgedTo = Geometry[].class)
    public Geometry[] eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("INT") Integer maxVertices) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.subDivide(geom, maxVertices);
    }
  }

  public static class ST_Segmentize extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double maxSegmentLength) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.segmentize(geom, maxSegmentLength);
    }
  }

  public static class ST_SymDifference extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o2) {
      Geometry geom1 = (Geometry) o1;
      Geometry geom2 = (Geometry) o2;
      return org.apache.sedona.common.Functions.symDifference(geom1, geom2);
    }
  }

  public static class ST_SharedPaths extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o2) {
      Geometry geom1 = (Geometry) o1;
      Geometry geom2 = (Geometry) o2;
      return org.apache.sedona.common.Functions.sharedPaths(geom1, geom2);
    }
  }

  public static class ST_GeometricMedian extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o)
        throws Exception {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.geometricMedian(geometry);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double tolerance)
        throws Exception {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.geometricMedian(geometry, tolerance);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double tolerance,
        int maxIter)
        throws Exception {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.geometricMedian(geometry, tolerance, maxIter);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double tolerance,
        int maxIter,
        @DataTypeHint("Boolean") Boolean failIfNotConverged)
        throws Exception {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.geometricMedian(
          geometry, tolerance, maxIter, failIfNotConverged);
    }
  }

  public static class ST_FrechetDistance extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object g1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object g2) {
      Geometry geom1 = (Geometry) g1;
      Geometry geom2 = (Geometry) g2;
      return org.apache.sedona.common.Functions.frechetDistance(geom1, geom2);
    }
  }

  public static class ST_NumPoints extends ScalarFunction {
    @DataTypeHint(value = "Integer")
    public int eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o)
        throws Exception {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.numPoints(geometry);
    }
  }

  public static class ST_Force3D extends ScalarFunction {

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double zValue) {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.force3D(geometry, zValue);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.force3D(geometry);
    }
  }

  public static class ST_Force3DM extends ScalarFunction {

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double zValue) {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.force3DM(geometry, zValue);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.force3DM(geometry);
    }
  }

  public static class ST_Force3DZ extends ScalarFunction {

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double zValue) {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.force3D(geometry, zValue);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.force3D(geometry);
    }
  }

  public static class ST_Force4D extends ScalarFunction {

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double zValue,
        @DataTypeHint("Double") Double mValue) {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.force4D(geometry, zValue, mValue);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.force4D(geometry);
    }
  }

  public static class ST_ForceCollection extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.forceCollection(geometry);
    }
  }

  public static class ST_ForcePolygonCW extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.forcePolygonCW(geometry);
    }
  }

  public static class ST_ForceRHR extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.forcePolygonCW(geometry);
    }
  }

  public static class ST_GeneratePoints extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint(value = "Integer") Integer numPoints) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.generatePoints(geom, numPoints);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint(value = "Integer") Integer numPoints,
        @DataTypeHint(value = "BIGINT") Long seed) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.generatePoints(geom, numPoints, seed);
    }
  }

  public static class ST_NRings extends ScalarFunction {
    @DataTypeHint(value = "Integer")
    public int eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o)
        throws Exception {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.nRings(geom);
    }
  }

  public static class ST_ForcePolygonCCW extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.forcePolygonCCW(geometry);
    }
  }

  public static class ST_IsPolygonCCW extends ScalarFunction {
    @DataTypeHint("Boolean")
    public Boolean eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      if (o == null) {
        return null;
      }
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.isPolygonCCW(geom);
    }
  }

  public static class ST_Translate extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double deltaX,
        @DataTypeHint("Double") Double deltaY) {
      Geometry geometry = copyOf(o);
      return org.apache.sedona.common.Functions.translate(geometry, deltaX, deltaY);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double deltaX,
        @DataTypeHint("Double") Double deltaY,
        @DataTypeHint("Double") Double deltaZ) {
      Geometry geometry = copyOf(o);
      return org.apache.sedona.common.Functions.translate(geometry, deltaX, deltaY, deltaZ);
    }
  }

  public static class ST_TriangulatePolygon extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.triangulatePolygon(geometry);
    }
  }

  public static class ST_UnaryUnion extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.unaryUnion(geometry);
    }
  }

  public static class ST_Union extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o2) {
      Geometry a = (Geometry) o1;
      Geometry b = (Geometry) o2;
      return org.apache.sedona.common.Functions.union(a, b);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(@DataTypeHint(inputGroup = InputGroup.ANY) Object o) {
      Geometry[] geoms = (Geometry[]) o;
      return org.apache.sedona.common.Functions.union(geoms);
    }
  }

  public static class ST_VoronoiPolygons extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double tolerance,
        @PassNull
            @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object extend) {
      Geometry geom = (Geometry) o;
      Geometry extendTo = (Geometry) extend;
      return org.apache.sedona.common.Functions.voronoiPolygons(geom, tolerance, extendTo);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double tolerance) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.voronoiPolygons(geom, tolerance, null);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.voronoiPolygons(geom, 0, null);
    }
  }

  public static class ST_Affine extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double a,
        @DataTypeHint("Double") Double b,
        @DataTypeHint("Double") Double c,
        @DataTypeHint("Double") Double d,
        @DataTypeHint("Double") Double e,
        @DataTypeHint("Double") Double f,
        @DataTypeHint("Double") Double g,
        @DataTypeHint("Double") Double h,
        @DataTypeHint("Double") Double i,
        @DataTypeHint("Double") Double xOff,
        @DataTypeHint("Double") Double yOff,
        @DataTypeHint("Double") Double zOff) {
      Geometry geometry = copyOf(o);
      return org.apache.sedona.common.Functions.affine(
          geometry, a, b, c, d, e, f, g, h, i, xOff, yOff, zOff);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Double") Double a,
        @DataTypeHint("Double") Double b,
        @DataTypeHint("Double") Double d,
        @DataTypeHint("Double") Double e,
        @DataTypeHint("Double") Double xOff,
        @DataTypeHint("Double") Double yOff) {
      Geometry geometry = copyOf(o);
      return org.apache.sedona.common.Functions.affine(geometry, a, b, d, e, xOff, yOff);
    }
  }

  public static class ST_BoundingDiagonal extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.boundingDiagonal(geometry);
    }
  }

  public static class ST_HausdorffDistance extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object g1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object g2,
        @DataTypeHint("Double") Double densityFrac)
        throws Exception {
      Geometry geom1 = (Geometry) g1;
      Geometry geom2 = (Geometry) g2;
      return org.apache.sedona.common.Functions.hausdorffDistance(geom1, geom2, densityFrac);
    }

    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object g1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object g2)
        throws Exception {
      Geometry geom1 = (Geometry) g1;
      Geometry geom2 = (Geometry) g2;
      return org.apache.sedona.common.Functions.hausdorffDistance(geom1, geom2);
    }
  }

  public static class ST_CoordDim extends ScalarFunction {
    @DataTypeHint("Integer")
    public Integer eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.nDims(geom);
    }
  }

  public static class ST_IsCollection extends ScalarFunction {
    @DataTypeHint("Boolean")
    public boolean eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.isCollection(geom);
    }
  }

  public static class ST_Angle extends ScalarFunction {

    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object p1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object p2,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object p3,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object p4) {
      Geometry point1 = (Geometry) p1;
      Geometry point2 = (Geometry) p2;
      Geometry point3 = (Geometry) p3;
      Geometry point4 = (Geometry) p4;

      return org.apache.sedona.common.Functions.angle(point1, point2, point3, point4);
    }

    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object p1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object p2,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object p3) {
      Geometry point1 = (Geometry) p1;
      Geometry point2 = (Geometry) p2;
      Geometry point3 = (Geometry) p3;

      return org.apache.sedona.common.Functions.angle(point1, point2, point3);
    }

    @DataTypeHint("Double")
    public Double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object line1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object line2) {
      Geometry lineString1 = (Geometry) line1;
      Geometry lineString2 = (Geometry) line2;

      return org.apache.sedona.common.Functions.angle(lineString1, lineString2);
    }
  }

  public static class ST_Degrees extends ScalarFunction {
    @DataTypeHint("Double")
    public Double eval(@DataTypeHint("Double") Double angleInRadian) {
      return org.apache.sedona.common.Functions.degrees(angleInRadian);
    }
  }

  public static class ST_DelaunayTriangles extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint(value = "Double") Double tolerance,
        @DataTypeHint(value = "Integer") Integer flag) {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.delaunayTriangle(geometry, tolerance, flag);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint(value = "Double") Double tolerance) {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.delaunayTriangle(geometry, tolerance);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.delaunayTriangle(geometry);
    }
  }

  public static class ST_IsValidTrajectory extends ScalarFunction {
    @DataTypeHint("Boolean")
    public Boolean eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.isValidTrajectory(geometry);
    }
  }

  public static class ST_IsValidReason extends ScalarFunction {
    @DataTypeHint("String")
    public String eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.isValidReason(geom);
    }

    @DataTypeHint("String")
    public String eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint("Integer") Integer flag) {
      Geometry geom = (Geometry) o;
      return org.apache.sedona.common.Functions.isValidReason(geom, flag);
    }
  }

  public static class ST_Scale extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint(value = "Double") Double scaleX,
        @DataTypeHint(value = "Double") Double scaleY) {
      Geometry geometry = (Geometry) o;
      return org.apache.sedona.common.Functions.scale(geometry, scaleX, scaleY);
    }
  }

  public static class ST_ScaleGeom extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o2,
        @PassNull
            @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o3) {
      Geometry geometry = (Geometry) o1;
      Geometry factor = (Geometry) o2;
      Geometry origin = (Geometry) o3;
      return org.apache.sedona.common.Functions.scaleGeom(geometry, factor, origin);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o2) {
      Geometry geometry = (Geometry) o1;
      Geometry factor = (Geometry) o2;
      return org.apache.sedona.common.Functions.scaleGeom(geometry, factor);
    }
  }

  public static class ST_RotateX extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint(value = "Double") Double angle) {
      Geometry geom = copyOf(o);
      return org.apache.sedona.common.Functions.rotateX(geom, angle);
    }
  }

  public static class ST_RotateY extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o,
        @DataTypeHint(value = "Double") Double angle) {
      Geometry geom = copyOf(o);
      return org.apache.sedona.common.Functions.rotateY(geom, angle);
    }
  }

  public static class ST_Rotate extends ScalarFunction {
    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(value = "Double") Double angle) {
      Geometry geom1 = (Geometry) o1;
      return org.apache.sedona.common.Functions.rotate(geom1, angle);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(value = "Double") Double angle,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o2) {
      Geometry geom1 = (Geometry) o1;
      Geometry geom2 = (Geometry) o2;
      return org.apache.sedona.common.Functions.rotate(geom1, angle, geom2);
    }

    @DataTypeHint(
        value = "RAW",
        rawSerializer = GeometryTypeSerializer.class,
        bridgedTo = Geometry.class)
    public Geometry eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(value = "Double") Double angle,
        @DataTypeHint(value = "Double") Double originX,
        @DataTypeHint(value = "Double") Double originY) {
      Geometry geom1 = (Geometry) o1;
      return org.apache.sedona.common.Functions.rotate(geom1, angle, originX, originY);
    }
  }

  public static class ST_InterpolatePoint extends ScalarFunction {
    @DataTypeHint("Double")
    public double eval(
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o1,
        @DataTypeHint(
                value = "RAW",
                rawSerializer = GeometryTypeSerializer.class,
                bridgedTo = Geometry.class)
            Object o2) {
      Geometry geom1 = (Geometry) o1;
      Geometry geom2 = (Geometry) o2;
      return org.apache.sedona.common.Functions.interpolatePoint(geom1, geom2);
    }
  }
}
