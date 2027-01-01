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
package org.apache.sedona.common.raster;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import javax.measure.IncommensurableException;
import javax.measure.Unit;
import org.datasyslab.proj4sedona.parser.WktParser;
import org.geotools.api.referencing.IdentifiedObject;
import org.geotools.api.referencing.ReferenceIdentifier;
import org.geotools.api.referencing.cs.AxisDirection;
import org.geotools.api.referencing.cs.CoordinateSystem;
import org.geotools.api.referencing.cs.CoordinateSystemAxis;
import org.geotools.referencing.crs.DefaultEngineeringCRS;
import si.uom.SI;

/**
 * Writes a local CRS, which GeoTools holds as {@code LOCAL_CS[...]}, as an engineering CRS in
 * PROJJSON and WKT2, and reads it back. proj4sedona has no engineering CRS: it takes the WKT1 text
 * of one for a longitude and latitude CRS, and it does not parse the other two formats.
 */
final class LocalCrsFormats {
  private LocalCrsFormats() {}

  private static final String METRE = "metre";

  /** The direction that both formats use where GeoTools has {@link AxisDirection#OTHER}. */
  private static final String UNSPECIFIED = "unspecified";

  static String toProjJson(DefaultEngineeringCRS crs) {
    List<Map<String, Object>> axes = new ArrayList<>();
    CoordinateSystem cs = crs.getCoordinateSystem();
    for (int i = 0; i < cs.getDimension(); i++) {
      CoordinateSystemAxis axis = cs.getAxis(i);
      Map<String, Object> unit = new LinkedHashMap<>();
      unit.put("name", unitName(axis.getUnit()));
      unit.put("type", "LinearUnit");
      unit.put("conversion_factor", metresPerUnit(axis.getUnit()));

      Map<String, Object> axisJson = new LinkedHashMap<>();
      axisJson.put("name", axis.getName().getCode());
      axisJson.put("abbreviation", axis.getAbbreviation());
      axisJson.put("direction", directionName(axis.getDirection()));
      axisJson.put("unit", unit);
      axes.add(axisJson);
    }
    Map<String, Object> csJson = new LinkedHashMap<>();
    csJson.put("subtype", "Cartesian");
    csJson.put("axis", axes);

    Map<String, Object> datum = new LinkedHashMap<>();
    datum.put("type", "EngineeringDatum");
    datum.put("name", crs.getDatum().getName().getCode());
    putId(datum, crs.getDatum());

    Map<String, Object> json = new LinkedHashMap<>();
    json.put("type", "EngineeringCRS");
    json.put("name", crs.getName().getCode());
    json.put("datum", datum);
    json.put("coordinate_system", csJson);
    putId(json, crs);
    return new GsonBuilder().setPrettyPrinting().disableHtmlEscaping().create().toJson(json);
  }

  static String toWkt2(DefaultEngineeringCRS crs) {
    CoordinateSystem cs = crs.getCoordinateSystem();
    StringBuilder wkt = new StringBuilder("ENGCRS[").append(quote(crs.getName().getCode()));
    wkt.append(",EDATUM[").append(quote(crs.getDatum().getName().getCode()));
    appendId(wkt, crs.getDatum());
    wkt.append("],CS[Cartesian,").append(cs.getDimension()).append(']');
    for (int i = 0; i < cs.getDimension(); i++) {
      CoordinateSystemAxis axis = cs.getAxis(i);
      wkt.append(",AXIS[").append(quote(axis.getName().getCode()));
      wkt.append(',').append(directionName(axis.getDirection()));
      wkt.append(",ORDER[").append(i + 1).append(']');
      wkt.append(",LENGTHUNIT[").append(quote(unitName(axis.getUnit())));
      wkt.append(',').append(metresPerUnit(axis.getUnit())).append("]]");
    }
    appendId(wkt, crs);
    return wkt.append(']').toString();
  }

  /**
   * Converts an engineering CRS in PROJJSON or WKT2 to WKT1, which GeoTools parses.
   *
   * @param crsString a CRS definition in any format
   * @return the {@code LOCAL_CS[...]} text, or null if the definition is not an engineering CRS
   * @throws IllegalArgumentException if it is an engineering CRS that {@code LOCAL_CS} cannot hold
   */
  static String toWkt1(String crsString) {
    String text = crsString.trim();
    if (text.startsWith("{")) {
      Map<?, ?> json;
      try {
        json = new Gson().fromJson(text, Map.class);
      } catch (JsonParseException e) {
        return null;
      }
      return "EngineeringCRS".equals(json.get("type")) ? projJsonToWkt1(json) : null;
    }
    String keyword = text.split("[\\[(\\s]", 2)[0];
    if (isKeyword(keyword, "ENGCRS", "ENGINEERINGCRS")) {
      return wkt2ToWkt1(WktParser.parseToAst(text));
    }
    return null;
  }

  private static String projJsonToWkt1(Map<?, ?> json) {
    Map<?, ?> datum = asObject(json.get("datum"), "datum");
    Object axisList = asObject(json.get("coordinate_system"), "coordinate_system").get("axis");
    if (!(axisList instanceof List)) {
      throw unsupported("it has no axis");
    }
    Wkt1Axes axes = new Wkt1Axes();
    for (Object element : (List<?>) axisList) {
      Map<?, ?> axis = asObject(element, "axis");
      Object unit = axis.get("unit");
      if (unit instanceof Map) {
        Map<?, ?> unitJson = (Map<?, ?>) unit;
        if (!"LinearUnit".equals(unitJson.get("type"))) {
          throw unsupported("the unit of an axis is not a length");
        }
        axes.add(
            axis.get("name"),
            axis.get("direction"),
            unitJson.get("name"),
            unitJson.get("conversion_factor"));
      } else if (METRE.equals(unit)) {
        axes.add(axis.get("name"), axis.get("direction"), METRE, 1.0);
      } else {
        throw unsupported("the unit of an axis is not a length");
      }
    }
    return localCs(
        json.get("name"),
        authorityOf(json.get("id")),
        datum.get("name"),
        authorityOf(datum.get("id")),
        axes);
  }

  private static String authorityOf(Object id) {
    if (!(id instanceof Map)) {
      return "";
    }
    return authority(((Map<?, ?>) id).get("authority"), ((Map<?, ?>) id).get("code"));
  }

  private static String wkt2ToWkt1(List<?> crs) {
    List<?> datum = child(crs, "EDATUM", "ENGINEERINGDATUM");
    if (datum == null) {
      throw unsupported("it has no engineering datum");
    }
    // The unit is given for each axis, or once for all of them after the last one.
    List<?> commonUnit = child(crs, "LENGTHUNIT", "UNIT");
    Wkt1Axes axes = new Wkt1Axes();
    for (Object element : crs) {
      if (element instanceof List && isKeyword(((List<?>) element).get(0), "AXIS")) {
        List<?> axis = (List<?>) element;
        List<?> axisUnit = child(axis, "LENGTHUNIT", "UNIT");
        List<?> unit = axisUnit != null ? axisUnit : commonUnit;
        if (unit == null) {
          throw unsupported("the unit of an axis is not a length");
        }
        axes.add(item(axis, 1), item(axis, 2), item(unit, 1), item(unit, 2));
      }
    }
    return localCs(item(crs, 1), authorityOf(crs), item(datum, 1), authorityOf(datum), axes);
  }

  private static String authorityOf(List<?> element) {
    List<?> id = child(element, "ID");
    return id == null ? "" : authority(item(id, 1), item(id, 2));
  }

  private static String localCs(
      Object name, String authority, Object datumName, String datumAuthority, Wkt1Axes axes) {
    // GeoTools reads the type of a local datum and does not keep it: it writes 0 for each.
    return String.format(
        "LOCAL_CS[%s, LOCAL_DATUM[%s, 0%s], %s%s]",
        quote(name), quote(datumName), datumAuthority, axes.toWkt1(), authority);
  }

  /** The unit and the axes of a {@code LOCAL_CS}, which has one unit for all its axes. */
  private static final class Wkt1Axes {
    private String unit;
    private double factor;
    private final StringBuilder axes = new StringBuilder();

    void add(Object name, Object direction, Object unitName, Object unitFactor) {
      if (!(unitFactor instanceof Double)) {
        throw unsupported("the unit of an axis has no conversion factor");
      }
      if (unit == null) {
        factor = (Double) unitFactor;
        unit = "UNIT[" + quote(unitName) + ", " + factor + "]";
      } else if (factor != (Double) unitFactor) {
        throw unsupported("its axes have different units");
      }
      axes.append(", AXIS[").append(quote(name)).append(", ");
      axes.append(parseDirection(direction).name()).append(']');
    }

    String toWkt1() {
      if (unit == null) {
        throw unsupported("it has no axis");
      }
      return unit + axes;
    }
  }

  private static String directionName(AxisDirection direction) {
    return AxisDirection.OTHER.equals(direction) ? UNSPECIFIED : direction.identifier();
  }

  private static AxisDirection parseDirection(Object name) {
    if (name instanceof String) {
      for (AxisDirection direction : AxisDirection.values()) {
        if (directionName(direction).equalsIgnoreCase((String) name)) {
          return direction;
        }
      }
    }
    throw unsupported("the direction of an axis is " + name);
  }

  private static String unitName(Unit<?> unit) {
    return SI.METRE.equals(unit) ? METRE : unit.toString();
  }

  private static double metresPerUnit(Unit<?> unit) {
    try {
      return unit.getConverterToAny(SI.METRE).convert(1.0);
    } catch (IncommensurableException e) {
      throw new IllegalArgumentException(
          "Cannot write a local CRS with an axis in " + unit + ", which is not a length", e);
    }
  }

  private static void putId(Map<String, Object> json, IdentifiedObject object) {
    ReferenceIdentifier identifier = identifierOf(object);
    if (identifier != null) {
      Map<String, Object> id = new LinkedHashMap<>();
      id.put("authority", identifier.getCodeSpace());
      id.put("code", identifier.getCode());
      json.put("id", id);
    }
  }

  private static void appendId(StringBuilder wkt, IdentifiedObject object) {
    ReferenceIdentifier identifier = identifierOf(object);
    if (identifier != null) {
      wkt.append(",ID[").append(quote(identifier.getCodeSpace()));
      wkt.append(',').append(quote(identifier.getCode())).append(']');
    }
  }

  private static ReferenceIdentifier identifierOf(IdentifiedObject object) {
    for (ReferenceIdentifier identifier : object.getIdentifiers()) {
      if (identifier.getCodeSpace() != null) {
        return identifier;
      }
    }
    return null;
  }

  /** The code is a string in what is written here, and may be a number in what others write. */
  private static String authority(Object authority, Object code) {
    Object text = code instanceof Double ? String.format(Locale.ROOT, "%.0f", (Double) code) : code;
    return ", AUTHORITY[" + quote(authority) + ", " + quote(text) + "]";
  }

  private static String quote(Object text) {
    if (!(text instanceof String)) {
      throw unsupported("a name is missing");
    }
    return '"' + ((String) text).replace("\"", "\"\"") + '"';
  }

  private static Map<?, ?> asObject(Object json, String name) {
    if (!(json instanceof Map)) {
      throw unsupported("it has no " + name);
    }
    return (Map<?, ?>) json;
  }

  private static List<?> child(List<?> element, String... keywords) {
    for (Object item : element) {
      if (item instanceof List && isKeyword(((List<?>) item).get(0), keywords)) {
        return (List<?>) item;
      }
    }
    return null;
  }

  private static Object item(List<?> element, int index) {
    return index < element.size() ? element.get(index) : null;
  }

  private static boolean isKeyword(Object text, String... keywords) {
    for (String keyword : keywords) {
      if (text instanceof String && keyword.equals(((String) text).toUpperCase(Locale.ROOT))) {
        return true;
      }
    }
    return false;
  }

  private static IllegalArgumentException unsupported(String reason) {
    return new IllegalArgumentException("Cannot read the engineering CRS: " + reason);
  }
}
