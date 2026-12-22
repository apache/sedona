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
package org.apache.sedona.common.utils;

import java.io.IOException;
import java.io.StringReader;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.xml.parsers.ParserConfigurationException;
import javax.xml.parsers.SAXParserFactory;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.io.gml2.GMLConstants;
import org.locationtech.jts.io.gml2.GMLHandler;
import org.locationtech.jts.io.gml2.GeometryStrategies;
import org.xml.sax.Attributes;
import org.xml.sax.InputSource;
import org.xml.sax.SAXException;

/**
 * Reads a GML 2 geometry the way JTS's GMLReader does, and also a {@code MultiGeometry}. JTS has no
 * parse strategy for that element's {@code geometryMember} and fails on it with a
 * NullPointerException, as it does on any element it does not know.
 *
 * <p>The geometry takes the SRID that its srsName attributes name, on whichever element they are.
 * Sedona keeps one SRID for a geometry and its members, so attributes that name different SRIDs are
 * rejected.
 */
public class GMLGeometryReader {

  private static final Pattern TRAILING_DIGITS = Pattern.compile("(\\d+)$");

  private GMLGeometryReader() {}

  public static Geometry read(String gml, GeometryFactory factory)
      throws IOException, ParserConfigurationException, SAXException {
    SAXParserFactory parserFactory = SAXParserFactory.newInstance();
    parserFactory.setNamespaceAware(false);
    parserFactory.setValidating(false);
    Handler handler = new Handler(factory);
    parserFactory.newSAXParser().parse(new InputSource(new StringReader(gml)), handler);
    return handler.getGeometry();
  }

  private static class Handler extends GMLHandler {
    // the SRID named by the srsName attributes read so far
    private Integer srid = null;

    Handler(GeometryFactory factory) {
      super(factory, null);
    }

    @Override
    public void startElement(String uri, String localName, String qName, Attributes attributes)
        throws SAXException {
      String name = qName.substring(qName.indexOf(':') + 1);
      if (name.equalsIgnoreCase(GMLConstants.GML_GEOMETRY_MEMBER)) {
        // JTS's member strategies all hand on the one geometry they hold
        name = GMLConstants.GML_POINT_MEMBER;
      } else if (GeometryStrategies.findStrategy(uri, name) == null) {
        throw new SAXException("Unsupported GML element: " + qName);
      }
      Integer named = srid(attributes);
      if (named != null) {
        if (srid != null && !srid.equals(named)) {
          throw new SAXException("GML geometry has mixed SRIDs: " + srid + " and " + named);
        }
        srid = named;
      }
      super.startElement(uri, name, qName, attributes);
    }

    @Override
    public Geometry getGeometry() {
      Geometry geometry = super.getGeometry();
      if (srid != null) {
        // JTS sets it on the element that names it only, and never on a MultiGeometry
        geometry.setSRID(srid);
      }
      return geometry;
    }

    /** The SRID an srsName names, read as JTS reads it: a number, or the digits it ends with. */
    private static Integer srid(Attributes attributes) {
      String srsName = attributes.getValue(GMLConstants.GML_ATTR_SRSNAME);
      if (srsName == null) {
        return null;
      }
      srsName = srsName.trim();
      try {
        return Integer.parseInt(srsName);
      } catch (NumberFormatException e) {
        Matcher digits = TRAILING_DIGITS.matcher(srsName);
        if (digits.find()) {
          try {
            return Integer.parseInt(digits.group(1));
          } catch (NumberFormatException tooLong) {
            // not an SRID
          }
        }
      }
      return null;
    }
  }
}
