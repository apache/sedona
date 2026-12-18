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
    private boolean atRoot = true;
    // the srsName of a MultiGeometry at the root; JTS reads it for every geometry but this one
    private Integer collectionSrid = null;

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
      if (atRoot && name.equalsIgnoreCase(GMLConstants.GML_MULTI_GEOMETRY)) {
        collectionSrid = srid(attributes);
      }
      atRoot = false;
      super.startElement(uri, name, qName, attributes);
    }

    @Override
    public Geometry getGeometry() {
      Geometry geometry = super.getGeometry();
      if (collectionSrid != null) {
        geometry.setSRID(collectionSrid);
      }
      return geometry;
    }

    /** The SRID an srsName such as {@code EPSG:4326} ends with, or null. */
    private static Integer srid(Attributes attributes) {
      String srsName = attributes.getValue(GMLConstants.GML_ATTR_SRSNAME);
      if (srsName != null) {
        Matcher digits = TRAILING_DIGITS.matcher(srsName.trim());
        if (digits.find()) {
          try {
            return Integer.parseInt(digits.group(1));
          } catch (NumberFormatException e) {
            // too long for an SRID
          }
        }
      }
      return null;
    }
  }
}
