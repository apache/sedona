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
package org.apache.sedona.snowflake.snowsql.udtfs;

import static org.junit.Assert.assertEquals;

import java.util.List;
import java.util.stream.Collectors;
import org.apache.sedona.common.Constructors;
import org.apache.sedona.snowflake.snowsql.GeometrySerde;
import org.junit.Test;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.io.ParseException;

public class ST_Envelope_AggTest {

  private static byte[] geom(String wkt, int srid) throws ParseException {
    return GeometrySerde.serialize(Constructors.geomFromWKT(wkt, srid));
  }

  private static Geometry agg(byte[]... geoms) throws ParseException {
    ST_Envelope_Agg agg = new ST_Envelope_Agg();
    for (byte[] g : geoms) agg.process(g);
    List<ST_Envelope_Agg.OutputRow> rows = agg.endPartition().collect(Collectors.toList());
    assertEquals(1, rows.size());
    return GeometrySerde.deserialize(rows.get(0).envelope);
  }

  private static Geometry aggr(byte[]... geoms) throws ParseException {
    ST_Envelope_Aggr agg = new ST_Envelope_Aggr();
    for (byte[] g : geoms) agg.process(g);
    List<ST_Envelope_Aggr.OutputRow> rows = agg.endPartition().collect(Collectors.toList());
    assertEquals(1, rows.size());
    return GeometrySerde.deserialize(rows.get(0).envelope);
  }

  @Test
  public void envelopeKeepsTheInputsSrid() throws ParseException {
    byte[] a = geom("POINT (1 2)", 4326);
    byte[] b = geom("POINT (3 4)", 4326);
    assertEquals(4326, agg(a, b).getSRID());
    assertEquals(4326, aggr(a, b).getSRID());
    assertEquals("POLYGON ((1 2, 1 4, 3 4, 3 2, 1 2))", agg(a, b).toText());
  }

  @Test
  public void envelopeOfDifferentSridsHasNone() throws ParseException {
    byte[] a = geom("POINT (1 2)", 4326);
    byte[] b = geom("POINT (3 4)", 3857);
    assertEquals(0, agg(a, b).getSRID());
    assertEquals(0, aggr(a, b).getSRID());
  }
}
