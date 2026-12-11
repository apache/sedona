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
package org.apache.sedona.common.raster.serde;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.zip.DeflaterOutputStream;
import org.geotools.api.referencing.FactoryException;
import org.geotools.api.referencing.crs.CoordinateReferenceSystem;
import org.geotools.referencing.CRS;
import org.geotools.referencing.crs.DefaultEngineeringCRS;
import org.junit.Assert;
import org.junit.Test;

public class CRSSerializerTest {
  @Test
  public void testCRSSerializer() throws FactoryException {
    CoordinateReferenceSystem crs = CRS.decode("EPSG:32607");
    byte[] serializedCRS = CRSSerializer.serialize(crs);
    CoordinateReferenceSystem deserializedCRS = CRSSerializer.deserialize(serializedCRS);
    Assert.assertTrue(CRS.equalsIgnoreMetadata(crs, deserializedCRS));
  }

  @Test
  public void testCRSSerializerWithoutCache() throws FactoryException {
    CoordinateReferenceSystem crs = CRS.decode("EPSG:32607");
    byte[] serializedCRS = CRSSerializer.serialize(crs);
    CRSSerializer.invalidateCache();
    CoordinateReferenceSystem deserializedCRS = CRSSerializer.deserialize(serializedCRS);
    Assert.assertTrue(CRS.equalsIgnoreMetadata(crs, deserializedCRS));
  }

  /** A CRS as the serializer stores it: its WKT, deflated. */
  private static byte[] stored(String wkt) throws IOException {
    try (ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DeflaterOutputStream deflater = new DeflaterOutputStream(bytes)) {
      deflater.write(wkt.getBytes(StandardCharsets.UTF_8));
      deflater.finish();
      return bytes.toByteArray();
    }
  }

  @Test
  public void testNoCRSIsReadAsNoCRSWhereItWasNotWritten() {
    // A raster without a CRS carries GeoTools' wildcard CRS. It is written as WKT, and GeoTools
    // reads that WKT as a CRS without the wildcard flag. The JVM that wrote it keeps the object
    // it wrote, so only a JVM that did not write it reads the WKT: an empty cache is that JVM.
    byte[] written = CRSSerializer.serialize(DefaultEngineeringCRS.GENERIC_2D);
    Assert.assertSame(DefaultEngineeringCRS.GENERIC_2D, CRSSerializer.deserialize(written));
    CRSSerializer.invalidateCache();
    Assert.assertSame(DefaultEngineeringCRS.GENERIC_2D, CRSSerializer.deserialize(written));
    // and it is written as it was
    Assert.assertArrayEquals(written, CRSSerializer.serialize(CRSSerializer.deserialize(written)));
  }

  @Test
  public void testTheStoredFormOfNoCRS() throws IOException {
    // What a raster without a CRS holds where it was stored, whichever JVM stored it
    CRSSerializer.invalidateCache();
    CoordinateReferenceSystem read =
        CRSSerializer.deserialize(
            stored(
                "LOCAL_CS[\"Generic cartesian 2D\", LOCAL_DATUM[\"Unknown\", 0], "
                    + "UNIT[\"m\", 1.0], AXIS[\"x\", EAST], AXIS[\"y\", NORTH]]"));
    Assert.assertSame(DefaultEngineeringCRS.GENERIC_2D, read);
  }

  @Test
  public void testALocalCRSIsReadAsItWasWritten() throws IOException {
    CRSSerializer.invalidateCache();
    CoordinateReferenceSystem read =
        CRSSerializer.deserialize(
            stored(
                "LOCAL_CS[\"site grid\", LOCAL_DATUM[\"site datum\", 0], "
                    + "UNIT[\"m\", 1.0], AXIS[\"x\", EAST], AXIS[\"y\", NORTH]]"));
    Assert.assertEquals("site grid", read.getName().getCode());
    Assert.assertNotSame(DefaultEngineeringCRS.GENERIC_2D, read);
    Assert.assertFalse(((DefaultEngineeringCRS) read).isWildcard());
  }

  @Test
  public void testLocalCRSsThatDifferByTheirNameOnlyAreWrittenApart() throws FactoryException {
    // Two sites laid out from one template: the same datum, unit and axes, and another name.
    // GeoTools takes the two for equal where it ignores metadata, and a local CRS is what it is
    // by its definition, so each is written as itself.
    String template =
        "LOCAL_CS[\"%s\", LOCAL_DATUM[\"Unknown\", 0], UNIT[\"m\", 1.0], "
            + "AXIS[\"x\", EAST], AXIS[\"y\", NORTH]]";
    CoordinateReferenceSystem siteA = CRS.parseWKT(String.format(template, "Site A"));
    CoordinateReferenceSystem siteB = CRS.parseWKT(String.format(template, "Site B"));
    Assert.assertTrue(CRS.equalsIgnoreMetadata(siteA, siteB));

    byte[] writtenA = CRSSerializer.serialize(siteA);
    byte[] writtenB = CRSSerializer.serialize(siteB);
    Assert.assertFalse(java.util.Arrays.equals(writtenA, writtenB));
    Assert.assertEquals("Site A", CRSSerializer.deserialize(writtenA).getName().getCode());
    Assert.assertEquals("Site B", CRSSerializer.deserialize(writtenB).getName().getCode());
    // also where neither was written by this JVM, and in the other order
    CRSSerializer.invalidateCache();
    Assert.assertEquals("Site B", CRSSerializer.deserialize(writtenB).getName().getCode());
    Assert.assertEquals("Site A", CRSSerializer.deserialize(writtenA).getName().getCode());
    Assert.assertArrayEquals(writtenA, CRSSerializer.serialize(siteA));
    Assert.assertArrayEquals(writtenB, CRSSerializer.serialize(siteB));
    // and the same local CRS, read twice, is written once
    Assert.assertArrayEquals(
        writtenA, CRSSerializer.serialize(CRS.parseWKT(String.format(template, "Site A"))));
  }
}
