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
package org.apache.sedona.codegen;

import static org.junit.Assert.*;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class GenerateFunctionsTest {
  @Rule public TemporaryFolder temp = new TemporaryFolder();

  private Path generate(String target, String path, String source) throws IOException {
    Path root = temp.getRoot().toPath();
    Path input = root.resolve(path);
    Files.createDirectories(input.getParent());
    Files.writeString(input, source);
    Path output = root.resolve("generated");
    GenerateFunctions.main(new String[] {target, root.toString(), output.toString()});
    return output;
  }

  private Path generateCommon(String methods) throws IOException {
    return generate(
            "COMMON",
            "function-templates/example/Functions.java",
            "package example; class Functions { " + methods + " }")
        .resolve("example/Functions.java");
  }

  @Test
  public void selectsOnlyRequiredGeometryArgumentsAndRemovesStaleOutputs() throws IOException {
    Path file =
        generateCommon(
            "@NullOnEmpty Double x(Point a, @PassNull @PassEmpty Geometry b, String option) { return 1d; }"
                + "public Double x(@NullOnEmpty Geometry c, @PassEmpty Geometry d) { return x(null, d, null); }");
    String code = Files.readString(file);
    assertTrue(code.contains("if (a == null || a.isEmpty()) return null;"));
    assertTrue(code.contains("if (c == null || c.isEmpty()) return null;"));
    assertFalse(code.contains("b == null"));
    assertFalse(code.contains("d == null"));
    Path stale = Files.createFile(file.resolveSibling("Renamed.java"));
    generateCommon("@PassEmpty public Double x(Geometry a) { return 1d; }");
    assertFalse(Files.exists(stale));
    assertFalse(Files.readString(file).contains("isEmpty()"));
  }

  @Test
  public void rejectsAnIncompatibleEmptyPolicyAtBuildTime() {
    for (String method :
        new String[] {
          "@NullOnEmpty double x(Geometry g) { return 1d; }",
          "@NullOnEmpty Double x(String s) { return 1d; }",
          "Double x(@NullOnEmpty @PassNull Geometry g) { return 1d; }"
        }) {
      IllegalArgumentException e =
          assertThrows(IllegalArgumentException.class, () -> generateCommon(method));
      assertTrue(e.getMessage(), e.getMessage().contains("Functions.java:1 x:"));
    }
  }

  @Test
  public void requiresEveryPublicOverloadAndGeometryParameterToDeclareAPolicy() {
    for (String parameter :
        new String[] {
          "Geometry",
          "org.locationtech.jts.geom.Point",
          "Polygon[]",
          "Geometry...",
          "java.util.List<? extends Geometry>",
          "MultiLineString",
          "GeometryCollection"
        }) {
      IllegalArgumentException e =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  generateCommon(
                      "@PassEmpty public Double x(Geometry a) { return 0d; }"
                          + "public Double x(@NullOnEmpty Geometry a, "
                          + parameter
                          + " missing) { return 0d; }"));
      assertTrue(
          e.getMessage(),
          e.getMessage().contains("Declare @NullOnEmpty or @PassEmpty for missing"));
    }
  }

  @Test
  public void checksBoundedTypesAndImplicitlyPublicMethods() throws IOException {
    for (String method :
        new String[] {
          "interface Op { void x(Point p); }",
          "class Op<G extends Geometry> { public void x(G g) {} }",
          "public <G extends Geometry> void x(java.util.List<G> g) {}"
        }) {
      IllegalArgumentException e =
          assertThrows(IllegalArgumentException.class, () -> generateCommon(method));
      assertTrue(e.getMessage(), e.getMessage().contains("Declare @NullOnEmpty or @PassEmpty"));
    }
    Path code =
        generateCommon(
            "@NullOnEmpty public <G extends Geometry> Double x(G g) { return 0d; }"
                + "public <G> Double y(G g) { return 1d; }");
    assertTrue(Files.readString(code).contains("if (g == null || g.isEmpty()) return null;"));
  }

  @Test
  public void checksOrdinarySourcesWithoutCopyingThemIntoGeneratedCode() throws IOException {
    generateCommon("private double helper(Geometry g) { return 0; }");
    String path = "java/example/NewFunctions.java";
    String prefix = "package example; public class NewFunctions { ";
    String method = "public static Double y(Geometry g) { return 2d; } }";
    for (String annotation : new String[] {"", "@NullOnEmpty "}) {
      IllegalArgumentException e =
          assertThrows(
              IllegalArgumentException.class,
              () -> generate("COMMON", path, prefix + annotation + method));
      assertTrue(e.getMessage(), e.getMessage().contains("NewFunctions.java:1 y:"));
    }
    Path output = generate("COMMON", path, prefix + "@PassEmpty " + method);
    assertFalse(Files.exists(output.resolve("example/NewFunctions.java")));
    generate(
        "COMMON",
        path,
        "package example; import java.awt.Point; class NewFunctions {"
            + "public void draw(Point p) {} }");
  }

  @Test
  public void rejectsAmbiguousAndInapplicablePolicies() {
    for (String method :
        new String[] {
          "@PassEmpty @NullOnEmpty Double x(Geometry g) { return 1d; }",
          "Double x(@PassEmpty @NullOnEmpty Geometry g) { return 1d; }",
          "@PassEmpty Double x(int n) { return 1d; }",
          "Double x(@PassEmpty int n) { return 1d; }",
          "@NullOnEmpty Double x(Geometry[] g) { return 1d; }",
          "@NullOnEmpty Double x(Geometry a, @PassNull Geometry b) { return 1d; }",
          "public Double x(@PassNull Geometry g) { return 1d; }"
        }) {
      assertThrows(IllegalArgumentException.class, () -> generateCommon(method));
    }
  }

  @Test
  public void rejectsAnOptionalPrimitiveInFlink() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                generate(
                    "FLINK",
                    "java/org/apache/sedona/flink/expressions/Functions.java",
                    "package org.apache.sedona.flink.expressions; class Functions {"
                        + " public static class ST_Test extends ScalarFunction {"
                        + " public int eval(@PassNull int n) { return n; } } }"));
    assertTrue(e.getMessage(), e.getMessage().contains("@PassNull requires a nullable parameter"));
  }
}
