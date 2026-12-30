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
  private static final String COMMON_HEADER =
      "package example; import org.locationtech.jts.geom.*;"
          + " import org.apache.sedona.common.annotations.*; ";

  @Rule public TemporaryFolder temp = new TemporaryFolder();

  private void writeSource(String path, String source) throws IOException {
    Path input = temp.getRoot().toPath().resolve(path);
    Files.createDirectories(input.getParent());
    Files.writeString(input, source);
  }

  private Path generate(String target, String path, String source) throws IOException {
    writeSource(path, source);
    Path root = temp.getRoot().toPath();
    Path output = root.resolve("generated");
    GenerateFunctions.main(new String[] {target, root.toString(), output.toString()});
    return output;
  }

  private Path generateCommon(String methods) throws IOException {
    return generate(
            "COMMON",
            "function-templates/example/Functions.java",
            COMMON_HEADER + "class Functions { " + methods + " }")
        .resolve("example/Functions.java");
  }

  @Test
  public void selectsOnlyRequiredGeometryArgumentsAndRemovesStaleOutputs() throws IOException {
    Path file =
        generateCommon(
            "@NullOnEmpty Double x(Point a, @PassNull @PassEmpty Geometry b, String option) {"
                + " return 1d; }public Double x(@NullOnEmpty Geometry c, @PassEmpty Geometry d) {"
                + " return x(null, d, null); }");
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
  public void resolvesGeometrySubclassesDeclaredInAnotherSource() throws IOException {
    writeSource(
        "java/example/SurveyPoint.java",
        COMMON_HEADER
            + "class SurveyPoint extends Point {"
            + "  SurveyPoint() { super(null, new GeometryFactory()); }"
            + "}");
    String method = "public Double x(SurveyPoint p) { return p.getX(); }";
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> generateCommon(method));
    assertTrue(e.getMessage(), e.getMessage().contains("Declare @NullOnEmpty or @PassEmpty for p"));

    Path code = generateCommon("@NullOnEmpty " + method);
    assertTrue(Files.readString(code).contains("if (p == null || p.isEmpty()) return null;"));
  }

  @Test
  public void ignoresUnrelatedTypesThatShadowGeometryNames() throws IOException {
    writeSource("java/example/Point.java", "package example; class Point {}");
    generateCommon("public void draw(Point p) {} public <Geometry> void accept(Geometry value) {}");
  }

  @Test
  public void ignoresUnrelatedPolicyAnnotations() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                generateCommon("@interface PassEmpty {} @PassEmpty public void x(Geometry g) {}"));
    assertTrue(e.getMessage(), e.getMessage().contains("Declare @NullOnEmpty or @PassEmpty for g"));
  }

  @Test
  public void rejectsUnresolvedParameterTypes() {
    RuntimeException e =
        assertThrows(
            RuntimeException.class, () -> generateCommon("public void x(MissingType g) {}"));
    assertTrue(e.getMessage(), e.getMessage().contains("MissingType"));
  }

  @Test
  public void preservesTheGeometryTypeRestriction() throws IOException {
    String code =
        Files.readString(
            generateCommon("@NullOnEmpty(Point.class) public Double x(Geometry g) { return 1d; }"));
    assertTrue(code, code.contains("g instanceof "));
    assertTrue(code, code.contains("Point && g.isEmpty()"));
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
          "public <G extends Geometry> void x(java.util.List<G> g) {}",
          "public <T extends java.util.List<? super Geometry>> void x(T g) {}"
        }) {
      IllegalArgumentException e =
          assertThrows(IllegalArgumentException.class, () -> generateCommon(method));
      assertTrue(e.getMessage(), e.getMessage().contains("Declare @NullOnEmpty or @PassEmpty"));
    }
    Path code =
        generateCommon(
            "@NullOnEmpty public <G extends Geometry> Double x(G g) { return 0d; }"
                + "public <G extends Comparable<G>> Double y(G g) { return 1d; }");
    assertTrue(Files.readString(code).contains("if (g == null || g.isEmpty()) return null;"));
  }

  @Test
  public void checksOrdinarySourcesWithoutCopyingThemIntoGeneratedCode() throws IOException {
    generateCommon("private double helper(Geometry g) { return 0; }");
    String path = "java/example/NewFunctions.java";
    String prefix = COMMON_HEADER + "public class NewFunctions { ";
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
  public void resolvesFlinkScalarFunctionWithoutRelyingOnItsSimpleName() throws IOException {
    String path = "java/org/apache/sedona/flink/expressions/";
    writeSource(
        path + "ScalarFunction.java",
        "package org.apache.flink.table.functions; public abstract class ScalarFunction {}");
    Path output =
        generate(
            "FLINK",
            path + "Functions.java",
            "package org.apache.sedona.flink.expressions; class Functions {"
                + " static class ScalarFunction {}"
                + " static class Other extends ScalarFunction {}"
                + " static class ST_Test extends org.apache.flink.table.functions.ScalarFunction {"
                + " public int eval(int n) { return n; } } }");
    String code =
        Files.readString(output.resolve("org/apache/sedona/flink/expressions/sql/Functions.java"));
    assertTrue(
        code.contains("class ST_Test extends org.apache.flink.table.functions.ScalarFunction"));
    assertFalse(code.contains("class Other"));
    assertTrue(code.contains("Integer eval(Integer n)"));
  }

  @Test
  public void rejectsAnOptionalPrimitiveInFlink() throws IOException {
    String path = "java/org/apache/sedona/flink/expressions/";
    writeSource(
        path + "ScalarFunction.java",
        "package org.apache.flink.table.functions; public abstract class ScalarFunction {}");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                generate(
                    "FLINK",
                    path + "Functions.java",
                    "package org.apache.sedona.flink.expressions;"
                        + " import org.apache.flink.table.functions.ScalarFunction;"
                        + " import org.apache.sedona.common.annotations.PassNull;"
                        + " class Functions {"
                        + " public static class ST_Test extends ScalarFunction {"
                        + " public int eval(@PassNull int n) { return n; } } }"));
    assertTrue(e.getMessage(), e.getMessage().contains("@PassNull requires a nullable parameter"));
  }
}
