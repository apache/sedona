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
            "@NullOnEmpty Double x(Point a, @PassNull Geometry b, String option) { return 1d; }"
                + "Double x(@NullOnEmpty Geometry c, Geometry d) { return x(null, d, null); }");
    String code = Files.readString(file);
    assertTrue(code.contains("if (a == null || a.isEmpty()) return null;"));
    assertTrue(code.contains("if (c == null || c.isEmpty()) return null;"));
    assertFalse(code.contains("b == null"));
    assertFalse(code.contains("d == null"));
    Path stale = Files.createFile(file.resolveSibling("Renamed.java"));
    generateCommon("Double x(Geometry a) { return 1d; }");
    assertFalse(Files.exists(stale));
    assertFalse(Files.readString(file).contains("isEmpty()"));
  }

  @Test
  public void namesTheTemplateWithForwardSlashes() throws IOException {
    // On Windows, a backslash before utils would start an invalid unicode escape.
    Path output =
        generate(
            "COMMON",
            "function-templates/example/utils/Functions.java",
            "package example.utils; class Functions { Double x(Geometry a) { return 1d; } }");
    String code = Files.readString(output.resolve("example/utils/Functions.java"));
    assertTrue(code, code.startsWith("// Generated from example/utils/Functions.java. "));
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
