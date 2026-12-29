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
import java.util.Set;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class CheckEmptyPoliciesTest {
  @Rule public TemporaryFolder temp = new TemporaryFolder();

  private Path policies(String rows) throws IOException {
    return Files.writeString(temp.newFile().toPath(), rows);
  }

  @Test
  public void matchesOnlyTheSelectedCatalogIgnoringSqlNameCase() throws IOException {
    Path file =
        policies(
            "  # SQL function policies\n\n"
                + "ST_X NULL_ON_EMPTY spark,flink,snowflake\n"
                + "ST_IsEmpty PASS_EMPTY spark,flink\n"
                + "ST_GeomFromWKT NO_GEOMETRY flink\n"
                + "ST_Dump\tCUSTOM\tsnowflake\n");
    CheckEmptyPolicies.check(file, "spark", Set.of("st_x", "ST_IsEmpty"));
    CheckEmptyPolicies.check(file, "flink", Set.of("ST_X", "st_isempty", "ST_GeomFromWKT"));
    CheckEmptyPolicies.check(file, "snowflake", Set.of("ST_X", "ST_Dump"));
  }

  @Test
  public void reportsMissingAndStaleNamesTogether() throws IOException {
    Path file = policies("ST_New CUSTOM flink\nST_Old PASS_EMPTY spark\n");
    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () -> CheckEmptyPolicies.check(file, "spark", Set.of("ST_New")));
    assertTrue(e.getMessage(), e.getMessage().contains("Missing policies [ST_New]"));
    assertTrue(e.getMessage(), e.getMessage().contains("stale policies [ST_Old]"));
  }

  @Test
  public void rejectsMalformedOrDuplicateDeclarationsEvenForOtherEngines() throws IOException {
    for (String row :
        new String[] {
          "st_x PASS_EMPTY snowflake",
          "ST_Y MISSING flink",
          "ST_Y CUSTOM",
          "ST_Y CUSTOM snow",
          "ST_Y CUSTOM spark,",
          "ST_Y CUSTOM spark,spark"
        }) {
      Path file = policies("ST_X NULL_ON_EMPTY spark\n" + row);
      IllegalArgumentException e =
          assertThrows(
              IllegalArgumentException.class,
              () -> CheckEmptyPolicies.check(file, "spark", Set.of("ST_X")));
      assertTrue(e.getMessage(), e.getMessage().contains(file + ":2 "));
    }
  }

  @Test
  public void rejectsAnEmptyCatalogOrManifest() throws IOException {
    Path file = policies("# No policies\n");
    assertThrows(
        IllegalStateException.class, () -> CheckEmptyPolicies.check(file, "spark", Set.of()));
    assertThrows(
        IllegalStateException.class, () -> CheckEmptyPolicies.check(file, "spark", Set.of("ST_X")));
  }
}
