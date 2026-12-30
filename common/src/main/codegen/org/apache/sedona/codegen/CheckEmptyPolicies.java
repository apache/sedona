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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import java.util.TreeSet;

/**
 * Compare each compiled SQL catalog with the shared empty-geometry policies. SQL overloads share a
 * name, whereas the common source generator checks individual Java signatures.
 */
public final class CheckEmptyPolicies {
  private static final Set<String> ENGINES = Set.of("spark", "flink", "snowflake");

  private enum Policy {
    NO_GEOMETRY,
    NULL_ON_EMPTY,
    PASS_EMPTY,
    CUSTOM
  }

  static void check(Path file, String engine, Set<String> names) throws IOException {
    if (names.isEmpty()) throw new IllegalStateException("Empty SQL catalog for " + engine);
    Set<String> seen = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    Set<String> missing = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    missing.addAll(names);
    Set<String> stale = new TreeSet<>();
    int lineNumber = 0;
    for (String row : Files.readAllLines(file)) {
      lineNumber++;
      String line = row.strip();
      if (line.isEmpty() || line.startsWith("#")) continue;
      String location = file + ":" + lineNumber + " ";
      String[] fields = line.split("\\s+");
      if (fields.length != 3) {
        throw new IllegalArgumentException(
            location + "Expected SQL_NAME POLICY engine[,engine...]");
      }
      if (!seen.add(fields[0])) {
        throw new IllegalArgumentException(location + "Duplicate policy for " + fields[0]);
      }
      try {
        Policy.valueOf(fields[1]);
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException(
            location
                + "Unknown policy "
                + fields[1]
                + ", expected one of "
                + Arrays.toString(Policy.values()));
      }
      Set<String> engines = new HashSet<>();
      for (String name : fields[2].split(",", -1)) {
        if (!ENGINES.contains(name) || !engines.add(name)) {
          throw new IllegalArgumentException(
              location + "Invalid or duplicate engine in " + fields[2]);
        }
      }
      if (engines.contains(engine) && !missing.remove(fields[0])) stale.add(fields[0]);
    }
    if (!missing.isEmpty() || !stale.isEmpty()) {
      throw new IllegalStateException(
          file
              + " does not match the "
              + engine
              + " catalog. Missing policies "
              + missing
              + ", stale policies "
              + stale);
    }
    System.out.println(
        "Checked empty geometry policies for " + names.size() + " " + engine + " functions");
  }
}
