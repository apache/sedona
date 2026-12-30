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
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import org.apache.sedona.snowflake.snowsql.annotations.UDTFAnnotations.TabularFunc;
import org.apache.sedona.snowflake.snowsql.ddl.UDFDDLGenerator;
import org.apache.sedona.snowflake.snowsql.ddl.UDTFDDLGenerator;

public final class CheckCatalog {
  public static void main(String[] args) throws IOException {
    Set<String> names = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    // Match the scalar overloads selected by UDFDDLGenerator.buildAll.
    for (Method[] methods : List.of(UDFDDLGenerator.udfMethods(), UDFDDLGenerator.udfV2Methods())) {
      for (Method udf : methods) {
        if (udf.getModifiers() == (Modifier.PUBLIC | Modifier.STATIC)) names.add(udf.getName());
      }
    }
    for (Class<?> udf : UDTFDDLGenerator.udtfClz) {
      TabularFunc metadata = udf.getAnnotation(TabularFunc.class);
      if (metadata == null) throw new IllegalStateException("Missing @TabularFunc on " + udf);
      names.add(metadata.name());
    }
    CheckEmptyPolicies.check(Path.of(args[0]), "snowflake", names);
  }
}
