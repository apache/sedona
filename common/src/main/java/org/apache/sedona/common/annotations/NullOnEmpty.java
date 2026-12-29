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
package org.apache.sedona.common.annotations;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import org.locationtech.jts.geom.Geometry;

/**
 * Return null before evaluating a function if a required geometry is null or empty. On a method
 * this applies to every geometry argument except those marked {@link PassEmpty}. Alternatively,
 * specify a policy on each geometry parameter.
 *
 * <p>Used by the Maven source generator in common/src/main/function-templates. An empty geometry is
 * otherwise a regular value, for example in ST_IsEmpty and ST_Envelope.
 */
@Retention(RetentionPolicy.SOURCE)
@Target({ElementType.METHOD, ElementType.PARAMETER})
public @interface NullOnEmpty {
  /** Only test emptiness on this geometry type. Other types still undergo normal validation. */
  Class<?> value() default Geometry.class;
}
