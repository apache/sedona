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
package org.apache.sedona.sql

import org.apache.sedona.spark.SedonaContext
import org.apache.sedona.sql.UDF.SedonaFunctionNames
import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.parser.ParserFactory
import org.apache.spark.sql.sedona_sql.optimization.{Box2DCastResolutionRule, Box3DCastResolutionRule}
import org.apache.spark.sql.sedona_sql.stats.{ResolveSedonaStatsHint, SedonaStatsStrategy}
import org.slf4j.{Logger, LoggerFactory}

class SedonaSqlExtensions extends (SparkSessionExtensions => Unit) {
  val logger: Logger = LoggerFactory.getLogger(getClass)

  // Whether the application that runs `session` wants the Sedona SQL parser. This is read from
  // the SparkContext of a session, and not with SparkContext.getOrCreate() when Spark loads the
  // extension: a session builder can load the extension before the application's SparkContext
  // exists, and asking for one then would start it without the builder's options.
  private def parserEnabled(session: SparkSession): Boolean =
    session.sparkContext.getConf.get("spark.sedona.enableParserExtension", "true").toBoolean

  def apply(e: SparkSessionExtensions): Unit = {
    // The check rule below registers Sedona for every session, also for the session of a Spark
    // Connect client. So the function name prefix comes from the Spark config of the application
    // that runs the session, not from the conf of whichever session is analysed first. The
    // prefix is not read here, where the application's SparkContext may not exist yet: apply
    // only records `e`, and the config is read from the SparkContext of the session.
    SedonaFunctionNames.extensionLoaded(e)
    e.injectCheckRule(spark => {
      SedonaFunctionNames.useApplicationConf(spark.sparkContext)
      SedonaContext.create(spark)
      _ => ()
    })

    // Resolve geometry↔Box2D casts during analysis so the analyzer accepts
    // `CAST(geom AS box2d)` / `CAST(box AS geometry)` despite Spark's stock cast resolver
    // refusing arbitrary UDT-to-UDT casts.
    e.injectResolutionRule(_ => new Box2DCastResolutionRule)

    // Resolve geometry→Box3D casts during analysis. Only the forward direction lands here;
    // the inverse cast (`CAST(box3d AS geometry)`) is deferred until Box3D has an
    // `ST_GeomFromBox3D` counterpart driven by a concrete consumer.
    e.injectResolutionRule(_ => new Box3DCastResolutionRule)

    // The Python stats API calls a statistics function on Spark Connect with a `sedona_stats`
    // hint, because it cannot call the JVM there.
    e.injectResolutionRule(session => new ResolveSedonaStatsHint(session))
    e.injectPlannerStrategy(_ => SedonaStatsStrategy)

    // Inject Sedona SQL parser. Spark calls this builder when it builds the state of a session,
    // and the application's config decides then whether the parser is used.
    e.injectParser { case (session, parser) =>
      if (parserEnabled(session)) {
        // Try to inject the Sedona SQL parser but gracefully handle initialization failures.
        // This prevents extension loading errors from causing the SparkSession initialization to fail,
        // allowing the application to continue running without the Sedona parser extension.
        // Common failures include version incompatibilities between Spark and Sedona.
        try {
          ParserFactory.getParser("org.apache.sedona.sql.parser.SedonaSqlParser", parser)
        } catch {
          case parserInjectionException: Throwable =>
            logger.warn(
              s"Failed to inject Sedona SQL parser: ${parserInjectionException.getMessage}",
              parserInjectionException)
            // Return the original parser instead of failing
            parser
        }
      } else {
        parser
      }
    }
  }
}
