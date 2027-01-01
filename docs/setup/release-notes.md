<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.
 -->

## Sedona 2.0.0

Sedona 2.0.0 is compiled against:

- **Spark**: 3.5, 4.0, 4.1, 4.2
- **Flink**: 1.19, tested with Flink 1.19 to 2.2
- **Snowflake**: 7+

**Java Requirements:**

- Spark 3.5: Java 11
- Spark 4.0, 4.1 & 4.2: Java 17

This is a major release. It adds Spark 4.2 with Spark's native spatial types, GeoParquet 2.0, and the Geography type in KNN joins and the statistics functions. Some behaviours change on purpose, mostly to match PostGIS and GDAL. See [Migrating to Sedona 2.0](migration-2.0.md) for what to check when upgrading from 1.x.

### New Contributors

* @joshmanis618-stack made their first contribution in https://github.com/apache/sedona/pull/3211
* @nightcityblade made their first contribution in https://github.com/apache/sedona/pull/3241
* @pttydou made their first contribution in https://github.com/apache/sedona/pull/3278
* @minhpham1810 made their first contribution in https://github.com/apache/sedona/pull/3279
* @zhangxinyao88 made their first contribution in https://github.com/apache/sedona/pull/3301
* @MohammedThowfiq made their first contribution in https://github.com/apache/sedona/pull/3309
* @jjj-n made their first contribution in https://github.com/apache/sedona/pull/3310
* @Eliaaazzz made their first contribution in https://github.com/apache/sedona/pull/3317
* @ryux1 made their first contribution in https://github.com/apache/sedona/pull/3326
* @akashchamp made their first contribution in https://github.com/apache/sedona/pull/3354
* @mtcd001-tech made their first contribution in https://github.com/apache/sedona/pull/3384
* @AzazelSensei made their first contribution in https://github.com/apache/sedona/pull/3385
* @kalayciburak made their first contribution in https://github.com/apache/sedona/pull/3399
* @TravisMai made their first contribution in https://github.com/apache/sedona/pull/3455
* @vera-rubin made their first contribution in https://github.com/apache/sedona/pull/3465
* @simenojensen made their first contribution in https://github.com/apache/sedona/pull/3470
* @Mayukh-D made their first contribution in https://github.com/apache/sedona/pull/3483
* @ump45nose made their first contribution in https://github.com/apache/sedona/pull/3508
* @ShivanshhhG made their first contribution in https://github.com/apache/sedona/pull/3505
* @PDGGK made their first contribution in https://github.com/apache/sedona/pull/3520
* @linetor-hyundai made their first contribution in https://github.com/apache/sedona/pull/3547
* @FurkhanShaikh made their first contribution in https://github.com/apache/sedona/pull/3549
* @sguhathakurata-CLGX made their first contribution in https://github.com/apache/sedona/pull/3555
* @rohan4naik made their first contribution in https://github.com/apache/sedona/pull/3566
* @sharanggupta made their first contribution in https://github.com/apache/sedona/pull/3587
* @abhishekkandel45 made their first contribution in https://github.com/apache/sedona/pull/3603
* @MaxonT made their first contribution in https://github.com/apache/sedona/pull/3607
* @EduardoLZevallos made their first contribution in https://github.com/apache/sedona/pull/3610
* @kevinWangSheng made their first contribution in https://github.com/apache/sedona/pull/3631
* @quatrecentdouze made their first contribution in https://github.com/apache/sedona/pull/3652
* @Ayush21-AI made their first contribution in https://github.com/apache/sedona/pull/3654
* @seunggabi made their first contribution in https://github.com/apache/sedona/pull/3710
* @Tejasv-Singh made their first contribution in https://github.com/apache/sedona/pull/3756
* @paulk-asert made their first contribution in https://github.com/apache/sedona/pull/3783
* @Chetansahney made their first contribution in https://github.com/apache/sedona/pull/3785

### Highlights

* [X] [<a href='https://github.com/apache/sedona/issues/3124'>GH-3124</a>] - Spark 4.2 support: the Spark 4.2 artifacts use Spark's native `GEOMETRY` and `GEOGRAPHY` types. See [Spark 4.2 native types](sql-geometry-serialization.md#spark-42-native-types)
* [X] [<a href='https://github.com/apache/sedona/issues/3146'>GH-3146</a>] - GeoParquet 2.0: read and write the Parquet `GEOMETRY` and `GEOGRAPHY` logical types, with row-group statistics and row-group skipping for spatial filters on geometry and geography columns
* [X] [<a href='https://github.com/apache/sedona/issues/3178'>GH-3178</a>] - `ST_KNN` joins on the Geography type, backed by a new k-nearest-neighbour index for geographies
* [X] [<a href='https://github.com/apache/sedona/issues/3638'>GH-3638</a>], [<a href='https://github.com/apache/sedona/issues/3656'>GH-3656</a>] - Geography columns in `ST_LocalOutlierFactor`, `ST_DBSCAN` and the distance band functions
* [X] [<a href='https://github.com/apache/sedona/issues/3020'>GH-3020</a>], [<a href='https://github.com/apache/sedona/issues/3511'>GH-3511</a>] - New H3 functions: `ST_H3ToParent`, `ST_H3ToChildren`, `ST_H3ToCenterChild`, `ST_H3Compact`, `ST_H3Uncompact` and `ST_H3ToPoint`
* [X] [<a href='https://github.com/apache/sedona/issues/2397'>GH-2397</a>] - `spark.sedona.function.prefix` registers every Sedona SQL function under a prefix, such as `sedona_ST_Buffer`, and leaves the plain names to the platform
* [X] [<a href='https://github.com/apache/sedona/issues/3403'>GH-3403</a>], [<a href='https://github.com/apache/sedona/issues/3174'>GH-3174</a>], [<a href='https://github.com/apache/sedona/issues/3255'>GH-3255</a>] - Closer to PostGIS and GDAL: element and pixel positions count from 1, polygon orientation follows PostGIS, and lines and polygons are rasterized as GDAL does
* [X] [<a href='https://github.com/apache/sedona/issues/2103'>GH-2103</a>], [<a href='https://github.com/apache/sedona/issues/3522'>GH-3522</a>] - The Python statistics API runs on Spark Connect, and `sedona.spark` imports with `pyspark-client`
* [X] [<a href='https://github.com/apache/sedona/issues/2511'>GH-2511</a>] - `to_sedonadb()` turns a SedonaSpark DataFrame into a SedonaDB data frame
* [X] [<a href='https://github.com/apache/sedona/issues/3053'>GH-3053</a>], [<a href='https://github.com/apache/sedona/issues/3338'>GH-3338</a>] - Flink 2.2 support, and the R interface on Spark 4.x
* [X] Distributed GeoPandas API expansion: `overlay`, `explode`, `sjoin_nearest`, `read_feather` and `to_feather`, coordinate `transform`, coverage validation and simplification, and more

### Breaking Changes

* **Spark 3.4 is no longer supported**: no `sedona-spark-3.4_*` artifacts are published. The supported
  versions are Spark 3.5, 4.0, 4.1 and 4.2, and the Python package requires `pyspark>=3.5.0`.
* **Flink**: The minimum supported Flink version is now 1.19 (previously 1.12). Flink 1.12 - 1.18
  are no longer supported, as the Apache Flink community itself no longer supports those
  versions. Flink 2.2 is now supported alongside 1.19+.
* **Flink `ST_MinimumBoundingRadius`**: this function's result type changed from a Kryo-derived
  `RAW` type to an explicit `GeometryDoublePairTypeSerializer`, as part of the Flink 1.19+/2.x
  compatibility work. Fresh, stateless queries are unaffected, but **stateful Table/SQL jobs
  whose state contains a serialized `ST_MinimumBoundingRadius` result cannot restore from a
  checkpoint or savepoint taken with the previous serializer** — such jobs need to be restarted
  without state, or migrated before upgrading.
* **Geometry and geography values stored in plain Parquet**: Sedona's `GeometryUDT` and
  `GeographyUDT` now hold a value as a four-byte little-endian SRID followed by ISO WKB. A Parquet
  file (not GeoParquet) that Sedona 1.x wrote with columns of these types can't be read by Sedona
  2.0. Export such columns as EWKB with the Sedona version that wrote them before upgrading. See
  [Migrating persisted UDT values](sql-geometry-serialization.md#migrating-persisted-udt-values).
  GeoParquet files and WKB or EWKB columns are not affected.
* **Positions count from 1, as in PostGIS**: `ST_GeometryN` and `ST_InteriorRingN` read `n`
  1-based, and the grid-coordinate forms of `RS_Value` and `RS_Values` read `(1, 1)` as the
  upper-left pixel. They were 0-based: an unchanged positive geometry or ring index selects
  the previous element; unchanged positive grid coordinates select one column to the left
  and one row up in grid order. Add 1 to the element index or to both column and row coordinates
  (each entry of both arrays for `RS_Values`) to preserve the original result. Band arguments
  remain unchanged. An element index or either grid coordinate of `0` or below returns `NULL`.
* **`RS_Union` and `RS_Union_Aggr` are renamed `RS_Stack` and `RS_Stack_Aggr`**: the functions
  stack the bands of several rasters into one raster; they do not merge grids the way a raster
  union (PostGIS `ST_Union`) does. The old names are removed, so replace them in queries. The
  behaviour is unchanged.
* **`RS_SetBandNoDataValue` replace form removed**: the 4-argument
  `RS_SetBandNoDataValue(raster, bandIndex, noDataValue, replace)` form is replaced by
  `RS_ReplaceBandNoDataValue(raster, bandIndex, noDataValue)`. Change
  `RS_SetBandNoDataValue(raster, band, value, true)` to `RS_ReplaceBandNoDataValue(raster, band, value)`,
  and drop a `false` fourth argument.
* **`RS_MapAlgebra` is removed**: the function, deprecated since 1.9.1, is removed together with
  the Jiffle script library it ran on, and Sedona's jars no longer contain Jiffle. Rewrite a
  script as a [Raster UDF](../api/sql/Raster-UDF.md). See
  [`RS_MapAlgebra` is removed](migration-2.0.md#rs_mapalgebra-removed) for an example.
* **`ST_KNN` no longer takes `use_spheroid`**: the fourth argument of `ST_KNN` is now
  `include_tie_breakers`. A query that still passes `ST_KNN(a, b, k, true)` does not fail: it
  ranks the neighbors in the plane and also returns ties. To rank neighbors on the sphere, use the
  Geography type. The fourth argument of the Scala DataFrame `ST_KNN` changes the same way, and
  the RDD `JoinQuery.KNNJoinQuery` and `JoinQuery.JoinParams` no longer take a `DistanceMetric`. See
  [`ST_KNN` ranks geometries in the plane only](migration-2.0.md#st_knn-use_spheroid).
* **The statistics functions no longer take `useSphere` or `useSpheroid`**: `ST_LocalOutlierFactor`,
  `ST_DBSCAN`, `ST_BinaryDistanceBandColumn` and `ST_WeightedDistanceBandColumn`, and their Scala
  and Python forms, raise an error when the argument is passed. Pass a geography column to measure
  on the sphere. Called without a column name, the Scala and Python functions now consider
  geography columns as well.
* **`ST_Envelope_Agg` and `ST_Envelope_Aggr`** now store the SRID in the aggregate state. Spark
  Structured Streaming and Flink jobs using either name must rebuild state saved in the old
  format. See [Other behaviour changes](migration-2.0.md#other-behaviour-changes).
* **Mixed SRIDs** now raise an error in `ST_Intersection`, `ST_Union`, `ST_Difference`,
  `ST_SymDifference`, `ST_Split` and `ST_Snap`. SRID 0 matches only SRID 0.
  See [GH-3702](https://github.com/apache/sedona/issues/3702) and [GH-3711](https://github.com/apache/sedona/issues/3711).
* **Spark RDD coordinate transformations** now use proj4sedona by default, as `ST_Transform`
  does. To use GeoTools for both, install the wrapper and set `spark.sedona.crs.geotools=all`.
  Spheroidal `ST_Buffer` always uses proj4sedona and can give different results near the poles.
* **WKB output**: `ST_AsBinary`, `ST_AsEWKB`, and `ST_AsHEXEWKB` now retain M for measured
  geometries in Spark, Flink, and Snowflake, including geometries read from WKT. Earlier
  versions dropped M, so these inputs now produce XYM or XYZM instead of XY or XYZ.
* **WKT output keeps every digit**: `ST_AsText` and `ST_AsEWKT` write each coordinate with the
  digits needed to read the same value back. Coordinates that were cut to 16 decimal places
  change, for example `0.30000000000000004` where it was `0.3`. Use `ST_ReducePrecision` to round.
* **`ST_IsPolygonCW` and `ST_IsPolygonCCW`**: these predicates now match PostGIS by
  recursively inspecting polygonal components in nested `GeometryCollection` values and returning
  `true` when an input has no polygonal components; earlier releases returned `false` for those
  inputs. Flink SQL `NULL` now returns `NULL`, matching Spark and Snowflake, and its wrappers return
  nullable `Boolean` instead of primitive `boolean`.
* **Mixed coordinate layouts in polygons and multi-geometries**: Serializing a `Polygon`,
  `MultiPoint`, `MultiLineString`, or `MultiPolygon` whose parts mix XY, XYZ, XYM, or XYZM layouts
  now raises `IllegalArgumentException` instead of silently losing or corrupting ordinates based on
  part order. This can affect `ST_Collect` when same-type inputs use different layouts. Normalize
  all parts to one layout, or use a `GeometryCollection`, whose members are serialized
  independently.
* **The raster predicates do not take a missing CRS for WGS84**: `RS_Intersects`, `RS_Contains`
  and `RS_Within` raise an error when one side has a CRS and the other has none, and `RS_DWithin`
  raises an error when either side has none. To keep the old results, set the SRID with
  `ST_SetSRID(geom, 4326)` or `RS_SetSRID(raster, 4326)`.
* **`RS_CRS` returns `'0'` for a raster without a CRS**, where it returned `NULL`, and
  `RS_SetCRS(raster, '0')` removes the CRS. The `crs` column of the `geotiff.metadata` and
  `netcdf.metadata` readers is `'0'` for such files.
* **A raster and a point in another CRS are compared in the raster's CRS** by `RS_Intersects`,
  `RS_Contains` and `RS_Within`, not in WGS84. Results change for points near the sides of a
  raster in a conic, azimuthal or polar projection, and points are now found in a raster around a
  pole or in a projected raster wider than 180 degrees of longitude.
* **Lines select pixels as GDAL does** in `RS_AsRaster`, `RS_ZonalStats`, `RS_ZonalStatsAll`,
  `RS_Clip` and `RS_SetValues`. With `allTouched` set to `false`, the default, a line selects
  fewer pixels than in 1.9.1. Pass `allTouched = true` to keep selecting the pixels under a line.
* **Rasters whose CRS has no EPSG code**, such as a CRS set from a PROJ string, are treated as
  rasters with a CRS by `RS_ZonalStats`, `RS_ZonalStatsAll`, `RS_Value`, `RS_Values` and
  `RS_SetValues`. They used to be treated as rasters without a CRS.
* **`RS_Resample` and `RS_ReprojectMatch`** raise an error for an unknown algorithm name, where
  they used nearest neighbour.
* **`RS_SetBandNoDataValue(raster, band, NULL)`** removes the band's no-data value in Spark SQL,
  and `RS_AsGeoTiff` no longer writes a no-data value of `0` for a raster that has none.
* **Distance filters in meters no longer skip GeoParquet files**: `ST_DistanceSphere`,
  `ST_DistanceSpheroid` and `ST_DWithin` with `useSpheroid` set to `true` on a geometry column read
  every row of a GeoParquet dataset or a STAC collection. Store the column as a geography column,
  or read it as geographies in the query, to skip data by a distance in meters.
* **GeoPandas `set_crs`**: `GeoSeries.set_crs` and `GeoDataFrame.set_crs` now default to
  `allow_override=False`, matching GeoPandas. Replacing or removing an existing CRS now requires
  `allow_override=True`; direct `.crs` assignment remains an explicit override. Calls using the
  former positional `GeoDataFrame.set_crs(crs, inplace, allow_override)` signature remain
  temporarily supported with a `FutureWarning`. When CRS metadata is unavailable, validation can
  require a distributed lookup of the first non-null geometry's SRID.
* **GeoPandas `fillna`**: Index validation for an independent GeoSeries replacement
  is now deferred until Spark evaluates the result. Invalid duplicate indexes raise
  a Spark error instead of an immediate Python `ValueError`, including when using
  `inplace=True`. On Spark 3.5.0--3.5.3 with adaptive query execution enabled,
  evaluating the same failed result again can hang because of
  [SPARK-49979](https://issues.apache.org/jira/browse/SPARK-49979). This includes
  failed `inplace=True` results. Spark 3.5.4 and newer fix this upstream issue.

See [Other behaviour changes](migration-2.0.md#other-behaviour-changes) in the migration guide for
the details and examples of these changes.

### Deprecations

* [<a href='https://github.com/apache/sedona/issues/3263'>GH-3263</a>] - `ST_Force_2D` is deprecated in favour of `ST_Force2D`, the name PostGIS uses. The old name still works and logs a warning.
* [<a href='https://github.com/apache/sedona/issues/3800'>GH-3800</a>] - The raster map algebra functions on band arrays, such as `RS_Add` and `RS_NormalizedDifference`, are deprecated in favour of [Raster UDFs](../api/sql/Raster-UDF.md). They still work and log a warning.

### New Features

#### Spark 4.2 and Spark Connect

* [<a href='https://github.com/apache/sedona/issues/3124'>GH-3124</a>] - Use Spark 4.2's native `GEOMETRY` and `GEOGRAPHY` types in the Spark 4.2 artifacts
* [<a href='https://github.com/apache/sedona/issues/3124'>GH-3124</a>] - Add Python predicates that recognize both native and Sedona spatial columns
* [<a href='https://github.com/apache/sedona/issues/3522'>GH-3522</a>] - Make `sedona.spark` importable with `pyspark-client` (Spark Connect only)
* [<a href='https://github.com/apache/sedona/issues/2103'>GH-2103</a>] - Run the Python statistics API on Spark Connect
* [<a href='https://github.com/apache/sedona/issues/2397'>GH-2397</a>] - Add `spark.sedona.function.prefix` to register Sedona functions under a prefix

#### GeoParquet

* [<a href='https://github.com/apache/sedona/issues/3146'>GH-3146</a>] - Read Parquet `GEOMETRY` columns in the GeoParquet reader, and read Parquet `GEOGRAPHY` columns as geographies
* [<a href='https://github.com/apache/sedona/issues/3146'>GH-3146</a>] - Write GeoParquet 2.0 files with the Parquet `GEOMETRY` and `GEOGRAPHY` logical types on Spark 4.1 and later, with `geoparquet.version` set to `2.0.0`; the default version stays `1.1.0`
* [<a href='https://github.com/apache/sedona/issues/3146'>GH-3146</a>] - Keep M coordinates and write Z and M bounds in GeoParquet 2.0 files
* [<a href='https://github.com/apache/sedona/issues/3146'>GH-3146</a>] - Write row-group statistics for geography columns in GeoParquet 2.0 files
* [<a href='https://github.com/apache/sedona/issues/3146'>GH-3146</a>] - Skip the files and row groups that a predicate on a geometry or geography column rules out, including a geometry column that a query reads as geographies
* [<a href='https://github.com/apache/sedona/issues/3146'>GH-3146</a>] - Take the CRS of a `GeometryUDT` column from its first geometry when writing GeoParquet

#### Geography Type

* [<a href='https://github.com/apache/sedona/issues/3178'>GH-3178</a>] - Add a k-nearest-neighbour index for the Geography type
* [<a href='https://github.com/apache/sedona/issues/3178'>GH-3178</a>] - Add Geography support for `ST_KNN` as a broadcast join
* [<a href='https://github.com/apache/sedona/issues/3638'>GH-3638</a>] - Support geography columns in `ST_LocalOutlierFactor`
* [<a href='https://github.com/apache/sedona/issues/3656'>GH-3656</a>] - Support geography columns in DBSCAN and the distance band functions

#### Sedona SQL

* [<a href='https://github.com/apache/sedona/issues/2800'>GH-2800</a>] - Add `ST_SharedPaths` to Spark, Flink, Snowflake and the GeoPandas API
* [<a href='https://github.com/apache/sedona/issues/3260'>GH-3260</a>] - Add `ST_EqualsIdentical` to Spark, Flink and Snowflake
* [<a href='https://github.com/apache/sedona/issues/3020'>GH-3020</a>] - Add `ST_H3ToParent`, `ST_H3ToChildren`, `ST_H3ToCenterChild`, `ST_H3Compact` and `ST_H3Uncompact`
* [<a href='https://github.com/apache/sedona/issues/3511'>GH-3511</a>] - Add `ST_H3ToPoint`
* [<a href='https://github.com/apache/sedona/issues/3556'>GH-3556</a>] - Add an `include_tie_breakers` argument to `ST_KNN`
* [<a href='https://github.com/apache/sedona/issues/2417'>GH-2417</a>] - Support `GeometryCollection` inputs in `ST_Crosses`
* [<a href='https://github.com/apache/sedona/issues/3653'>GH-3653</a>] - Add `ST_GeomFromEWKT` and `ST_ShortestLine` to the Snowflake module

#### Raster

* [<a href='https://github.com/apache/sedona/issues/3423'>GH-3423</a>] - Add `RS_ReplaceBandNoDataValue`, split out of `RS_SetBandNoDataValue`
* [<a href='https://github.com/apache/sedona/issues/3426'>GH-3426</a>] - Rename `RS_Union` and `RS_Union_Aggr` to `RS_Stack` and `RS_Stack_Aggr`
* [<a href='https://github.com/apache/sedona/issues/3365'>GH-3365</a>] - Support NaN as a raster band no-data value
* [<a href='https://github.com/apache/sedona/issues/3372'>GH-3372</a>] - Allow a NaN no-data value in `RS_AsRaster`
* [<a href='https://github.com/apache/sedona/issues/1951'>GH-1951</a>] - Support zstd-compressed NetCDF4 in `RS_FromNetCDF`
* [<a href='https://github.com/apache/sedona/issues/3153'>GH-3153</a>] - `RS_CRS` returns `'0'` for a raster without a CRS, and `RS_SetCRS` takes it

#### Python, SedonaFlink and R

* [<a href='https://github.com/apache/sedona/issues/2511'>GH-2511</a>] - Add `to_sedonadb()` for SedonaSpark to SedonaDB conversion
* [<a href='https://github.com/apache/sedona/issues/3053'>GH-3053</a>] - Add Flink 2.2 support
* [<a href='https://github.com/apache/sedona/issues/3338'>GH-3338</a>] - Support Spark 4.x in the R interface

#### GeoPandas API

* [<a href='https://github.com/apache/sedona/issues/3243'>GH-3243</a>] - Implement distributed `overlay` and `GeoDataFrame.explode`
* [<a href='https://github.com/apache/sedona/issues/3252'>GH-3252</a>] - Align the `GeoDataFrame` compatibility APIs with GeoPandas
* [<a href='https://github.com/apache/sedona/issues/2800'>GH-2800</a>] - Implement distributed `shared_paths`
* [<a href='https://github.com/apache/sedona/issues/2068'>GH-2068</a>] - Implement the `limit` parameter for `GeoSeries.fillna`
* [<a href='https://github.com/apache/sedona/issues/3182'>GH-3182</a>] - Add distributed point-only inner `sjoin_nearest` joins using existing Sedona KNN tie semantics, with optional distance output and a maximum-distance result filter
* [<a href='https://github.com/apache/sedona/issues/3257'>GH-3257</a>] - Implement distributed GeoSeries and GeoDataFrame Hilbert-distance spatial ordering
* [<a href='https://github.com/apache/sedona/issues/3260'>GH-3260</a>] - Implement distributed GeoSeries and GeoDataFrame identical-geometry equality
* [<a href='https://github.com/apache/sedona/issues/3273'>GH-3273</a>] - Implement distributed GeoSeries and GeoDataFrame polygonal coverage validation and invalid-edge diagnostics
* [<a href='https://github.com/apache/sedona/issues/3281'>GH-3281</a>] - Implement `GeoDataFrame.from_features` for in-memory GeoJSON-like features
* [<a href='https://github.com/apache/sedona/issues/3288'>GH-3288</a>] - Implement `GeoDataFrame.from_dict` for in-memory dictionaries
* [<a href='https://github.com/apache/sedona/issues/3344'>GH-3344</a>] - Expose `SpatialIndex.valid_query_predicates`
* [<a href='https://github.com/apache/sedona/issues/3357'>GH-3357</a>] - Implement `list_layers` for GeoPackage using the native Spark reader
* [<a href='https://github.com/apache/sedona/issues/3364'>GH-3364</a>] - Implement `GeoDataFrame.to_feather`
* [<a href='https://github.com/apache/sedona/issues/3467'>GH-3467</a>] - Implement `read_feather`
* [<a href='https://github.com/apache/sedona/issues/3370'>GH-3370</a>] - Add distributed `simplify_coverage` for GeoSeries and GeoDataFrame, using reliable Spark checkpoints
* [<a href='https://github.com/apache/sedona/issues/3388'>GH-3388</a>] - Add distributed coordinate `transform` for GeoSeries and GeoDataFrame with batch-local callbacks

### Bug Fixes

#### Sedona SQL

* [<a href='https://github.com/apache/sedona/issues/3267'>GH-3267</a>] - Preserve recoverable geometry dimensions
* [<a href='https://github.com/apache/sedona/issues/3329'>GH-3329</a>] - Preserve the dimensions of empty Points, LineStrings and Polygons
* [<a href='https://github.com/apache/sedona/issues/3369'>GH-3369</a>] - Preserve declared coordinate layouts through serialization, file readers and WKB output, and keep empty components in `ST_SetSRID`
* [<a href='https://github.com/apache/sedona/issues/3486'>GH-3486</a>] - Keep the Z or M dimension of WKT tagged Z, M or ZM even when its values are all NaN
* [<a href='https://github.com/apache/sedona/issues/3359'>GH-3359</a>] - Return 2D results from `ST_NDims`, `ST_CoordDim` and `ST_Zmflag` for empty geometries instead of throwing
* [<a href='https://github.com/apache/sedona/issues/3440'>GH-3440</a>] - Return `NULL` or `false` instead of throwing for empty geometries in spheroid and sphere distance
* [<a href='https://github.com/apache/sedona/issues/3570'>GH-3570</a>] - Fix `ST_AsGeoJSON` for empty points and GeoJSON reading of empty geometries
* [<a href='https://github.com/apache/sedona/issues/3576'>GH-3576</a>] - Return `false` from `ST_IsClosed` for empty geometries and check collection members
* [<a href='https://github.com/apache/sedona/issues/3662'>GH-3662</a>] - Return `NULL` from `ST_LongestLine` and `ST_MaxDistance` for an empty geometry
* [<a href='https://github.com/apache/sedona/issues/3564'>GH-3564</a>] - Report a geometry as invalid when the validator throws
* [<a href='https://github.com/apache/sedona/issues/3464'>GH-3464</a>] - Interpolate `ST_AddMeasure` using cumulative lengths
* [<a href='https://github.com/apache/sedona/issues/3519'>GH-3519</a>] - Interpolate `ST_InterpolatePoint` measures within the closest segment
* [<a href='https://github.com/apache/sedona/issues/3551'>GH-3551</a>] - Fix `ST_Force3DM` and `ST_Force4D` for XYZM input and mixed-dimension collections
* [<a href='https://github.com/apache/sedona/issues/3548'>GH-3548</a>] - Fix `ST_Force4D` thread safety
* [<a href='https://github.com/apache/sedona/issues/3590'>GH-3590</a>] - Fix the `ST_RemoveRepeatedPoints` tolerance for MultiPoints
* [<a href='https://github.com/apache/sedona/issues/3666'>GH-3666</a>] - Make `ST_RemoveRepeatedPoints` thread-safe
* [<a href='https://github.com/apache/sedona/issues/3592'>GH-3592</a>] - Stop envelope polygons and 3D `ST_Expand` polygons from sharing their closing coordinate
* [<a href='https://github.com/apache/sedona/issues/3588'>GH-3588</a>] - Write WKT and EWKT coordinates with every digit needed to read them back
* [<a href='https://github.com/apache/sedona/issues/3472'>GH-3472</a>] - Fix NaN from `ST_Transform` for NAD27 EPSG codes
* [<a href='https://github.com/apache/sedona/issues/3276'>GH-3276</a>] - Stop the straight skeleton from flooding stderr on rasterized outlines
* [<a href='https://github.com/apache/sedona/issues/3682'>GH-3682</a>] - Prevent `ST_GeneratePoints` from hanging on polygons without an interior. It returns `NULL` for an empty polygon and raises an error when asked to generate points in a nonempty polygon with zero area
* [<a href='https://github.com/apache/sedona/issues/3684'>GH-3684</a>], [<a href='https://github.com/apache/sedona/issues/3686'>GH-3686</a>] - Return `NULL` from `ST_3DDistance`, `ST_AsGML` and `ST_AsKML` for empty geometries
* [<a href='https://github.com/apache/sedona/issues/3688'>GH-3688</a>] - Return an empty measured line from `ST_AddMeasure` for an empty line
* [<a href='https://github.com/apache/sedona/issues/3692'>GH-3692</a>], [<a href='https://github.com/apache/sedona/issues/3696'>GH-3696</a>] - Preserve the input SRID in `ST_LabelPoint` and `ST_Envelope_Agg`. The aggregate returns SRID 0 for mixed SRIDs
* [<a href='https://github.com/apache/sedona/issues/3698'>GH-3698</a>], [<a href='https://github.com/apache/sedona/issues/3725'>GH-3725</a>] - Read GML `MultiGeometry` elements in `ST_GeomFromGML` and preserve the SRID of geometries derived from `ST_GeomFromGML` and `ST_GeogToGeometry`
* [<a href='https://github.com/apache/sedona/issues/3706'>GH-3706</a>], [<a href='https://github.com/apache/sedona/issues/3708'>GH-3708</a>] - Split lines at existing vertices in `ST_Split` and ignore points outside horizontal segments
* [<a href='https://github.com/apache/sedona/issues/3718'>GH-3718</a>], [<a href='https://github.com/apache/sedona/issues/3721'>GH-3721</a>] - Handle line collections containing `MultiLineString` values and polygonal `GeometryCollection` blades in `ST_Split`
* [<a href='https://github.com/apache/sedona/issues/3713'>GH-3713</a>], [<a href='https://github.com/apache/sedona/issues/3716'>GH-3716</a>] - Keep the M range in `ST_BoundingDiagonal` and interpolate M for vertices added by `ST_Segmentize`
* [<a href='https://github.com/apache/sedona/issues/3727'>GH-3727</a>] - Measure the extent across the date line in `ST_BestSRID` even when a geometry is split at the date line
* [<a href='https://github.com/apache/sedona/issues/3729'>GH-3729</a>], [<a href='https://github.com/apache/sedona/issues/3735'>GH-3735</a>] - Reject nonempty inputs without an M dimension in `ST_LocateAlong` while accepting measured coordinates with `NaN` values
* [<a href='https://github.com/apache/sedona/issues/3731'>GH-3731</a>] - Prevent `ST_DistanceSphere` from returning `NaN` for antipodal points
* [<a href='https://github.com/apache/sedona/issues/3742'>GH-3742</a>] - Skip empty polygons in `ST_TriangulatePolygon`
* [<a href='https://github.com/apache/sedona/issues/3745'>GH-3745</a>] - Skip empty points and polygons in `ST_H3CellIDs`
* [<a href='https://github.com/apache/sedona/issues/3755'>GH-3755</a>] - Return `NULL` from `ST_Azimuth` when either point is empty
* [<a href='https://github.com/apache/sedona/issues/3759'>GH-3759</a>] - Skip empty points in measured multipoints passed to `ST_LocateAlong`
* [<a href='https://github.com/apache/sedona/issues/3761'>GH-3761</a>] - Fix `ST_BingTileCellIDs` for points and lines on tile boundaries
* [<a href='https://github.com/apache/sedona/pull/3809'>PR-3809</a>] - Fix `ST_GeometricMedian` returning the wrong location when more than half the input points coincide

#### Spatial Joins

* [<a href='https://github.com/apache/sedona/pull/3701'>PR-3701</a>], [<a href='https://github.com/apache/sedona/pull/3719'>PR-3719</a>] - Fix Spark vector joins that failed without the GeoTools wrapper, including geography joins with `ST_Buffer`
* [<a href='https://github.com/apache/sedona/pull/3700'>PR-3700</a>] - Serialize spatial indexes when Spark loads JTS in a separate class loader
* [<a href='https://github.com/apache/sedona/issues/3398'>GH-3398</a>] - Keep extra predicates on broadcast and nested KNN joins
* [<a href='https://github.com/apache/sedona/issues/3449'>GH-3449</a>] - Give an empty query geometry no neighbors in planar KNN joins
* [<a href='https://github.com/apache/sedona/issues/3534'>GH-3534</a>] - Fix KNN input binding for computed geometry operands
* [<a href='https://github.com/apache/sedona/issues/3632'>GH-3632</a>] - Place an object once in each partition of a KNN join
* [<a href='https://github.com/apache/sedona/issues/3546'>GH-3546</a>] - Keep grouped join geometries separate on hash collisions
* [<a href='https://github.com/apache/sedona/issues/3533'>GH-3533</a>] - Preserve S2 semantics in geography distance joins
* [<a href='https://github.com/apache/sedona/issues/3154'>GH-3154</a>] - Find the area of a raster for a join from points along its outline, so joins find rasters around a pole or wider than 180 degrees

#### Raster

* [<a href='https://github.com/apache/sedona/issues/3120'>GH-3120</a>] - Fix rasterization at grid-aligned endpoints
* [<a href='https://github.com/apache/sedona/issues/3414'>GH-3414</a>] - Rasterize points by grid index and bound writes to the raster grid
* [<a href='https://github.com/apache/sedona/issues/3425'>GH-3425</a>] - Align rasterization boundary handling with GDAL's half-open cells
* [<a href='https://github.com/apache/sedona/issues/3255'>GH-3255</a>] - Walk line segments exactly: clipping, decimal grid lines and `allTouched` for lines
* [<a href='https://github.com/apache/sedona/issues/3322'>GH-3322</a>] - Burn a line without `allTouched` as GDAL does
* [<a href='https://github.com/apache/sedona/issues/3606'>GH-3606</a>] - Give each polygon edge its own scanlines and keep every intercept of a scanline
* [<a href='https://github.com/apache/sedona/issues/3469'>GH-3469</a>] - Rasterize each polygon ring separately in the viz utilities
* [<a href='https://github.com/apache/sedona/issues/1272'>GH-1272</a>] - Return the containing pixel from `ST_Pixelize` for sub-pixel geometries
* [<a href='https://github.com/apache/sedona/issues/3639'>GH-3639</a>] - `RS_Clip` tests the geometry that it rasterizes
* [<a href='https://github.com/apache/sedona/issues/3323'>GH-3323</a>], [<a href='https://github.com/apache/sedona/issues/3155'>GH-3155</a>] - Compare a point with a raster in the raster's CRS, also when the two are on different datums
* [<a href='https://github.com/apache/sedona/issues/3153'>GH-3153</a>] - The raster predicates do not take a missing CRS for WGS84
* [<a href='https://github.com/apache/sedona/issues/3657'>GH-3657</a>] - `RS_ZonalStats`, `RS_Value` and `RS_SetValues` work on a raster whose CRS has no EPSG code
* [<a href='https://github.com/apache/sedona/issues/3395'>GH-3395</a>] - Extrapolate out-of-grid coordinates in `RS_PixelAsPoint`
* [<a href='https://github.com/apache/sedona/issues/3245'>GH-3245</a>] - Fix the `RS_AsCOG` `ArrayIndexOutOfBoundsException` for byte-band rasters
* [<a href='https://github.com/apache/sedona/issues/3311'>GH-3311</a>] - Make `RS_SetBandNoDataValue` honor `NULL` to remove a band's no-data value in Spark SQL
* [<a href='https://github.com/apache/sedona/issues/3330'>GH-3330</a>] - Preserve the other raster bands when replacing no-data values
* [<a href='https://github.com/apache/sedona/issues/3367'>GH-3367</a>] - Write the band no-data value, NaN included, to GeoTIFF and COG output
* [<a href='https://github.com/apache/sedona/issues/3433'>GH-3433</a>] - Write GeoTIFF and COG outputs in little endian byte order
* [<a href='https://github.com/apache/sedona/issues/3320'>GH-3320</a>] - Raise an error on unknown resample algorithm names
* [<a href='https://github.com/apache/sedona/issues/3443'>GH-3443</a>] - Merge the JAI-EXT registry files when shading GeoTools
* [<a href='https://github.com/apache/sedona/issues/3675'>GH-3675</a>] - Reject a reference raster in another CRS in `RS_Resample` even when both SRIDs are 0
* [<a href='https://github.com/apache/sedona/issues/3694'>GH-3694</a>] - Preserve the raster's SRID on the point returned by `RS_RasterToWorldCoord`

#### Data Sources

* [<a href='https://github.com/apache/sedona/issues/3383'>GH-3383</a>] - Preserve GeoParquet XYZ layouts and document M conversion
* [<a href='https://github.com/apache/sedona/issues/3560'>GH-3560</a>] - Read the X and Y bounds of a GeoParquet bbox that has Z or M bounds
* [<a href='https://github.com/apache/sedona/issues/3568'>GH-3568</a>] - Read a GeoParquet file without geometries in a column next to files that state its CRS
* [<a href='https://github.com/apache/sedona/issues/3352'>GH-3352</a>], [<a href='https://github.com/apache/sedona/issues/3409'>GH-3409</a>], [<a href='https://github.com/apache/sedona/issues/3502'>GH-3502</a>] - Read NULL GeoPackage values of every type as null
* [<a href='https://github.com/apache/sedona/issues/3421'>GH-3421</a>] - Read shapefiles whose `.shx` content lengths do not match the `.shp` record headers
* [<a href='https://github.com/apache/sedona/issues/3277'>GH-3277</a>] - Avoid duplicate STAC datetime filters
* [<a href='https://github.com/apache/sedona/issues/3283'>GH-3283</a>], [<a href='https://github.com/apache/sedona/issues/3286'>GH-3286</a>] - Honor `max_items` in STAC client searches with bbox and datetime filters, including multi-bbox searches
* [<a href='https://github.com/apache/sedona/issues/3290'>GH-3290</a>] - Push down bbox and datetime for uncapped STAC client searches
* [<a href='https://github.com/apache/sedona/issues/3612'>GH-3612</a>] - Read the X and Y bounds of a STAC collection extent that has an elevation
* [<a href='https://github.com/apache/sedona/issues/3554'>GH-3554</a>] - Use signature matching to select `checkAndGlobPathIfNecessary`
* [<a href='https://github.com/apache/sedona/issues/3690'>GH-3690</a>] - Fix serialization failures when filtering Parquet geography columns in Spark
* [<a href='https://github.com/apache/sedona/pull/3719'>PR-3719</a>] - Read the SRID from a shapefile's `.prj` file without GeoTools when proj4sedona recognizes the EPSG code

#### Python

* [<a href='https://github.com/apache/sedona/issues/3260'>GH-3260</a>] - Preserve M and ZM in Python `GeometryUDT` serialization
* [<a href='https://github.com/apache/sedona/issues/3393'>GH-3393</a>] - Preserve empty multipart geometry members during Python deserialization, including empty MultiPoint members with newer GEOS versions
* [<a href='https://github.com/apache/sedona/issues/3532'>GH-3532</a>] - Fix Python geography SQL serialization
* [<a href='https://github.com/apache/sedona/issues/3628'>GH-3628</a>] - Look up the SRIDs that PySpark 4.2 lacks in the JVM registry
* [<a href='https://github.com/apache/sedona/issues/3351'>GH-3351</a>] - Preserve generated GeoArrow column names
* [<a href='https://github.com/apache/sedona/issues/3535'>GH-3535</a>] - Preserve geometry column order in GeoArrow schema inference
* [<a href='https://github.com/apache/sedona/issues/3651'>GH-3651</a>] - Evaluate computed arguments of the statistics functions into their own columns
* [<a href='https://github.com/apache/sedona/issues/3517'>GH-3517</a>] - Complete the GeoStats type annotations and legacy compatibility re-exports

#### GeoPandas API

* [<a href='https://github.com/apache/sedona/issues/3269'>GH-3269</a>] - Warn when `geom_equals` or `geom_equals_exact` compares geometry operands with mismatched CRSs
* [<a href='https://github.com/apache/sedona/issues/3271'>GH-3271</a>] - Preserve per-column CRS state in distributed GeoPandas constructors and select `geometry` or the sole geometry column as active on file reads
* [<a href='https://github.com/apache/sedona/issues/3293'>GH-3293</a>] - Prevent `GeoDataFrame` construction from mutating caller-owned GeoPandas geometry columns
* [<a href='https://github.com/apache/sedona/issues/3306'>GH-3306</a>] - Defer GeoSeries fillna index validation and reuse its distributed alignment
* [<a href='https://github.com/apache/sedona/issues/3307'>GH-3307</a>] - Preserve left-index and null-value semantics when `GeoSeries.fillna` uses another GeoSeries
* [<a href='https://github.com/apache/sedona/issues/3333'>GH-3333</a>] - Handle leading nulls in local GeoSeries construction
* [<a href='https://github.com/apache/sedona/issues/3375'>GH-3375</a>] - Write the frame's CRS when saving GeoParquet
* [<a href='https://github.com/apache/sedona/issues/3124'>GH-3124</a>] - Preserve GeoSeries indexes in `to_geoframe`
* [<a href='https://github.com/apache/sedona/issues/3620'>GH-3620</a>] - Explode the geometry column that is named in `GeoDataFrame.explode`
* [<a href='https://github.com/apache/sedona/issues/3495'>GH-3495</a>] - Fix the `buffer` docs, the `read_file` warning and the `from_wkt` and `from_wkb` arguments

#### SedonaFlink and Snowflake

* [<a href='https://github.com/apache/sedona/issues/3669'>GH-3669</a>] - Stop Flink functions from changing the column they read
* [<a href='https://github.com/apache/sedona/issues/3453'>GH-3453</a>] - Return `NULL` from Snowflake `ST_Distance` and `ST_HausdorffDistance` for empty geometries
* [<a href='https://github.com/apache/sedona/issues/3704'>GH-3704</a>] - Preserve the input SRID in Snowflake `ST_DumpPoints` and `ST_MinimumBoundingRadius`

#### Build

* [<a href='https://github.com/apache/sedona/issues/3784'>GH-3784</a>] - Fix a Windows build failure caused by backslashes in generated Java source comments

### Improvements

* [<a href='https://github.com/apache/sedona/issues/3609'>GH-3609</a>] - Upgrade GeoTools to 33.7 and geotools-wrapper to 2.0.0-33.7
* [<a href='https://github.com/apache/sedona/pull/3719'>PR-3719</a>] - Upgrade proj4sedona to 0.1.10. Spark RDD range and KNN queries and geometry subdivision work without GeoTools
* [<a href='https://github.com/apache/sedona/issues/3680'>GH-3680</a>] - Document `ST_GeogFromText` and `ST_GeogCollFromText` for Spark
* [<a href='https://github.com/apache/sedona/issues/3539'>GH-3539</a>] - Bump Guava from 33.4.7-jre to 33.7.2-jre
* [<a href='https://github.com/apache/sedona/issues/3298'>GH-3298</a>] - Bump GraphFrames from 0.11.0 to 0.12.2
* [<a href='https://github.com/apache/sedona/issues/3545'>GH-3545</a>] - Store ISO WKB in GeoParquet files
* [<a href='https://github.com/apache/sedona/issues/2409'>GH-2409</a>] - Clip zonal statistics to the window of the geometry
* [<a href='https://github.com/apache/sedona/issues/1776'>GH-1776</a>] - Report oversized raster values with tiling guidance
* [<a href='https://github.com/apache/sedona/issues/3411'>GH-3411</a>] - Give a clear error when GeoParquet has no input files to read
* [<a href='https://github.com/apache/sedona/issues/3436'>GH-3436</a>] - Fail a GeoParquet write without a geometry column before launching tasks
* [<a href='https://github.com/apache/sedona/issues/3477'>GH-3477</a>] - Export only the module's own functions from the Python DataFrame API modules
* [<a href='https://github.com/apache/sedona/issues/1764'>GH-1764</a>] - Document Spark Connect server setup
* [<a href='https://github.com/apache/sedona/issues/1781'>GH-1781</a>] - Document parameterized spatial SQL queries
* [<a href='https://github.com/apache/sedona/issues/1024'>GH-1024</a>] - Add Sedona R instructions to the AWS EMR setup page
* [<a href='https://github.com/apache/sedona/issues/2009'>GH-2009</a>] - Explain the Python optional dependencies and install extras
* [<a href='https://github.com/apache/sedona/issues/3488'>GH-3488</a>], [<a href='https://github.com/apache/sedona/issues/3490'>GH-3490</a>], [<a href='https://github.com/apache/sedona/issues/3493'>GH-3493</a>] - Document every parameter of the Python DataFrame, GeoPandas, STAC, raster and GeoArrow APIs
* Add a GeoPandas API coverage reference page
* [<a href='https://github.com/apache/sedona/issues/2426'>GH-2426</a>] - Add a branded documentation 404 page
* [<a href='https://github.com/apache/sedona/issues/3004'>GH-3004</a>] - Publish sitemaps at documentation language roots
* [<a href='https://github.com/apache/sedona/issues/1328'>GH-1328</a>] - Add Open Graph and Twitter Card meta tags to the documentation website
* [<a href='https://github.com/apache/sedona/pull/3769'>PR-3769</a>] - Handle SQL `NULL` arguments consistently across scalar functions and generate checks for empty geometry inputs
* [<a href='https://github.com/apache/sedona/issues/3781'>GH-3781</a>] - Replace the `ST_GeometricMedian` implementation and the shapefile reader's DBF string decoder
* [<a href='https://github.com/apache/sedona/pull/3783'>PR-3783</a>] - Include third-party licenses and notices in the shaded Spark JARs and add `LICENSE` and `NOTICE` to the binary archive
* [<a href='https://github.com/apache/sedona/pull/3792'>PR-3792</a>] - Exclude PH-tree and unused classes with LGPL or proprietary license headers from the shaded JARs
* [<a href='https://github.com/apache/sedona/pull/3808'>PR-3808</a>] - Use reproducible synthetic data for the OpenStreetMap PBF reader tests and point-of-interest examples

## Sedona 1.9.1

Sedona 1.9.1 is compiled against:

- **Spark**: 3.4, 3.5, 4.0, 4.1
- **Flink**: 1.19
- **Snowflake**: 7+

**Java Requirements:**

- Spark 3.4 & 3.5: Java 11
- Spark 4.0 & 4.1: Java 17

This is a minor release that includes bug fixes, new features, and improvements.

### New Contributors

* @ThomasDekeyser made their first contribution in https://github.com/apache/sedona/pull/2902
* @omribz156 made their first contribution in https://github.com/apache/sedona/pull/2962
* @thuantip made their first contribution in https://github.com/apache/sedona/pull/2995
* @Herrtian made their first contribution in https://github.com/apache/sedona/pull/2994
* @oglego made their first contribution in https://github.com/apache/sedona/pull/3018
* @ShiroKSH made their first contribution in https://github.com/apache/sedona/pull/3107
* @JakobMiksch made their first contribution in https://github.com/apache/sedona/pull/3117
* @lntutor made their first contribution in https://github.com/apache/sedona/pull/3221

### Highlights

* [X] [<a href='https://github.com/apache/sedona/issues/2830'>GH-2830</a>] - Geography type support across core SQL functions (ST_Intersects, ST_Within, ST_DWithin, ST_Contains, ST_Equals, ST_Area, ST_Length, ST_Centroid, ST_Buffer, ST_Intersection, ST_MakeLine, and more) with broadcast spatial join support
* [X] [<a href='https://github.com/apache/sedona/issues/2877'>GH-2877</a>], [<a href='https://github.com/apache/sedona/issues/2973'>GH-2973</a>] - New Box2D and Box3D types with constructors, accessors, predicates, aggregates, spatial join support, and Parquet row-group filter pushdown
* [X] [<a href='https://github.com/apache/sedona/issues/2824'>GH-2824</a>] - Add geotiff.metadata data source for reading GeoTIFF file metadata without loading raster bands
* [X] [<a href='https://github.com/apache/sedona/issues/3115'>GH-3115</a>] - Add netcdf.metadata data source for NetCDF file metadata, including CF grid mapping to CRS translation
* [X] [<a href='https://github.com/apache/sedona/issues/2809'>GH-2809</a>] - Support distance joins for raster predicates
* [X] [<a href='https://issues.apache.org/jira/browse/SEDONA-756'>SEDONA-756</a>] - Raster Python UDFs: build and return rasters directly from Python UDFs with full metadata preservation via raster serde and with_bands(), replacing the now-deprecated RS_MapAlgebra
* [X] [<a href='https://github.com/apache/sedona/issues/3058'>GH-3058</a>] - Geography and Box3D support in SedonaFlink
* [X] Distributed GeoPandas API expansion: dissolve, clip, cx, affine transformations, concave_hull, and many more GeoSeries methods
* [X] [<a href='https://github.com/apache/sedona/issues/2867'>GH-2867</a>] - Chinese (中文) translation of the documentation website

### New Features

#### Geography Type

* [<a href='https://github.com/apache/sedona/issues/2830'>GH-2830</a>] - Improve Geography query support in the SQL engine (core dual-dispatch infrastructure)
* [<a href='https://github.com/apache/sedona/issues/2830'>GH-2830</a>] - Add Geography support for ST_Intersects, ST_Within, ST_DWithin, ST_Equals, ST_Area, ST_Length, ST_Centroid, ST_Buffer, ST_NumGeometries, ST_GeometryType, and ST_AsText
* [<a href='https://github.com/apache/sedona/issues/2830'>GH-2830</a>] - Add broadcast spatial-join support for the Geography type
* [<a href='https://github.com/apache/sedona/issues/3175'>GH-3175</a>] - Add Geography support for ST_Intersection
* [<a href='https://github.com/apache/sedona/issues/3176'>GH-3176</a>] - Add Geography support for convex hull and collection functions
* [<a href='https://github.com/apache/sedona/issues/3177'>GH-3177</a>] - Add Geography support for ST_MakeLine
* [<a href='https://github.com/apache/sedona/issues/3179'>GH-3179</a>] - Add Geography support for ST_X and ST_Y

#### Box2D and Box3D Types

* [<a href='https://github.com/apache/sedona/issues/2877'>GH-2877</a>] - Add Box2D type and Box2DUDT
* [<a href='https://github.com/apache/sedona/issues/2881'>GH-2881</a>], [<a href='https://github.com/apache/sedona/issues/2883'>GH-2883</a>], [<a href='https://github.com/apache/sedona/issues/2885'>GH-2885</a>] - Add ST_Box2D, ST_MakeBox2D, ST_GeomFromBox2D, and ST_AsText(box2d)
* [<a href='https://github.com/apache/sedona/issues/2884'>GH-2884</a>] - Add ST_Extent aggregate (returns Box2D)
* [<a href='https://github.com/apache/sedona/issues/2882'>GH-2882</a>] - Overload ST_XMin/XMax/YMin/YMax for Box2D
* [<a href='https://github.com/apache/sedona/issues/2925'>GH-2925</a>] - Add ST_Expand(box2d, ...) overloads
* [<a href='https://github.com/apache/sedona/issues/2926'>GH-2926</a>], [<a href='https://github.com/apache/sedona/issues/2939'>GH-2939</a>] - Add ST_BoxIntersects and ST_BoxContains with spatial join support
* [<a href='https://github.com/apache/sedona/issues/2938'>GH-2938</a>] - Push down ST_BoxIntersects / ST_BoxContains via Parquet row-group statistics
* [<a href='https://github.com/apache/sedona/issues/2886'>GH-2886</a>] - Recognize Box2D columns as GeoParquet bbox covering columns
* [<a href='https://github.com/apache/sedona/issues/2927'>GH-2927</a>] - Add geometry ↔ Box2D Catalyst cast
* [<a href='https://github.com/apache/sedona/issues/2971'>GH-2971</a>] - Add ST_DWithin(Box2D, Box2D, distance) overload
* [<a href='https://github.com/apache/sedona/issues/2887'>GH-2887</a>] - Box2D DataFrame API and Python bindings
* [<a href='https://github.com/apache/sedona/issues/2973'>GH-2973</a>] - Box3D foundation: value class, UDT, Catalyst plumbing, constructors (ST_Box3D, ST_3DMakeBox), and accessors
* [<a href='https://github.com/apache/sedona/issues/2983'>GH-2983</a>] - Box3D SQL parser keyword and Geometry → Box3D cast resolution
* [<a href='https://github.com/apache/sedona/issues/3012'>GH-3012</a>], [<a href='https://github.com/apache/sedona/issues/3027'>GH-3027</a>] - Box3D predicates consolidated into ST_Intersects / ST_Contains
* [<a href='https://github.com/apache/sedona/issues/3024'>GH-3024</a>] - Add ST_3DDWithin 3D distance-within predicate
* [<a href='https://github.com/apache/sedona/issues/3013'>GH-3013</a>] - Add ST_3DExtent aggregate
* [<a href='https://github.com/apache/sedona/issues/3031'>GH-3031</a>], [<a href='https://github.com/apache/sedona/issues/3034'>GH-3034</a>] - Spatial join planner: index Box3D predicates and ST_3DDWithin distance joins
* [<a href='https://github.com/apache/sedona/issues/3021'>GH-3021</a>] - Python Box3DType UDT bindings

#### SedonaFlink

* [<a href='https://github.com/apache/sedona/issues/3058'>GH-3058</a>] - Add GeographyTypeSerializer to SedonaFlink
* [<a href='https://github.com/apache/sedona/issues/3061'>GH-3061</a>] - Add geography constructors to SedonaFlink
* [<a href='https://github.com/apache/sedona/issues/3073'>GH-3073</a>] - Add geography support to SedonaFlink measurement and output functions
* [<a href='https://github.com/apache/sedona/issues/3075'>GH-3075</a>] - Add geography support to SedonaFlink spatial predicates
* [<a href='https://github.com/apache/sedona/issues/3179'>GH-3179</a>] - Add Flink Geography support for ST_X and ST_Y
* [<a href='https://github.com/apache/sedona/issues/2888'>GH-2888</a>] - Flink bindings for Box2D
* [<a href='https://github.com/apache/sedona/issues/3036'>GH-3036</a>], [<a href='https://github.com/apache/sedona/issues/3039'>GH-3039</a>], [<a href='https://github.com/apache/sedona/issues/3042'>GH-3042</a>] - Flink Box3D support: serializer, constructors, accessors, ST_AsText, ST_3DExtent, and predicates including ST_3DDWithin

#### Data Sources

* [<a href='https://github.com/apache/sedona/issues/2824'>GH-2824</a>] - Add geotiff.metadata data source for GeoTIFF file metadata
* [<a href='https://github.com/apache/sedona/issues/3115'>GH-3115</a>] - Add netcdf.metadata data source for NetCDF file metadata
* [<a href='https://github.com/apache/sedona/issues/3121'>GH-3121</a>] - Translate CF grid mapping parameters to CRS in netcdf.metadata
* [<a href='https://issues.apache.org/jira/browse/SEDONA-753'>SEDONA-753</a>] - Add eo:cloud_cover and eo:snow_cover STAC extensions to the STAC reader

#### Spark SQL

* [<a href='https://github.com/apache/sedona/issues/2809'>GH-2809</a>] - Support distance joins for raster predicates
* [<a href='https://issues.apache.org/jira/browse/SEDONA-756'>SEDONA-756</a>] - Raster Python serde and with_bands() support for building rasters in Python UDFs
* [<a href='https://github.com/apache/sedona/issues/2979'>GH-2979</a>] - ST_Split: support puntal input (Point, MultiPoint)
* [<a href='https://github.com/apache/sedona/issues/3218'>GH-3218</a>] - Support integer values in Moran's I

#### GeoPandas API

* [<a href='https://github.com/apache/sedona/issues/2527'>GH-2527</a>] - Implement GeoSeries.concave_hull
* [<a href='https://github.com/apache/sedona/issues/3017'>GH-3017</a>], [<a href='https://github.com/apache/sedona/issues/3051'>GH-3051</a>], [<a href='https://github.com/apache/sedona/issues/3134'>GH-3134</a>], [<a href='https://github.com/apache/sedona/issues/3143'>GH-3143</a>], [<a href='https://github.com/apache/sedona/issues/3147'>GH-3147</a>] - Implement distributed affine transformations: rotate, translate, affine_transform, scale, and skew
* [<a href='https://github.com/apache/sedona/issues/3180'>GH-3180</a>] - Implement distributed cx and clip APIs
* [<a href='https://github.com/apache/sedona/issues/3181'>GH-3181</a>] - Implement distributed dissolve and tools.collect
* [<a href='https://github.com/apache/sedona/issues/2385'>GH-2385</a>], [<a href='https://github.com/apache/sedona/issues/3168'>GH-3168</a>], [<a href='https://github.com/apache/sedona/issues/3169'>GH-3169</a>] - Implement GeoSeries is_ccw, interiors, and orient_polygons
* [<a href='https://github.com/apache/sedona/issues/3156'>GH-3156</a>], [<a href='https://github.com/apache/sedona/issues/3157'>GH-3157</a>], [<a href='https://github.com/apache/sedona/issues/3158'>GH-3158</a>], [<a href='https://github.com/apache/sedona/issues/3162'>GH-3162</a>], [<a href='https://github.com/apache/sedona/issues/3163'>GH-3163</a>], [<a href='https://github.com/apache/sedona/issues/3164'>GH-3164</a>] - Implement additional distributed GeoSeries geometry methods
* [<a href='https://github.com/apache/sedona/issues/3196'>GH-3196</a>] - Add distributed sampling, point construction, and serialization
* [<a href='https://github.com/apache/sedona/issues/3204'>GH-3204</a>] - Complete maximum-circle, dwithin-distance, and Voronoi-extent parity
* [<a href='https://github.com/apache/sedona/issues/3189'>GH-3189</a>] - Preserve CRS metadata without geometry SRIDs

### Bug Fixes

* [<a href='https://github.com/apache/sedona/issues/2830'>GH-2830</a>] - Fix S2 Geography WKB writer to emit OGC-conformant polygon closure
* [<a href='https://github.com/apache/sedona/issues/3203'>GH-3203</a>] - Preserve Geography coordinates and polygon ring semantics
* [<a href='https://github.com/apache/sedona/issues/3201'>GH-3201</a>] - Preserve empty Geography envelopes
* [<a href='https://github.com/apache/sedona/issues/3202'>GH-3202</a>] - Handle empty Geography inputs in ST_MakeLine
* [<a href='https://github.com/apache/sedona/issues/2901'>GH-2901</a>] - Fix ST_BestSRID logic for geometries near the poles
* [<a href='https://github.com/apache/sedona/issues/2857'>GH-2857</a>] - Fix ST_S2CellIDs under-covering planar polygons along non-meridional edges
* [<a href='https://github.com/apache/sedona/issues/3044'>GH-3044</a>] - Fix aggregate function registration in sessions cloned from FunctionRegistry.builtin
* [<a href='https://github.com/apache/sedona/issues/2880'>GH-2880</a>] - Omit bbox in GeoParquet metadata for empty files
* [<a href='https://github.com/apache/sedona/issues/3150'>GH-3150</a>] - Preserve GeoParquet CRS metadata
* [<a href='https://github.com/apache/sedona/issues/3126'>GH-3126</a>] - Fix STAC temporal pushdown and pagination
* [<a href='https://github.com/apache/sedona/issues/3110'>GH-3110</a>] - Fix STAC Client.search(datetime="YYYY-mm") raising TypeError
* [<a href='https://github.com/apache/sedona/issues/3128'>GH-3128</a>] - Fix geotiff.metadata partition values, scan identity, and option handling
* [<a href='https://github.com/apache/sedona/issues/3131'>GH-3131</a>] - Align glob and directory-glob path handling in the raster metadata data sources
* [<a href='https://github.com/apache/sedona/issues/3089'>GH-3089</a>] - Fix empty-envelope false candidate and RS_DWithin EXPLAIN label in raster distance join
* [<a href='https://github.com/apache/sedona/issues/3111'>GH-3111</a>] - Fix scanline x-intercepts on rasters with non-square pixels
* [<a href='https://github.com/apache/sedona/issues/3112'>GH-3112</a>] - RS_AsRaster fills uncovered pixels with noDataValue
* [<a href='https://github.com/apache/sedona/issues/3118'>GH-3118</a>] - Rasterize line segments by exact cell traversal instead of fixed-step sampling
* [<a href='https://github.com/apache/sedona/issues/3216'>GH-3216</a>] - Transform geometry before rasterization
* [<a href='https://issues.apache.org/jira/browse/SEDONA-754'>SEDONA-754</a>] - Make rasterization orientation-agnostic by supporting positive scaleY
* [<a href='https://issues.apache.org/jira/browse/SEDONA-751'>SEDONA-751</a>] - Fix RS_Interpolate band index and noDataValue handling
* [<a href='https://issues.apache.org/jira/browse/SEDONA-752'>SEDONA-752</a>] - Fix NullPointerException from deep traversal beyond GeoJSON geometry level
* [<a href='https://github.com/apache/sedona/issues/3166'>GH-3166</a>] - Resolve raster sample positions the way Java AWT does in the Python raster reader
* [<a href='https://github.com/apache/sedona/issues/3171'>GH-3171</a>], [<a href='https://github.com/apache/sedona/issues/3172'>GH-3172</a>] - Fix empty polygon orientation and GeoSeries skew flags in GeoPandas
* [<a href='https://github.com/apache/sedona/issues/3046'>GH-3046</a>] - Flink ST_DWithin: propagate NULL arguments instead of NullPointerException

### Improvements

* [<a href='https://github.com/apache/sedona/issues/3214'>GH-3214</a>] - Deprecate RS_MapAlgebra in favour of Python UDFs
* [<a href='https://github.com/apache/sedona/issues/2617'>GH-2617</a>] - Reorder raster function signatures
* [<a href='https://github.com/apache/sedona/issues/3095'>GH-3095</a>] - Exclude the entire Scala toolchain from shaded jars
* [<a href='https://github.com/apache/sedona/issues/3161'>GH-3161</a>] - Upgrade proj4sedona to 0.1.6
* [<a href='https://github.com/apache/sedona/issues/3137'>GH-3137</a>] - Bump jt-jiffle from 1.1.24 to 1.1.31
* [<a href='https://github.com/apache/sedona/issues/2867'>GH-2867</a>] - Chinese (中文) translation of the documentation website
* [<a href='https://github.com/apache/sedona/issues/2700'>GH-2700</a>] - Refresh docker example notebooks with five end-to-end use cases
* [<a href='https://github.com/apache/sedona/issues/2804'>GH-2804</a>] - Raster tutorial: end-to-end running example with visuals
* [<a href='https://github.com/apache/sedona/issues/3048'>GH-3048</a>] - Box3D SQL reference pages with isometric diagrams
* [<a href='https://github.com/apache/sedona/issues/2869'>GH-2869</a>] - Update Glue docs for Sedona 1.8+ (Glue 5.0, Spark 3.5)

## Sedona 1.9.0

Sedona 1.9.0 is compiled against:

- **Spark**: 3.4, 3.5, 4.0, 4.1
- **Flink**: 1.19
- **Snowflake**: 7+

**Java Requirements:**

- Spark 3.4 & 3.5: Java 11
- Spark 4.0 & 4.1: Java 17

This is a major release that includes bug fixes, new features, and improvements.

### New Contributors

* @piyushka-ally made their first contribution in https://github.com/apache/sedona/pull/2771
* @Takch02 made their first contribution in https://github.com/apache/sedona/pull/2767
* @terry-blessing made their first contribution in https://github.com/apache/sedona/pull/2835

### Highlights

* [X] [<a href='https://github.com/apache/sedona/issues/2609'>GH-2609</a>] - Support Spark 4.1
* [X] [<a href='https://github.com/apache/sedona/issues/2610'>GH-2610</a>] - Integrate proj4sedona for CRS transformation, with full support for PROJJSON, PROJ strings, WKT2, and other CRS formats, plus grid file support for high-accuracy datum shifts
* [X] [<a href='https://github.com/apache/sedona/issues/1327'>GH-1327</a>] - Add Bing Tile functions
* [X] [<a href='https://github.com/apache/sedona/issues/908'>GH-908</a>] - Add ST_GeoHashNeighbors and ST_GeoHashNeighbor functions
* [X] [<a href='https://github.com/apache/sedona/issues/2652'>GH-2652</a>] - Add RS_AsCOG SQL function for Cloud Optimized GeoTiff output
* [X] [<a href='https://github.com/apache/sedona/issues/2674'>GH-2674</a>] - Add RS_SetCRS and RS_CRS for custom CRS string support
* [X] [<a href='https://github.com/apache/sedona/issues/2672'>GH-2672</a>] - Add a new raster data source reader that automatically tiles GeoTiffs to bypass Spark's 2GB record size limit and avoid OOM issues when loading single large rasters
* [X] [<a href='https://github.com/apache/sedona/issues/2646'>GH-2646</a>] - Auto-populate covering metadata for GeoParquet 1.1.0 writes
* [X] [<a href='https://github.com/apache/sedona/issues/2664'>GH-2664</a>] - GeoParquet writer utilizes geometry SRID to produce projjson CRS metadata
* [X] Multiple GeoPandas API improvements including clip_by_rect, shortest_line, offset_curve, minimum_clearance, and more
* [X] [<a href='https://github.com/apache/sedona/issues/2678'>GH-2678</a>] - SVG visual illustrations for SQL function documentation

### New Features

#### Core Features

* [<a href='https://github.com/apache/sedona/issues/2609'>GH-2609</a>] - Support Spark 4.1
* [<a href='https://github.com/apache/sedona/issues/2610'>GH-2610</a>] - Integrate proj4sedona for CRS transformation
* [<a href='https://github.com/apache/sedona/issues/1327'>GH-1327</a>] - Add Bing Tile functions
* [<a href='https://github.com/apache/sedona/issues/908'>GH-908</a>] - Add ST_GeoHashNeighbors and ST_GeoHashNeighbor functions
* [<a href='https://github.com/apache/sedona/issues/2799'>GH-2799</a>] - Add ST_OffsetCurve function
* [<a href='https://github.com/apache/sedona/issues/2798'>GH-2798</a>] - Add ST_ShortestLine function
* [<a href='https://github.com/apache/sedona/issues/2652'>GH-2652</a>] - Add RS_AsCOG SQL function for Cloud Optimized GeoTiff output
* [<a href='https://github.com/apache/sedona/issues/2674'>GH-2674</a>] - Add RS_SetCRS and RS_CRS for custom CRS string support
* [<a href='https://github.com/apache/sedona/issues/2672'>GH-2672</a>] - Add a new raster data source reader that can automatically tile GeoTiffs
* [<a href='https://github.com/apache/sedona/issues/2360'>GH-2360</a>] - Support fetching libpostal model data from HDFS/object store

#### GeoParquet

* [<a href='https://github.com/apache/sedona/issues/2646'>GH-2646</a>] - Auto-populate covering metadata for GeoParquet 1.1.0 writes
* [<a href='https://github.com/apache/sedona/issues/2376'>GH-2376</a>] - Preserve CRS SRID from GeoParquet metadata when reading geometries
* [<a href='https://github.com/apache/sedona/issues/2664'>GH-2664</a>] - GeoParquet writer utilizes geometry SRID to produce projjson CRS metadata

#### Data Source Readers

* [<a href='https://github.com/apache/sedona/issues/2760'>GH-2760</a>] - Extend OSM PBF reader to support additional metadata fields
* [<a href='https://issues.apache.org/jira/browse/SEDONA-729'>SEDONA-729</a>] - Add _metadata hidden column support for shapefile DataSource V2 reader
* [<a href='https://github.com/apache/sedona/issues/2651'>GH-2651</a>] - Add _metadata hidden column support for GeoPackage DataSource V2 reader

#### GeoPandas API

* [<a href='https://github.com/apache/sedona/issues/2230'>GH-2230</a>] - Implement GeoSeries.clip_by_rect
* [<a href='https://github.com/apache/sedona/issues/2230'>GH-2230</a>] - Implement GeoSeries.shortest_line and GeoSeries.offset_curve
* [<a href='https://github.com/apache/sedona/issues/2230'>GH-2230</a>] - Implement GeoSeries.minimum_clearance
* [<a href='https://github.com/apache/sedona/issues/2230'>GH-2230</a>] - Implement GeoSeries: reverse, normalize, representative_point
* [<a href='https://github.com/apache/sedona/issues/2725'>GH-2725</a>] - Implement GeoSeries: type, unary_union, delaunay_triangles, voronoi_polygons, disjoint, m
* [<a href='https://github.com/apache/sedona/issues/2709'>GH-2709</a>] - Implement GeoSeries: line_merge, count_coordinates, count_geometries, count_interior_rings, concave_hull, minimum_rotated_rectangle, exterior, extract_unique_points, remove_repeated_points
* [<a href='https://github.com/apache/sedona/issues/2731'>GH-2731</a>] - Implement GeoSeries: frechet_distance, hausdorff_distance, geom_equals, interpolate, project
* [<a href='https://github.com/apache/sedona/issues/2765'>GH-2765</a>] - Implement GeoSeries: relate_pattern, contains_properly, build_area, polygonize
* [<a href='https://github.com/apache/sedona/issues/2768'>GH-2768</a>] - Replace len(self)==0 with cheaper _is_empty() check in GeoSeries

### Bug Fixes

* [<a href='https://github.com/apache/sedona/issues/2781'>GH-2781</a>] - Fix EOFException in OSM PBF reader when file is split across partitions
* [<a href='https://github.com/apache/sedona/issues/2720'>GH-2720</a>], [<a href='https://github.com/apache/sedona/issues/2721'>GH-2721</a>], [<a href='https://github.com/apache/sedona/issues/2722'>GH-2722</a>], [<a href='https://github.com/apache/sedona/issues/2723'>GH-2723</a>] - Fix geometry function bugs
* [<a href='https://github.com/apache/sedona/issues/2702'>GH-2702</a>] - Fix ST_LineMerge returning empty collection for LineString input
* [<a href='https://github.com/apache/sedona/issues/2704'>GH-2704</a>] - Disable TransformNestedUDTParquet on Spark 4.1+
* [<a href='https://github.com/apache/sedona/issues/2640'>GH-2640</a>] - Simplify warning messages of SedonaContext.create()
* [<a href='https://github.com/apache/sedona/issues/2659'>GH-2659</a>] - Fix file-based readers on Databricks by using reflection for DataSource.checkAndGlobPathIfNecessary
* [<a href='https://github.com/apache/sedona/issues/2650'>GH-2650</a>] - Fix warning message when reading shapefiles from S3
* [<a href='https://github.com/apache/sedona/issues/2640'>GH-2640</a>] - Skip re-registration of functions in SedonaContext.create()
* [<a href='https://github.com/apache/sedona/issues/2608'>GH-2608</a>] - Fix RasterUDT JSON schema serialization for Delta/Parquet write
* [<a href='https://github.com/apache/sedona/issues/2407'>GH-2407</a>] - Auto-detect raster columns in SedonaUtils.display_image
* [<a href='https://github.com/apache/sedona/issues/1979'>GH-1979</a>] - Fix ST_Envelope and ST_Envelope_Aggr empty geometry handling
* [<a href='https://github.com/apache/sedona/issues/2373'>GH-2373</a>] - Fix ST_Azimuth returning 0.0 instead of null for identical points
* [<a href='https://github.com/apache/sedona/issues/1874'>GH-1874</a>] - Fix ST_XYMin/Max returning sentinel values for EMPTY geometries
* [<a href='https://github.com/apache/sedona/issues/2403'>GH-2403</a>] - SetSRID handle empty geometry types
* [<a href='https://github.com/apache/sedona/issues/2408'>GH-2408</a>] - RS_ZonalStats: fix incorrect 4-arg function signature
* [<a href='https://github.com/apache/sedona/issues/2390'>GH-2390</a>] - GeometryType: add regression test for EMPTY geometries
* [<a href='https://github.com/apache/sedona/issues/2148'>GH-2148</a>] - fix(ST_MakePolygon) warn when holes lie outside shell
* [<a href='https://github.com/apache/sedona/issues/2611'>GH-2611</a>] - Merge linestring splitting results to avoid extra segments
* [<a href='https://github.com/apache/sedona/issues/2603'>GH-2603</a>] - Fix ST_AreaSpheroid for polygons with holes
* [<a href='https://github.com/apache/sedona/issues/2396'>GH-2396</a>] - Making splitting polygon by line robust
* [<a href='https://github.com/apache/sedona/issues/2590'>GH-2590</a>] - Upgrade campskeleton

### Improvements

* [<a href='https://github.com/apache/sedona/issues/2657'>GH-2657</a>] - Upgrade proj4sedona to 0.0.4 and adopt UrlCRSProvider
* [<a href='https://github.com/apache/sedona/issues/2823'>GH-2823</a>] - Bump graphframes version to 0.11.0
* [<a href='https://github.com/apache/sedona/issues/2589'>GH-2589</a>] - Bump graphframes to 0.10.1
* [<a href='https://github.com/apache/sedona/issues/2744'>GH-2744</a>] - Clean up Maven build logs
* [<a href='https://github.com/apache/sedona/issues/2679'>GH-2679</a>] - Add return data type to SQL function docs
* [<a href='https://github.com/apache/sedona/issues/2676'>GH-2676</a>] - Convert monolithic function pages into individual doc pages
* [<a href='https://github.com/apache/sedona/issues/2678'>GH-2678</a>] - SVG visual illustrations for SQL function documentation (Phases 1-13)
* [<a href='https://github.com/apache/sedona/issues/2769'>GH-2769</a>] - Improve raster loader, writer, and viz docs
* [<a href='https://github.com/apache/sedona/issues/2791'>GH-2791</a>] - Add platform tags to docs search results
* [<a href='https://github.com/apache/sedona/issues/2815'>GH-2815</a>] - Disable offline link detection in maven-javadoc-plugin
* [<a href='https://github.com/apache/sedona/issues/2652'>GH-2652</a>] - Add a pure Java single-thread COG writer

## Sedona 1.8.1

Sedona 1.8.1 is compiled against:

- **Spark**: 3.4, 3.5, 4.0
- **Flink**: 1.19
- **Snowflake**: 7+

**Java Requirements:**

- Spark 3.4 & 3.5: Java 11
- Spark 4.0: Java 17

This is a minor release that includes bug fixes, new features, and improvements.

### New Contributors

* @andrii-marushchak made their first contribution in https://github.com/apache/sedona/pull/2296
* @yunchipang made their first contribution in https://github.com/apache/sedona/pull/2378
* @bunnysocks made their first contribution in https://github.com/apache/sedona/pull/2451
* @gauravbyte made their first contribution in https://github.com/apache/sedona/pull/2455
* @joonaspessi made their first contribution in https://github.com/apache/sedona/pull/2467
* @chay0112 made their first contribution in https://github.com/apache/sedona/pull/2484
* @aleczoeller made their first contribution in https://github.com/apache/sedona/pull/2475
* @alexeyegorov made their first contribution in https://github.com/apache/sedona/pull/2561
* @radekaadek made their first contribution in https://github.com/apache/sedona/pull/2452

### Highlights

* [X] [<a href='https://github.com/apache/sedona/issues/2402'>GH-2402</a>] - Add Sedona Flink SQL module for enhanced Flink integration
* [X] [<a href='https://github.com/apache/sedona/issues/2419'>GH-2419</a>] - Register Sedona functions as built-in functions to support permanent VIEW creation
* [X] [<a href='https://github.com/apache/sedona/issues/2522'>GH-2522</a>] - STAC authentication support for both Python and Scala APIs
* [X] [<a href='https://github.com/apache/sedona/issues/2367'>GH-2367</a>] - Add ST_ApproximateMedialAxis and ST_StraightSkeleton functions
* [X] [<a href='https://github.com/apache/sedona/issues/2545'>GH-2545</a>] - Add ST_Collect_Agg aggregate function
* [X] [<a href='https://github.com/apache/sedona/issues/2552'>GH-2552</a>] - Add ST_OrientedEnvelope function
* [X] [<a href='https://github.com/apache/sedona/issues/2365'>GH-2365</a>] - Modernize Sedona Python project by switching to pyproject.toml and uv
* [X] Multiple GeoPandas API improvements including is_closed, symmetric_difference, union, convex_hull, and more
* [X] Enhanced compatibility with Databricks Runtime 17.3 LTS
* [X] Improved example projects with better documentation

### New Features

#### Core Features

* [<a href='https://github.com/apache/sedona/issues/2367'>GH-2367</a>] - Add ST_ApproximateMedialAxis and ST_StraightSkeleton UDFs
* [<a href='https://github.com/apache/sedona/issues/2419'>GH-2419</a>] - Register Sedona functions as built-in functions to support permanent VIEW creation
* [<a href='https://github.com/apache/sedona/issues/2545'>GH-2545</a>] - Add ST_Collect_Agg aggregate function
* [<a href='https://github.com/apache/sedona/issues/2552'>GH-2552</a>] - Add ST_OrientedEnvelope function
* [<a href='https://github.com/apache/sedona/issues/2547'>GH-2547</a>] - Support `*_Agg` alias for `*_Aggr` functions
* [<a href='https://github.com/apache/sedona/issues/2356'>GH-2356</a>] - Implement barrier udf function
* [<a href='https://github.com/apache/sedona/issues/2522'>GH-2522</a>] - Implement STAC authentication for both Python and Scala APIs

#### Flink

* [<a href='https://github.com/apache/sedona/issues/2402'>GH-2402</a>] - Add Sedona Flink SQL module

#### GeoPandas API

* [<a href='https://github.com/apache/sedona/issues/2377'>GH-2377</a>] - Implement is_closed
* [<a href='https://github.com/apache/sedona/issues/2394'>GH-2394</a>] - Implement symmetric_difference
* [<a href='https://github.com/apache/sedona/issues/2398'>GH-2398</a>] - Implement union
* [<a href='https://github.com/apache/sedona/issues/2476'>GH-2476</a>] - Implement convex_hull
* [<a href='https://github.com/apache/sedona/issues/2485'>GH-2485</a>] - Implement minimum_bounding_circle
* [<a href='https://github.com/apache/sedona/issues/2482'>GH-2482</a>] - Implement intersection_all
* [<a href='https://github.com/apache/sedona/issues/2491'>GH-2491</a>] - Implement force_2d
* [<a href='https://github.com/apache/sedona/issues/2489'>GH-2489</a>] - Implement minimum_bounding_radius
* [<a href='https://github.com/apache/sedona/issues/2504'>GH-2504</a>] - Implement force_3d
* [<a href='https://github.com/apache/sedona/issues/2454'>GH-2454</a>] - Implement binary predicate relate
* [<a href='https://github.com/apache/sedona/issues/2389'>GH-2389</a>] - Replace GeometryType() with ST_GeometryType()

### Bug Fixes

#### Core & Spark

* [<a href='https://issues.apache.org/jira/browse/SEDONA-745'>SEDONA-745</a>] - Fix OSM parser
* [<a href='https://issues.apache.org/jira/browse/SEDONA-746'>SEDONA-746</a>] - Fix RS_Clip behavior
* [<a href='https://issues.apache.org/jira/browse/SEDONA-748'>SEDONA-748</a>] - Fix issue with no optimization for weighting function
* [<a href='https://github.com/apache/sedona/issues/2240'>GH-2240</a>] - Fix write and read nested geometry array using vectorized parquet reader
* [<a href='https://github.com/apache/sedona/issues/2406'>GH-2406</a>] - Make ST_Distance return null instead of 0.0 when arg is empty geom
* [<a href='https://github.com/apache/sedona/issues/2470'>GH-2470</a>] - Fix ST_Envelope behavior to return input geom for empty geom cases
* [<a href='https://github.com/apache/sedona/issues/2137'>GH-2137</a>] - Make ST_LineMerge return merged lines instead of original when there are more than one
* [<a href='https://github.com/apache/sedona/issues/2525'>GH-2525</a>] - Make ST_Force3D return multipolygons even if it's a single polygon inside
* [<a href='https://github.com/apache/sedona/issues/2506'>GH-2506</a>] - Fix segmentize array-like input and support lists as 'array-like'
* [<a href='https://github.com/apache/sedona/issues/2565'>GH-2565</a>] - Fix NULL handling for various aggregation functions in SedonaSpark
* [<a href='https://github.com/apache/sedona/issues/2465'>GH-2465</a>] - Fix Log4j Class Initialization Deadlock in SedonaKryoRegistrator Class
* [<a href='https://github.com/apache/sedona/issues/2472'>GH-2472</a>] - Fix compatibility issue with DBR 17.3 LTS

#### STAC

* [<a href='https://github.com/apache/sedona/issues/2348'>GH-2348</a>] - Make STAC tests resilient to external server failures (Python and Scala)

#### Build & Examples

* [<a href='https://github.com/apache/sedona/issues/2441'>GH-2441</a>] - Fix failed example project build
* [<a href='https://github.com/apache/sedona/issues/2496'>GH-2496</a>] - Fix failed docs build

### Improvements

#### Python

* [<a href='https://github.com/apache/sedona/issues/2365'>GH-2365</a>] - Modernize Sedona Python project by switching to pyproject.toml and uv
* [<a href='https://github.com/apache/sedona/issues/2365'>GH-2365</a>] - Consolidate Python dependency files for building docs to pyproject.toml
* [<a href='https://github.com/apache/sedona/issues/2566'>GH-2566</a>] - Temporarily set pyspark < 4.1.0

#### Infrastructure & Build

* [<a href='https://github.com/apache/sedona/issues/2460'>GH-2460</a>] - Increment graphframes version
* [<a href='https://github.com/apache/sedona/issues/2422'>GH-2422</a>] - Bump minio version to 8.6.0 due to CVE-2025-59952
* [<a href='https://github.com/apache/sedona/issues/2424'>GH-2424</a>] - Remove gulp-minify from doc build
* [<a href='https://github.com/apache/sedona/issues/2549'>GH-2549</a>] - Upgrade Testcontainers to 2.0.2
* [<a href='https://github.com/apache/sedona/issues/2551'>GH-2551</a>] - Pin sphinx version to fix the doc build

#### Docker & Examples

* [<a href='https://github.com/apache/sedona/issues/2489'>GH-2489</a>] - Update the old dependencies in Sedona docker image
* [<a href='https://github.com/apache/sedona/issues/2489'>GH-2489</a>] - Improve the docker image build process
* [<a href='https://github.com/apache/sedona/issues/2509'>GH-2509</a>] - Refactor the example projects to include better examples
* [<a href='https://github.com/apache/sedona/issues/2474'>GH-2474</a>] - New Java Spark Example

#### GeoPandas

* [<a href='https://github.com/apache/sedona/issues/2404'>GH-2404</a>] - Add empty cases to match test suite + fix edge cases
* [<a href='https://github.com/apache/sedona/issues/2456'>GH-2456</a>] - Remove 'IMPLEMENTATION_STATUS' global variables
* [<a href='https://github.com/apache/sedona/issues/2513'>GH-2513</a>] - Make 'assert_geometry_almost_equal' check for Z and M dimensions too
* Replace assert_series_equal with check_pd_series_equal in geopandas tests

#### CI & Testing

* [<a href='https://github.com/apache/sedona/issues/2351'>GH-2351</a>] - Fix R CI flakiness with Spark download from PySpark
* [<a href='https://github.com/apache/sedona/issues/2524'>GH-2524</a>] - Fix testthat compatibility issues with version 3.3.0
* [<a href='https://github.com/apache/sedona/issues/2432'>GH-2432</a>] - Fix first-interaction workflow by adding permissions
* Multiple pre-commit hook improvements and additions
* Dependabot configuration optimizations

### Documentation

* [<a href='https://github.com/apache/sedona/issues/2296'>GH-2296</a>] - Homepage redesign
* [<a href='https://github.com/apache/sedona/issues/2355'>GH-2355</a>] - Fix comment and doc consistency issues in GeoPandas API
* [<a href='https://github.com/apache/sedona/issues/2519'>GH-2519</a>] - Restructure navigation
* [<a href='https://github.com/apache/sedona/issues/2561'>GH-2561</a>] - Add spatial left join docs solution
* [<a href='https://github.com/apache/sedona/issues/2572'>GH-2572</a>] - Add doc example of specifying broadcast hint in SQL
* [<a href='https://github.com/apache/sedona/issues/2577'>GH-2577</a>] - Bump Sedona Python, R, and Zeppelin version to 1.8.1
* Multiple documentation typo fixes and improvements
* New blog posts: SedonaDB announcement, SpatialBench, and spatial tables in data lakehouses

## Sedona 1.8.0

Sedona 1.8.0 is compiled against:

- **Spark**: 3.4, 3.5, 4.0
- **Flink**: 1.19
- **Snowflake**: 7+

**Java Requirements:**

- Spark 3.4 & 3.5: Java 11
- Spark 4.0: Java 17

Spark 3.3 and Java 8 support are dropped since the 1.8.0 release.

This is a major release that introduces significant new features including GeoPandas Compatible API, S2Geography support, and major platform upgrades.

### New Contributors

* @jesspav made their first contribution in https://github.com/apache/sedona/pull/1942
* @raveendra11 made their first contribution in https://github.com/apache/sedona/pull/1981
* @petern48 made their first contribution in https://github.com/apache/sedona/pull/1990
* @Aashish-Jha-11 made their first contribution in https://github.com/apache/sedona/pull/2000
* @SumitGupta016 made their first contribution in https://github.com/apache/sedona/pull/1999
* @giswqs made their first contribution in https://github.com/apache/sedona/pull/2003
* @ZhuochengShang made their first contribution in https://github.com/apache/sedona/pull/1992
* @Subham-KRLX made their first contribution in https://github.com/apache/sedona/pull/2114
* @Gautam3994 made their first contribution in https://github.com/apache/sedona/pull/2190
* @jjestrada2 made their first contribution in https://github.com/apache/sedona/pull/2239

### Highlights

* [X] [<a href='https://issues.apache.org/jira/browse/SEDONA-720'>SEDONA-720</a>] GeoPandas Compatible API - Complete implementation of GeoPandas-like interface for Sedona
* [X] [<a href='https://issues.apache.org/jira/browse/SEDONA-721'>SEDONA-721</a>] Vectorized UDF for Python - High-performance vectorized user-defined functions
* [X] [<a href='https://issues.apache.org/jira/browse/SEDONA-738'>SEDONA-738</a>] Moran I Autocorrelation - Spatial autocorrelation analysis
* [X] [<a href='https://issues.apache.org/jira/browse/SEDONA-743'>SEDONA-743</a>] MySQL Geometry Support - Direct loading of MySQL geometry objects
* [X] [<a href='https://issues.apache.org/jira/browse/SEDONA-725'>SEDONA-725</a>] PyFlink Support - Python API for Apache Flink
* [X] S2Geography Support - Complete S2-based geography data type with comprehensive functions
* [X] [<a href='https://issues.apache.org/jira/browse/SEDONA-741'>SEDONA-741</a>] Enhanced Spatial Filter Pushdown - Improved query performance with ST_DWithin and ST_DistanceSpheroid
* [X] [<a href='https://issues.apache.org/jira/browse/SEDONA-742'>SEDONA-742</a>] ST_DistanceSphere Filter Pushdown - Additional spatial filter optimizations
* [X] Java 11 Upgrade - Modern Java runtime support
* [X] GeoTools 33 Upgrade - Latest geospatial library support
* [X] Spark 4.0 Support - Full compatibility with Apache Spark 4.0
* [X] Libpostal Integration - Address parsing and geocoding capabilities

### Breaking Changes

* [<a href='https://github.com/apache/sedona/issues/2354'>GH-2354</a>] - SedonaRegistrator Import Breaking Change: The `SedonaRegistrator` import path has been changed in Sedona 1.8.0. The module has been moved from `sedona.register.geo_registrator` to `sedona.spark.register.geo_registrator`. `SedonaRegistrator` has been soft deprecated since version 1.4.1 but due to a bug its path has now changed. The solution is to either use `SedonaContext` or use the try/except pattern:

```python
try:
    # Sedona 1.7
    from sedona.register.geo_registrator import PackageImporter
except ImportError:
    # Sedona 1.8
    from sedona.spark.register.geo_registrator import PackageImporter
```

### New Features

#### GeoPandas Compatible API

* [<a href='https://issues.apache.org/jira/browse/SEDONA-720'>SEDONA-720</a>] - Complete GeoPandas-compatible API implementation
* [<a href='https://github.com/apache/sedona/issues/1990'>GH-1990</a>] - Geopandas.Series **repr**() and to_geopandas()
* [<a href='https://github.com/apache/sedona/issues/2005'>GH-2005</a>] - Geopandas.GeoSeries: Implement Test Framework
* [<a href='https://github.com/apache/sedona/issues/2008'>GH-2008</a>] - Geopandas.Dataframe: Fix constructor for pandas-on-pyspark and Sedona Geopandas input types
* [<a href='https://github.com/apache/sedona/issues/2014'>GH-2014</a>] - Geopandas.Series: Implement crs property and set_crs
* [<a href='https://github.com/apache/sedona/issues/2017'>GH-2017</a>] - Geopandas.GeoSeries: Implement x(), y(), z(), **has_z**
* [<a href='https://github.com/apache/sedona/issues/2019'>GH-2019</a>] - Geopandas.GeoSeries: Setup skeleton of functions and tests
* [<a href='https://github.com/apache/sedona/issues/2021'>GH-2021</a>] - Geopandas.GeoSeries: Implement **.length** and refactor process_geometry_column()
* [<a href='https://github.com/apache/sedona/issues/2023'>GH-2023</a>] - Geopandas.GeoSeries: Implement geom_type
* [<a href='https://github.com/apache/sedona/issues/2026'>GH-2026</a>] - Geopandas.GeoSeries: Implement is_valid, is_empty, is_simple
* [<a href='https://github.com/apache/sedona/issues/2032'>GH-2032</a>] - Geopandas.GeoSeries: Implement isna, notna and aliases (isnull, notnull)
* [<a href='https://github.com/apache/sedona/issues/2038'>GH-2038</a>] - Implement **row_wise_operation** + intersection, intersect
* [<a href='https://github.com/apache/sedona/issues/2040'>GH-2040</a>] - Geopandas.GeoSeries: Implement from_wkb, from_wkt, from_xy + temp **init** fix
* [<a href='https://github.com/apache/sedona/issues/2042'>GH-2042</a>] - Implement boundary, centroid, envelope
* [<a href='https://github.com/apache/sedona/issues/2044'>GH-2044</a>] - Geopandas.GeoSeries: Implement is_valid_reason, make_valid
* [<a href='https://github.com/apache/sedona/issues/2046'>GH-2046</a>] - Geopandas.GeoSeries: Implement fillna
* [<a href='https://github.com/apache/sedona/issues/2048'>GH-2048</a>] - Geopandas.GeoSeries: Implement to_crs
* [<a href='https://github.com/apache/sedona/issues/2056'>GH-2056</a>] - Geopandas.GeoSeries: Implement estimate_utm_crs, bounds, total_bounds, **getitem**
* [<a href='https://github.com/apache/sedona/issues/2057'>GH-2057</a>] - Geopandas.GeoSeries: Implement align=False for **row_wise_operation** + support indexes
* [<a href='https://github.com/apache/sedona/issues/2058'>GH-2058</a>] - Geopandas: set_geometry, rename_geometry, active_geometry_name + refactor tests
* [<a href='https://github.com/apache/sedona/issues/2061'>GH-2061</a>] - Geopandas.GeoSeries: Implement crosses, overlaps, touches, within, covers, covered_by, contains, distance
* [<a href='https://github.com/apache/sedona/issues/2071'>GH-2071</a>] - Geopandas.GeoSeries: Implement `get_geometry`
* [<a href='https://github.com/apache/sedona/issues/2080'>GH-2080</a>] - Store geometries in EWKB format in spark df and enforce it
* [<a href='https://github.com/apache/sedona/issues/2086'>GH-2086</a>] - Retain index information in query results
* [<a href='https://github.com/apache/sedona/issues/2105'>GH-2105</a>] - Geopandas: Implement `to_json`, `to_arrow`, `from_arrow`
* [<a href='https://github.com/apache/sedona/issues/2109'>GH-2109</a>] - Geopandas.GeoSeries: Implement `union_all` aggregation
* [<a href='https://github.com/apache/sedona/issues/2111'>GH-2111</a>] - Geopandas.GeoSeries: Implement simplify and snap
* [<a href='https://github.com/apache/sedona/issues/2113'>GH-2113</a>] - Geopandas.GeoSeries: Implement `to_wkt` and `to_wkb`
* [<a href='https://github.com/apache/sedona/issues/2117'>GH-2117</a>] - Geopandas.GeoSeries: Implement `difference` and `dwithin`
* [<a href='https://github.com/apache/sedona/issues/2121'>GH-2121</a>] - Geopandas: Implement Scalable workaround and store as geometries instead of EWKB
* [<a href='https://github.com/apache/sedona/issues/2124'>GH-2124</a>] - Support serializing LinearRing in C bindings for Python interface
* [<a href='https://github.com/apache/sedona/issues/2131'>GH-2131</a>] - Geopandas: Refactor to use Spark Dataframe API instead of Spark SQL
* [<a href='https://github.com/apache/sedona/issues/2145'>GH-2145</a>] - Geopandas: Clean up tests, reduce test time, add LinearRing tests
* [<a href='https://github.com/apache/sedona/issues/2150'>GH-2150</a>] - Geopandas: Implement `to_file`, `from_file`, `read_file`
* [<a href='https://github.com/apache/sedona/issues/2162'>GH-2162</a>] - Add constructor tests and re-enable more linear ring tests
* [<a href='https://github.com/apache/sedona/issues/2163'>GH-2163</a>] - Geopandas: Share geoseries functions in base class to implement them for geodataframe
* [<a href='https://github.com/apache/sedona/issues/2167'>GH-2167</a>] - More pathing fixes for Python package refactor
* [<a href='https://github.com/apache/sedona/issues/2170'>GH-2170</a>] - Clean up Geopandas Documentation after the refactor
* [<a href='https://github.com/apache/sedona/issues/2179'>GH-2179</a>] - Implement ST_Segmentize function and geopandas.segmentize()
* [<a href='https://github.com/apache/sedona/issues/2184'>GH-2184</a>] - Fix ST_Buffer logic cap_style when specifying 'side' parameter + Implement rest of geoseries.buffer()
* [<a href='https://github.com/apache/sedona/issues/2193'>GH-2193</a>] - Geopandas: Implement `plot()` for GeoDataFrame and GeoSeries + `read_parquet`
* [<a href='https://github.com/apache/sedona/issues/2203'>GH-2203</a>] - Geopandas: Optimize crs operations, getitem, and set_geometry + impl scalable getitem
* [<a href='https://github.com/apache/sedona/issues/2209'>GH-2209</a>] - Geopandas: Fix sjoin implementation + proper naming and index behavior
* [<a href='https://github.com/apache/sedona/issues/2216'>GH-2216</a>] - Retain sindex, make sindex.query return geometries, implement has_sindex
* [<a href='https://github.com/apache/sedona/issues/2219'>GH-2219</a>] - Fix index retaining behavior for row_wise_operations on dataframes
* [<a href='https://github.com/apache/sedona/issues/2225'>GH-2225</a>] - Move sedona.geopandas to sedona.spark.geopandas
* [<a href='https://github.com/apache/sedona/issues/2229'>GH-2229</a>] - Add Geopandas Developer Guide README.md
* [<a href='https://github.com/apache/sedona/issues/2232'>GH-2232</a>] - Implement is_ring
* [<a href='https://github.com/apache/sedona/issues/2243'>GH-2243</a>] - Geopandas: Remove orderBy in query_geometry_column
* [<a href='https://github.com/apache/sedona/issues/2265'>GH-2265</a>] - Geopandas: Support other of type GeoDataframe in row_wise_operations
* [<a href='https://github.com/apache/sedona/issues/2267'>GH-2267</a>] - Geopandas: Remove unnecessary old_crs check and in `to_crs`
* [<a href='https://github.com/apache/sedona/issues/2270'>GH-2270</a>] - Geopandas: Fix geodataframe.copy() to properly create a copy
* [<a href='https://github.com/apache/sedona/issues/2274'>GH-2274</a>] - Fix GeoPandas errors and issues in the examples
* [<a href='https://github.com/apache/sedona/issues/2280'>GH-2280</a>] - Geopandas: Support sjoin with `covers` and `covered_by` predicates
* [<a href='https://github.com/apache/sedona/issues/2282'>GH-2282</a>] - Geopandas: set ps option 'compute.ops_on_diff_frames' to True by default
* [<a href='https://github.com/apache/sedona/issues/2289'>GH-2289</a>] - Make it clear sindex queries doesn't support GeoSeries as input
* [<a href='https://github.com/apache/sedona/issues/2319'>GH-2319</a>] - Reapply Geopandas doc improvements and add io section to docs
* [<a href='https://github.com/apache/sedona/issues/2332'>GH-2332</a>] - Geopandas: Document differences of sindex compared to gpd + sindex fixes
* [<a href='https://github.com/apache/sedona/issues/2067'>GH-2067</a>] - Implement spatial index sindex query() and unit tests
* [<a href='https://github.com/apache/sedona/issues/2084'>GH-2084</a>] - Implement nearest Method for GeoPandas Spatial Index
* [<a href='https://github.com/apache/sedona/issues/2088'>GH-2088</a>] - Implement intersection Method for GeoPandas.SpatialIndex
* [<a href='https://github.com/apache/sedona/issues/2099'>GH-2099</a>] - Fix the Geopandas sindex query method predicate logic
* [<a href='https://github.com/apache/sedona/issues/2101'>GH-2101</a>] - Enhance geopandas sjoin implementation

#### S2Geography Support

* [<a href='https://github.com/apache/sedona/issues/1992'>GH-1992</a>] - Create object of S2Geography, and implement Point/Polyline/PolygonGeography with its encoder/decoder
* [<a href='https://github.com/apache/sedona/issues/2054'>GH-2054</a>] - Shade S2 and Guava into runtime JARs
* [<a href='https://github.com/apache/sedona/issues/2027'>GH-2027</a>] - Implementations of GeographyCollection & ShapeIndexGeography on S2Geography
* [<a href='https://github.com/apache/sedona/issues/2221'>GH-2221</a>] - Add Singlepoint, Singlepolyline for correctly round trip WKT write
* [<a href='https://github.com/apache/sedona/issues/2223'>GH-2223</a>] - Register S2Geography UDT as Geography UDT into Apache Sedona
* [<a href='https://github.com/apache/sedona/issues/2051'>GH-2051</a>] - Implement geospatial functions of Distance, Predicates, Projection
* [<a href='https://github.com/apache/sedona/issues/2090'>GH-2090</a>] - WKB, WKT reader & writer
* [<a href='https://github.com/apache/sedona/issues/2262'>GH-2262</a>] - Add new constructor ST_GeogFromEWKT
* [<a href='https://github.com/apache/sedona/issues/2260'>GH-2260</a>] - Add new constructor ST_GeogFromEKWB
* [<a href='https://github.com/apache/sedona/issues/2271'>GH-2271</a>] - Add new constructor ST_GeogFromGeoHash
* [<a href='https://github.com/apache/sedona/issues/2275'>GH-2275</a>] - New constructor of convert Geography to Geometry
* [<a href='https://github.com/apache/sedona/issues/2298'>GH-2298</a>] - Add constructor of Geometry to Geography
* [<a href='https://github.com/apache/sedona/issues/2285'>GH-2285</a>] - ST_Envelope on Geography
* [<a href='https://github.com/apache/sedona/issues/2309'>GH-2309</a>] - Add function of ST_AsEWKT
* [<a href='https://github.com/apache/sedona/issues/2303'>GH-2303</a>] - Add Multipolygon encode / decode
* [<a href='https://github.com/apache/sedona/issues/2305'>GH-2305</a>] - Update more robust instream count for Geography decode

#### Other New Features

* [<a href='https://issues.apache.org/jira/browse/SEDONA-721'>SEDONA-721</a>] - Add Sedona vectorized udf for Python
* [<a href='https://issues.apache.org/jira/browse/SEDONA-738'>SEDONA-738</a>] - Add moran i autocorrelation
* [<a href='https://issues.apache.org/jira/browse/SEDONA-743'>SEDONA-743</a>] - Add geom from mysql function, to support loading MySQL geometry object directly to Sedona
* [<a href='https://issues.apache.org/jira/browse/SEDONA-741'>SEDONA-741</a>] - Make ST_DWithin and ST_DistanceSpheroid filters to push down
* [<a href='https://issues.apache.org/jira/browse/SEDONA-742'>SEDONA-742</a>] - Push down ST_DistanceSphere filter
* [<a href='https://github.com/apache/sedona/issues/2077'>GH-2077</a>] - Add libpostal integration
* [<a href='https://github.com/apache/sedona/issues/1755'>GH-1755</a>] - Implement ST_Segmentize function and geopandas.segmentize()
* [<a href='https://github.com/apache/sedona/issues/2003'>GH-2003</a>] - Add params to KeplerGl constructor
* [<a href='https://github.com/apache/sedona/issues/1885'>GH-1885</a>] - Create EnvelopeAccumulator class
* [<a href='https://github.com/apache/sedona/issues/2295'>GH-2295</a>] - Introduce XYZM support in GeoJSON reader and writer

### Platform & Infrastructure

#### Major Upgrades

* [<a href='https://github.com/apache/sedona/issues/1942'>GH-1942</a>] - Upgrade to Java 11
* [<a href='https://github.com/apache/sedona/issues/1967'>GH-1967</a>] - Upgrade to GeoTools 33
* [<a href='https://github.com/apache/sedona/issues/1919'>GH-1919</a>] - Spark 4 support
* [<a href='https://github.com/apache/sedona/issues/1958'>GH-1958</a>] - Drop support for Spark 3.3 and Python 3.7

#### PyFlink Support

* [<a href='https://github.com/apache/sedona/issues/1875'>GH-1875</a>] - Add pyflink to Sedona
* [<a href='https://github.com/apache/sedona/issues/1930'>GH-1930</a>] - Restructure spark python package

#### Dependency Updates

* [<a href='https://github.com/apache/sedona/issues/1964'>GH-1964</a>] - Shade Jiffle and its dependencies
* [<a href='https://github.com/apache/sedona/issues/2098'>GH-2098</a>] - Use graphframes 0.9.0
* [<a href='https://github.com/apache/sedona/issues/2317'>GH-2317</a>] - Fix graphframes dependency across Spark major versions
* [<a href='https://github.com/apache/sedona/issues/2320'>GH-2320</a>] - Remove unexpected mandatory Python dependencies
* [<a href='https://github.com/apache/sedona/issues/2322'>GH-2322</a>] - Remove unnecessary commons-lang dependency
* [<a href='https://github.com/apache/sedona/issues/2328'>GH-2328</a>] - Add SedonaDB extra

### Bug

#### Rasterization & RS Functions

* [<a href='https://issues.apache.org/jira/browse/SEDONA-740'>SEDONA-740</a>] - Fix rasterization rounding issue

#### STAC Reader

* [<a href='https://github.com/apache/sedona/issues/2125'>GH-2125</a>] - Fix STAC reader to accept tuples for datetime parameter
* [<a href='https://github.com/apache/sedona/issues/2126'>GH-2126</a>] - Add Shapely and WKT geometry support to STAC reader
* [<a href='https://github.com/apache/sedona/issues/2128'>GH-2128</a>] - Fix STAC python unit tests for remote endpoint
* [<a href='https://github.com/apache/sedona/issues/2153'>GH-2153</a>] - Fix: prevent information disclosure through exception messages in STAC client
* [<a href='https://github.com/apache/sedona/issues/2168'>GH-2168</a>] - Security issues in the STAC client api

#### OSM Reader

* [<a href='https://github.com/apache/sedona/issues/2308'>GH-2308</a>] - Fix the precision lost issue in OSM PBF reader

#### GeoPackage Reader

* [<a href='https://github.com/apache/sedona/issues/2339'>GH-2339</a>] - Fix the DateTimeParseException in GeoPackage reader

#### Python & Core

* [<a href='https://github.com/apache/sedona/issues/2073'>GH-2073</a>] - Fix Structured Adapter Issue with Spatial Queries
* [<a href='https://github.com/apache/sedona/issues/2123'>GH-2123</a>] - Fix deserialization of geometry SRID in python
* [<a href='https://github.com/apache/sedona/issues/2135'>GH-2135</a>] - Fix bug where get_crs logic won't work if first element is null
* [<a href='https://github.com/apache/sedona/issues/2253'>GH-2253</a>] - Deprecation warnings pop up in the wrong place
* [<a href='https://github.com/apache/sedona/issues/2297'>GH-2297</a>] - Making GeoParquetFileFormat self-contained to avoid problems on Databricks
* [<a href='https://github.com/apache/sedona/issues/2301'>GH-2301</a>] - Usage of transformUpWithPruning prevents sedona from working on Databricks
* [<a href='https://github.com/apache/sedona/issues/2165'>GH-2165</a>] - Fix RasterType legacy import path
* [<a href='https://github.com/apache/sedona/issues/2177'>GH-2177</a>] - Always use native byte order when writing WKBs

#### Other Bug Fixes

* [<a href='https://github.com/apache/sedona/issues/1981'>GH-1981</a>] - Hardcoded file paths to local user files
* [<a href='https://github.com/apache/sedona/issues/2011'>GH-2011</a>] - Fix issues in the Compile Sedona source code page
* [<a href='https://github.com/apache/sedona/issues/2015'>GH-2015</a>] - Add 'Closes #<issue_number>' to PR template
* [<a href='https://github.com/apache/sedona/issues/2029'>GH-2029</a>] - Rename `lint` workflow to `pre-commit`
* [<a href='https://github.com/apache/sedona/issues/2033'>GH-2033</a>] - Remove tabs and indent code
* [<a href='https://github.com/apache/sedona/issues/2076'>GH-2076</a>] - Remove duplicate versions matrix entry in python.yml
* [<a href='https://github.com/apache/sedona/issues/2089'>GH-2089</a>] - Remove ShapefileRDD Test
* [<a href='https://github.com/apache/sedona/issues/2132'>GH-2132</a>] - Make `ST_` and `RS_` function expression classes package private
* [<a href='https://github.com/apache/sedona/issues/2141'>GH-2141</a>] - Make DataFrameShims usable outside of sedona
* [<a href='https://github.com/apache/sedona/issues/2146'>GH-2146</a>] - Add redirection and warnings for old Python public functions
* [<a href='https://github.com/apache/sedona/issues/2172'>GH-2172</a>] - Add hook `check-zip-file-is-not-committed`
* [<a href='https://github.com/apache/sedona/issues/2188'>GH-2188</a>] - Add `mvn spotless:apply` as a pre-commit hook
* [<a href='https://github.com/apache/sedona/issues/2196'>GH-2196</a>] - Fix the python api build failed to import module errors
* [<a href='https://github.com/apache/sedona/issues/2205'>GH-2205</a>] - Fix snowflake tests for ST_Segmentize
* [<a href='https://github.com/apache/sedona/issues/2220'>GH-2220</a>] - Add three hooks that target `RST` files
* [<a href='https://github.com/apache/sedona/issues/2239'>GH-2239</a>] - Update mkdocs.yml and improve documentation structure
* [<a href='https://github.com/apache/sedona/issues/2248'>GH-2248</a>] - Fix RST formatting: Use double backticks for inline code
* [<a href='https://github.com/apache/sedona/issues/2249'>GH-2249</a>] - Fix documentation structure after moving sedona.geopandas
* [<a href='https://github.com/apache/sedona/issues/2256'>GH-2256</a>] - Add test for ST_GeogFromWKB(byte array)
* [<a href='https://github.com/apache/sedona/issues/2257'>GH-2257</a>] - Add MULTIPOLYGON Type in Geography
* [<a href='https://github.com/apache/sedona/issues/2259'>GH-2259</a>] - Replace old pypistats badges with Pepy tech badges
* [<a href='https://github.com/apache/sedona/issues/2268'>GH-2268</a>] - Add the Python documentation links to the main navigation
* [<a href='https://github.com/apache/sedona/issues/2278'>GH-2278</a>] - Fix to_file inferring parquet format instead of geoparquet
* [<a href='https://github.com/apache/sedona/issues/2293'>GH-2293</a>] - Fix the missing import paths for some stats functions
* [<a href='https://github.com/apache/sedona/issues/2315'>GH-2315</a>] - Update the Databricks instruction for the Python API

## Sedona 1.7.2

Sedona 1.7.2 is compiled against Spark 3.3 / Spark 3.4 / Spark 3.5, Flink 1.19, Snowflake 7+, Java 8.

This release is a minor release that only includes bug fixes. No API breaking changes and behavior changes are expected.

### New Contributors

* @MadhuriRathod30 made their first contribution in https://github.com/apache/sedona/pull/1906
* @jgoday made their first contribution in https://github.com/apache/sedona/pull/1923
* @oliverbeagley made their first contribution in https://github.com/apache/sedona/pull/1929
* @cgauvi made their first contribution in https://github.com/apache/sedona/pull/1962

### Bug

* [SEDONA-722](https://issues.apache.org/jira/browse/SEDONA-722): Fix precision loss problems caused by casting world coordinates from double to float
* [SEDONA-704](https://issues.apache.org/jira/browse/SEDONA-704): Optimize STAC reader and fix few issues
* [SEDONA-715](https://issues.apache.org/jira/browse/SEDONA-715): Unify Zeppelin and Jupyter setting in Docker
* [GH-1868](https://github.com/apache/sedona/issues/1868): Fix spark sql extension load failure when parser failed to load
* [SEDONA-726](https://issues.apache.org/jira/browse/SEDONA-726): Fix ST_Force_2D and add ST_Force2D
* [SEDONA-704](https://issues.apache.org/jira/browse/SEDONA-704): Add the grid extension to the stac reader
* [SEDONA-724](https://issues.apache.org/jira/browse/SEDONA-724): Fix RS_ZonalStats and RS_ZonalStatsAll edge case bug
* [SEDONA-728](https://issues.apache.org/jira/browse/SEDONA-728): Fix Rasterization clamping bug
* [SEDONA-690](https://issues.apache.org/jira/browse/SEDONA-690): Set default metric to use Haversine for KNN join and code refactoring
* [SEDONA-731](https://issues.apache.org/jira/browse/SEDONA-731): Add osm nodes parser
* [GH-1922](https://github.com/apache/sedona/issues/1922): ST_X/Y/Z ON null geometries
* [GH-1761](https://github.com/apache/sedona/issues/1761): Error when invalid ST_Subdivide maxVertices argument
* [GH-1910](https://github.com/apache/sedona/issues/1910): Import geopandas only when type checking
* [GH-1931](https://github.com/apache/sedona/issues/1931): Move packaging module import to geopandas try-except block
* [SEDONA-734](https://issues.apache.org/jira/browse/SEDONA-734) Fix relation parsing in OSM reader
* [SEDONA-735](https://issues.apache.org/jira/browse/SEDONA-735) Fix RS_Clip bug caused by AOI geometries smaller than pixel size
* [GH-1945](https://github.com/apache/sedona/issues/1945) Shade Jiffle and its dependencies

## Sedona 1.7.1

Sedona 1.7.1 is compiled against Spark 3.3 / Spark 3.4 / Spark 3.5, Flink 1.19, Snowflake 7+, Java 8.

This release is a minor release that includes new features, improvements, bug fixes. No API breaking changes and behavior changes are expected.

### New Contributors

* @MrPowers made their first contribution in https://github.com/apache/sedona/pull/1735
* @paleolimbot made their first contribution in https://github.com/apache/sedona/pull/1748
* @kadolor made their first contribution in https://github.com/apache/sedona/pull/1762
* @BaseMax made their first contribution in https://github.com/apache/sedona/pull/1808
* @ruanqizhen made their first contribution in https://github.com/apache/sedona/pull/1822
* @sshiv012 made their first contribution in https://github.com/apache/sedona/pull/1826

### Highlights

* [X] [<a href='https://issues.apache.org/jira/browse/SEDONA-689'>SEDONA-689</a>] SQL interface for GeoStats including ST_DBSCAN, ST_GLocal, and ST_LocalOutlierFactor
* [X] [<a href='https://issues.apache.org/jira/browse/SEDONA-690'>SEDONA-690</a>] Broadcast join support for distributed KNN Join
* [X] GeoArrow-enhanced GeoPandas input and output of Sedona DataFrame
* [X] [<a href='https://issues.apache.org/jira/browse/SEDONA-695'>SEDONA-695</a>] Expose spatial partitioning structure from SpatialRDD to enable better partitioning for GeoParquet
* [X] [<a href='https://issues.apache.org/jira/browse/SEDONA-704'>SEDONA-704</a>] STAC catalog reader
* [X] [<a href='https://issues.apache.org/jira/browse/SEDONA-713'>SEDONA-713</a>] OpenStreetMap (OSM) PBF reader
* [X] [<a href='https://issues.apache.org/jira/browse/SEDONA-707'>SEDONA-707</a>] Significant performance improvement on geometry rasterization such as RS_AsRaster
* [X] Several cool ST functions such as ST_RemoveRepeatedPoints

### Bug

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-688'>SEDONA-688</a>] -         running ST_KNN() error : java.lang.ArithmeticException: / by zero
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-690'>SEDONA-690</a>] -         Optimize query side broadcast KNN join
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-694'>SEDONA-694</a>] -         Error message for optional includes refers to old pypi package name
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-696'>SEDONA-696</a>] -         Fix issue with geopackage datasource on databricks.
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-698'>SEDONA-698</a>] -         Fix ST_RemoveRepeatedPoints
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-699'>SEDONA-699</a>] -         When loading metadata for relatively huge geoparquet files Sedona application stops responding.
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-700'>SEDONA-700</a>] -         ST_KNN fails on null and empty geometries
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-706'>SEDONA-706</a>] -         Python DataFrame API have problem working in multi-threaded environment
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-716'>SEDONA-716</a>] -         MERGE INTO TABLE Does&#39;t Work with Sedona 1.7.0
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-718'>SEDONA-718</a>] -         Auto Detect geometry column in GeoJSON writer
</li>
</ul>

### New Feature

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-693'>SEDONA-693</a>] -         Add ST_Perimeter2D
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-704'>SEDONA-704</a>] -         Add the STAC datasource reader
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-707'>SEDONA-707</a>] -         Add allTouched parameter for RS_functions that perform rasterization (Geometry to Raster)
</li>
</ul>

### Improvement

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-685'>SEDONA-685</a>] -         R – Switch shapefile and geojson readers to DataFrame API sources
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-689'>SEDONA-689</a>] -         Geostats in SQL
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-695'>SEDONA-695</a>] -         Expose spatial partitioning structure from SpatialRDD
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-705'>SEDONA-705</a>] -         Add spatial partitioners that don&#39;t introduce duplicates
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-708'>SEDONA-708</a>] -         SedonaPython should use PyArrow to get GeoPandas DataFrame
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-711'>SEDONA-711</a>] -         Add Geography user-defined type
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-715'>SEDONA-715</a>] -         Add Zeppelin Notebook support along with visualization plugin for the docker image
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-717'>SEDONA-717</a>] -         Fix dataframe_to_arrow() for zero-row case
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-719'>SEDONA-719</a>] -         Support reading Shapefile with Z/M ordinates
</li>
</ul>

### Task

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-25'>SEDONA-25</a>] -         Change Scala Seq type in Adapter
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-46'>SEDONA-46</a>] -         Add Postgis equivalent ST_ClusterDBSCAN to Apache Sedona.
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-713'>SEDONA-713</a>] -         Create OSM reader to Apache Sedona
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-714'>SEDONA-714</a>] -         Add conversion from geopandas to Sedona using arrow.
</li>
</ul>

## Sedona 1.7.0

Sedona 1.7.0 is compiled against Spark 3.3 / Spark 3.4 / Spark 3.5, Flink 1.19, Snowflake 7+, Java 8.

This release is a major release that includes new features, improvements, bug fixes, API breaking changes, and behavior changes.

### New Contributors

* @mvaaltola made their first contribution in https://github.com/apache/sedona/pull/1574
* @emmanuel-ferdman made their first contribution in https://github.com/apache/sedona/pull/1658
* @MohammadLotfiA made their first contribution in https://github.com/apache/sedona/pull/1659
* @golfalot made their first contribution in https://github.com/apache/sedona/pull/1673
* @AmirTallap made their first contribution in https://github.com/apache/sedona/pull/1675
* @freamdx made their first contribution in https://github.com/apache/sedona/pull/1704

### Highlights

* [X] Add a new join algorithm for distributed K Nearest Neighbor Join and a corresponding ST_KNN function
* [X] Add new spatial statistics algorithms DBSCAN, Local Outlier Factor, and Getis Ord Hot Spot Analysis
* [X] Add new DataFrame based readers for Shapefile, and GeoPackage
* [X] Add 10 new ST functions

### API breaking changes

* [X] The support of Spark 3.0, 3.1, 3.2 is dropped. Sedona is now only compatible with Spark 3.3, 3.4, and 3.5.
* [X] Rasterio is no longer a mandatory dependency. You can still use Sedona Raster without rasterio. If you need to write rasterio UDF in Sedona, you can install it separately.

### Behavior changes

* [X] JTS version is upgraded to 1.20.0. This may cause some behavior changes in ST functions that rely on JTS.
* [X] ST_Length, ST_Length2D and ST_LengthSpheroid now only return the length for line objects. It now returns 0 for polygon objects.
* [X] ST_Perimeter now only returns the perimeter for polygon objects. It now returns 0 for line objects.

### Bug

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-650'>SEDONA-650</a>] -         Fiona-Geopandas Compatibility Issue in Python 3.8
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-665'>SEDONA-665</a>] -         Docker build failed at ubuntu 22 with rasterio 1.4.0+
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-669'>SEDONA-669</a>] -         GeoParquet format should handle timestamp_ntz columns properly
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-670'>SEDONA-670</a>] -         GeoJSON reader does not work properly on DBR
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-672'>SEDONA-672</a>] -         Bug fix for ST_LengthSpheroid
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-673'>SEDONA-673</a>] -         Cannot load GeoParquet without bbox metadata when spatial filter is applied
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-677'>SEDONA-677</a>] -         Kryo deserialization for null envelopes results in unit envelopes
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-682'>SEDONA-682</a>] -         Sedona Spark 3.3 does not compile on Scala 2.13
</li>
</ul>

### New Feature

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-646'>SEDONA-646</a>] -         Shapefile data source for DataFrame API
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-647'>SEDONA-647</a>] -         Add ST_RemoveRepeatedPoints
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-648'>SEDONA-648</a>] -         Implement Distributed K Nearest Neighbor Join
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-652'>SEDONA-652</a>] -         Add ST_MakeEnvelope
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-654'>SEDONA-654</a>] -         Add ST_RotateY
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-655'>SEDONA-655</a>] -         DBSCAN
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-656'>SEDONA-656</a>] -         Add ST_Project
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-658'>SEDONA-658</a>] -         Add ST_Simplify
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-659'>SEDONA-659</a>] -         Upgrade jts version to 1.20.0
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-661'>SEDONA-661</a>] -         Local Outlier Factor
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-664'>SEDONA-664</a>] -         Add native GeoPackage reader
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-666'>SEDONA-666</a>] -         Add ST_Scale and ST_ScaleGeom
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-667'>SEDONA-667</a>] -         Getis Ord G Local
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-671'>SEDONA-671</a>] -         Spider random spatial data generator
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-675'>SEDONA-675</a>] -         Add ST_InterpolatePoint
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-676'>SEDONA-676</a>] -         Add ST_Perimeter
</li>
</ul>

### Improvement

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-636'>SEDONA-636</a>] -         datatype geometry is not supported when &#39;create table xxx (geom geometry)
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-640'>SEDONA-640</a>] -         Refactor support for multiple spark versions in the build
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-642'>SEDONA-642</a>] -         R – Adapt R package for split version of jars
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-644'>SEDONA-644</a>] -         R – Update for SedonaContext
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-649'>SEDONA-649</a>] -         Fix spelling in Java files
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-653'>SEDONA-653</a>] -         Add lenient mode for RS_Clip
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-663'>SEDONA-663</a>] -         Support spark connect in dataframe api
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-678'>SEDONA-678</a>] -         Fix ST_Length and ST_Length2D behavior
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-679'>SEDONA-679</a>] -         Fix ST_LengthSpheroid behavior
</li>
</ul>

### Task

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-651'>SEDONA-651</a>] -         Add spark prefix to all sedona spark config
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-662'>SEDONA-662</a>] -         Clean Up Dead Code from DBSCAN
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-668'>SEDONA-668</a>] -         Drop the support of Spark 3.0, 3.1, 3.2
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-674'>SEDONA-674</a>] -         Make the rasterio binding for sedona-python work with GDAL 3.10
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-680'>SEDONA-680</a>] -         Remove rasterio from mandatory dependency
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-681'>SEDONA-681</a>] -         Bump GeoTools version from 28.2 to 28.5
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-683'>SEDONA-683</a>] -         Exclude some repetitive dependencies
</li>
</ul>

## Sedona 1.6.1

Sedona 1.6.1 is compiled against Spark 3.3 / Spark 3.4 / Spark 3.5, Flink 1.19, Snowflake 7+, Java 8.

This release is a maintenance release that includes bug fixes and minor improvements.

### New Contributors

* @zhangfengcdt made their first contribution in https://github.com/apache/sedona/pull/1431
* @james-willis made their first contribution in https://github.com/apache/sedona/pull/1453

### Highlights

* [X] Add native DataFrame based GeoJSON reader and writer
* [X] 48 new ST functions added
* [X] GeoParquet reader and writer supports GeoParquet 1.1.0 covering column
* [X] Improve the error handling of ST functions so that the error message includes the geometry that caused the error

### API breaking changes

* [X] The following raster functions now return struct type outputs instead of array types.
   * RS_Metadata
   * RS_SummaryStatsAll
   * RS_ZonalStatsAll
   * RS_GeoTransform

### Bug

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-560'>SEDONA-560</a>] -         Spatial join involving dataframe containing 0 partition throws exception
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-561'>SEDONA-561</a>] -         Failed to run examples in the core.showcase package
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-580'>SEDONA-580</a>] -         New instances of RasterUDT object is not equal to the RasterUDT case object
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-581'>SEDONA-581</a>] -         SedonaKepler fails to reload if a raster column exists
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-605'>SEDONA-605</a>] -         RS_AsRaster(useGeometryExtent=false) does not work with reference rasters with scaleX/Y &lt; 1
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-608'>SEDONA-608</a>] -         Fix ST_IsPolygonCW, ST_IsPolygonCCW, ST_ForcePolygonCW and ST_ForcePolygonCCW
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-609'>SEDONA-609</a>] -         Fix python 3.12 build issue caused by binary compatibility issues with numpy 2.0.0
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-611'>SEDONA-611</a>] -         Cannot write rasters to S3 on EMR
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-618'>SEDONA-618</a>] -         Maven build failed with javadoc classes and package list files missing
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-624'>SEDONA-624</a>] -         Distance join throws java.lang.reflect.InvocationTargetException when working with aggregation functions
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-626'>SEDONA-626</a>] -         SRID of geometries returned by many ST functions are incorrect
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-628'>SEDONA-628</a>] -         Python DataFrame Functions Cannot Be Imported As Documented
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-639'>SEDONA-639</a>] -         ST_Split may produce inaccurate results when splitting linestrings
</li>
</ul>

### New Feature

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-462'>SEDONA-462</a>] -         ST_IsValidDetail
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-486'>SEDONA-486</a>] -         Implement ST_MMin
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-487'>SEDONA-487</a>] -         Implement ST_MMax
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-562'>SEDONA-562</a>] -         Add native DataFrame based GeoJSON reader and writer
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-563'>SEDONA-563</a>] -         Add ST_GeomFromEWKB
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-564'>SEDONA-564</a>] -         Add ST_NumInteriorRing
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-565'>SEDONA-565</a>] -         Add ST_ForceRHR
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-566'>SEDONA-566</a>] -         Add ST_TriangulatePolygon
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-567'>SEDONA-567</a>] -         Add ST_M
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-569'>SEDONA-569</a>] -         Add ST_PointZM
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-570'>SEDONA-570</a>] -         Add ST_PointM
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-571'>SEDONA-571</a>] -         Add ST_MMin
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-572'>SEDONA-572</a>] -         Add ST_PointFromWKB
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-573'>SEDONA-573</a>] -         Add ST_HasM
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-574'>SEDONA-574</a>] -         Add ST_MMax
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-575'>SEDONA-575</a>] -         Add ST_LineFromWKB
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-576'>SEDONA-576</a>] -         Add ST_HasZ
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-577'>SEDONA-577</a>] -         Add ST_GeometryFromText
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-578'>SEDONA-578</a>] -         Add ST_Points
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-579'>SEDONA-579</a>] -         Add ST_AsHEXEWKB
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-582'>SEDONA-582</a>] -         Add ST_PointFromGeoHash
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-583'>SEDONA-583</a>] -         Add ST_Length2D
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-584'>SEDONA-584</a>] -         Add ST_Zmflag
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-585'>SEDONA-585</a>] -         Add ST_ForceCollection
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-586'>SEDONA-586</a>] -         Add ST_Force3DZ
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-587'>SEDONA-587</a>] -         Add ST_Force3DM
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-588'>SEDONA-588</a>] -         Add ST_Force4D
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-589'>SEDONA-589</a>] -         Add ST_LongestLine
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-590'>SEDONA-590</a>] -         Add ST_GeomColFromText
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-591'>SEDONA-591</a>] -         Add ST_MaxDistance
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-592'>SEDONA-592</a>] -         Add ST_MPointFromText
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-593'>SEDONA-593</a>] -         Add ST_Relate
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-594'>SEDONA-594</a>] -         Add ST_RelatedMatch
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-595'>SEDONA-595</a>] -         Add ST_LineStringFromWKB
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-596'>SEDONA-596</a>] -         Add ST_SimplifyVW
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-597'>SEDONA-597</a>] -         Add ST_SimplifyPolygonHull
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-598'>SEDONA-598</a>] -         Add ST_UnaryUnion
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-599'>SEDONA-599</a>] -         Add ST_MinimumClearance
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-600'>SEDONA-600</a>] -         Add ST_MinimumClearanceLine
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-601'>SEDONA-601</a>] -         Add ST_DelaunyTriangles
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-602'>SEDONA-602</a>] -         Add ST_LocateAlong
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-603'>SEDONA-603</a>] -         Add ST_MakePointM
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-604'>SEDONA-604</a>] -         Add ST_AddMeasure
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-606'>SEDONA-606</a>] -         Add ST_IsValidDetail
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-607'>SEDONA-607</a>] -         Include Geometry in ST Function Exceptions
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-610'>SEDONA-610</a>] -         Add ST_IsValidTrajectory
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-615'>SEDONA-615</a>] -         Add ST_MaximumInscribedCircle
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-617'>SEDONA-617</a>] -         Add ST_Rotate
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-625'>SEDONA-625</a>] -         Add ST_GeneratePoints
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-627'>SEDONA-627</a>] -         Writing covering column metadata to GeoParquet files
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-631'>SEDONA-631</a>] -         Add ST_Expand
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-643'>SEDONA-643</a>] -         Fix Flink constructor functions signatures
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-645'>SEDONA-645</a>] -         Add ST_RotateX
</li>
</ul>

### Improvement

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-558'>SEDONA-558</a>] -         Fix and improve SedonaPyDeck behavior
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-559'>SEDONA-559</a>] -         Make the flink example work
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-568'>SEDONA-568</a>] -         Refactor TestBaseScala to use method instead of a class-level variable for sparkSession
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-616'>SEDONA-616</a>] -         Apply spotless to snowflake module
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-620'>SEDONA-620</a>] -         Simplify Java if statements
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-621'>SEDONA-621</a>] -         Remove redundant call to `toString()`
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-622'>SEDONA-622</a>] -         Improve SedonaPyDeck behavior
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-623'>SEDONA-623</a>] -         Simplify Java `if` statements
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-629'>SEDONA-629</a>] -         Return Structs for RS_ Functions
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-632'>SEDONA-632</a>] -         Don&#39;t use a conventional output committer when writing raster files using df.write.format(&quot;raster&quot;)
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-633'>SEDONA-633</a>] -         Add tileWidth and tileHeight fields to the result of RS_Metadata
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-634'>SEDONA-634</a>] -         Support omitting tileWidth and tileHeight parameters when calling RS_Tile or RS_TileExplode on rasters with decent tiling scheme
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-635'>SEDONA-635</a>] -         Allow feature and feature collection format in ST_AsGeoJSON
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-637'>SEDONA-637</a>] -         Show spatial filters pushed to GeoParquet scans in the query plan
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-638'>SEDONA-638</a>] -         Send telemetry data asynchronously to avoid blocking the initialization of SedonaContext
</li>
</ul>

### Task

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-101'>SEDONA-101</a>] -         Add Scala Formatter to MVN
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-102'>SEDONA-102</a>] -         Java Code Formatting using formatter plugin
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-553'>SEDONA-553</a>] -         Update Sedona docker to use newer GeoPandas
</li>
</ul>

## Sedona 1.6.0

Sedona 1.6.0 is compiled against Spark 3.3 / Spark 3.4 / Spark 3.5, Flink 1.19, Snowflake 7+, Java 8.

### New Contributors

* @mpetazzoni made their first contribution in https://github.com/apache/sedona/pull/1216
* @sebdiem made their first contribution in https://github.com/apache/sedona/pull/1217
* @guilhem-dvr made their first contribution in https://github.com/apache/sedona/pull/1229
* @niklas-petersen made their first contribution in https://github.com/apache/sedona/pull/1252
* @mebrein made their first contribution in https://github.com/apache/sedona/pull/1334
* @docete made their first contribution in https://github.com/apache/sedona/pull/1409

### Highlights

* [X] Sedona is now compatible with Shapely 2.0 and GeoPandas 0.11.1+.
* [X] Sedona added enhanced support for geography data. This includes
    * ST_Buffer with spheroid distance
    * ST_BestSRID to find the best SRID for a geometry
    * ST_ShiftLongitude to shift the longitude of a geometry to mitigate the issue of crossing the date line
    * ST_CrossesDateLine to check if a geometry crosses the date line
    * ST_DWithin now supports spheroid distance
* [X] **Sedona Spark** Sedona Raster allows RS_ReropjectMatch to wrap the extent of one raster to another raster, similar to [RasterArray.reproject_match function in rioxarray](https://corteva.github.io/rioxarray/html/rioxarray.html#rioxarray.raster_array.RasterArray.reproject_match)
* [X] **Sedona Spark** Sedona Raster now supports Rasterio and NumPy UDF by `raster.as_numpy`, `raster.as_numpy_masked`, `raster.as_rasterio`. You can perform any native function from rasterio and numpy and run them in parallel. See the example below.

```python
from pyspark.sql.types import DoubleType


def mean_udf(raster):
    return float(raster.as_numpy().mean())


sedona.udf.register("mean_udf", mean_udf, DoubleType())
df_raster.withColumn("mean", expr("mean_udf(rast)")).show()
```

### Bug

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-532'>SEDONA-532</a>] - Sedona Spark SQL optimizer cannot optimize joins with complex conditions
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-543'>SEDONA-543</a>] - RS_Union_aggr gives referenceRaster is null error when run on cluster
</li>
</ul>

### New Feature

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-467'>SEDONA-467</a>] - Add optimized join support for ST_DWithin
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-468'>SEDONA-468</a>] - Add provision to use spheroid distance in ST_DWithin
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-475'>SEDONA-475</a>] - Add RS_NormalizeAll to normalize all bands of a raster
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-480'>SEDONA-480</a>] - Implement ST_S2ToGeom
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-481'>SEDONA-481</a>] - Implements ST_Snap
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-484'>SEDONA-484</a>] - Implement ST_IsPolygonCW
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-488'>SEDONA-488</a>] - ST_Buffer with spheroid distance
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-498'>SEDONA-498</a>] - Add ST_BestSRID
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-499'>SEDONA-499</a>] - Add Spheroidal ST_Buffer
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-504'>SEDONA-504</a>] - Add ST_ShiftLongitude
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-508'>SEDONA-508</a>] - Add ST_CrossesDateLine
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-509'>SEDONA-509</a>] - Add Single Statistic RS_SummaryStats
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-514'>SEDONA-514</a>] - Add RS_SetPixelType
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-516'>SEDONA-516</a>] - Add RS_Interpolate
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-517'>SEDONA-517</a>] - Add RS_MakeRaster for constructing a new raster using given array data as band data
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-518'>SEDONA-518</a>] - Add RS_ReprojectMatch for wrapping the extent of one raster to another raster
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-522'>SEDONA-522</a>] - Add ST_Union with array of Geometry as input
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-533'>SEDONA-533</a>] - Implement ST_Polygonize
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-539'>SEDONA-539</a>] - Support Snowflake geography type
</li>
</ul>

### Improvement

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-483'>SEDONA-483</a>] - Implements ST_IsPolygonCCW
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-493'>SEDONA-493</a>] - Update default behavior of RS_NormalizeAll
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-503'>SEDONA-503</a>] - Support Shapely 2.0 in PySpark binding
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-521'>SEDONA-521</a>] - Change ST_H3ToGeom Behavior
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-549'>SEDONA-549</a>] - RS_Union_aggr should support combining all bands in multi-band rasters
</li>
</ul>

### Task

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-540'>SEDONA-540</a>] - Fix failed ST_Buffer and ST_Snap Snowflake tests
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-550'>SEDONA-550</a>] - Remove the version upper bound of Pandas, GeoPandas
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-557'>SEDONA-557</a>] - Bump Flink from 1.14.x to 1.19.0
</ul>

## Sedona 1.5.3

Sedona 1.5.3 is compiled against Spark 3.3 / Spark 3.4 / Spark 3.5, Flink 1.12, Snowflake 7+, Java 8.

This release is a maintenance release that includes one bug fix on top of Sedona 1.5.2. No new features or major changes are added in this release.

### Bug

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-556'>SEDONA-556</a>] - Hidden requirement for geopandas in apache-sedona 1.5.2
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-555'>SEDONA-555</a>] - Snowflake Native App should not always create a new role
</li>
</ul>

## Sedona 1.5.2

Sedona 1.5.2 is compiled against Spark 3.3 / Spark 3.4 / Spark 3.5, Flink 1.12, Snowflake 7+, Java 8.

This release is a maintenance release that includes bug fixes and minor improvements. No new features or major changes are added in this release.

### New Contributors

* @mpetazzoni made their first contribution in https://github.com/apache/sedona/pull/1216
* @sebdiem made their first contribution in https://github.com/apache/sedona/pull/1217
* @guilhem-dvr made their first contribution in https://github.com/apache/sedona/pull/1229
* @niklas-petersen made their first contribution in https://github.com/apache/sedona/pull/1252
* @mebrein made their first contribution in https://github.com/apache/sedona/pull/1334

### Bug

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-470'>SEDONA-470</a>] - Cannot distinguish between missing or null crs from the result of geoparquet.metadata
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-471'>SEDONA-471</a>] - SedonaKepler cannot work with Uber H3 hex since 1.5.1
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-472'>SEDONA-472</a>] - Adapter API no longer works with unshaded jar
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-473'>SEDONA-473</a>] - cdm-core mistakenly becomes a compile dependency for sedona-spark-shaded
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-477'>SEDONA-477</a>] - Avoid producing rasters with images having non-zero origins
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-478'>SEDONA-478</a>] - Sedona 1.5.1 context initialization fails without GeoTools coverage
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-479'>SEDONA-479</a>] - Fix RS_Normalize: Incorrect behavior for double arrays
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-494'>SEDONA-494</a>] - Raster data source cannot write to HDFS
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-495'>SEDONA-495</a>] - Raster data source uses shared FileSystem connections which lead to race condition
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-497'>SEDONA-497</a>] - SpatialRDD read from multiple Shapefiles has incorrect fieldName property
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-500'>SEDONA-500</a>] - Cannot correctly read data from directories containing multiple shapefiles
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-501'>SEDONA-501</a>] - ST_Split maps to wrong Java-call
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-505'>SEDONA-505</a>] - Treat geometry with SRID=0 as if it was in EPSG:4326 in various raster functions
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-507'>SEDONA-507</a>] - RS_AsImage cannot visualize rasters with non-integral band data
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-510'>SEDONA-510</a>] - geometry columns with snake_case names in GeoParquet files cannot be recognized as geometry column
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-511'>SEDONA-511</a>] - geometry columns with snake_case names in GeoParquet files cannot be recognized as geometry column
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-519'>SEDONA-519</a>] - ST_SubDivide (Snowflake) fails even on documentation example
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-520'>SEDONA-520</a>] - Missing dependencies in Snowflake JAR
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-531'>SEDONA-531</a>] - RDD spatial join in Python throws Not available error
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-534'>SEDONA-534</a>] - Disable Python warning message of finding jars
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-545'>SEDONA-545</a>] - Sedona Python DataFrame API fail due to missing commas
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-548'>SEDONA-548</a>] - Fix Python Dataframe API Constructor registrations
</li>
</ul>

### Improvement

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-474'>SEDONA-474</a>] - Remove manipulation of warnings config
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-506'>SEDONA-506</a>] - Add lenient mode for RS_ZonalStats and RS_ZonalStatsAll
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-512'>SEDONA-512</a>] - Python serializer should report the object type in the error message
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-515'>SEDONA-515</a>] - Add handling for noDataValues in RS_Resample
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-529'>SEDONA-529</a>] - Add basic `EditorConfig` file
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-535'>SEDONA-535</a>] - Add the pull request labeler
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-536'>SEDONA-536</a>] - Add CODEOWNERS file
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-541'>SEDONA-541</a>] - Allow concurrent snowflake testers
</li>
</ul>

### Test

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-513'>SEDONA-513</a>] - Add pre-commit hook `mixed-line-ending`
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-523'>SEDONA-523</a>] - Add pre-commit hook `fix-byte-order-marker`
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-524'>SEDONA-524</a>] - Clean up the `pre-commit` config
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-525'>SEDONA-525</a>] - Add two more pre-commit hooks
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-528'>SEDONA-528</a>] - Add `pre-commit` hook `check-yaml`
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-530'>SEDONA-530</a>] - Add `pre-commit` hook `debug-statements`
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-537'>SEDONA-537</a>] - Add pre-commit hook `requirements-txt-fixer`
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-538'>SEDONA-538</a>] - Add four more pre-commit hooks
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-542'>SEDONA-542</a>] - Add `pre-commit` hook `check-executables-have-shebangs`
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-544'>SEDONA-544</a>] - Add `ruff-pre-commit` for `Python` linting
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-546'>SEDONA-546</a>] - Python linting enable rule `E712`
</li>
</ul>

### Task

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-469'>SEDONA-469</a>] - Update Sedona docker and binder to use 1.5.1
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-496'>SEDONA-496</a>] - Dependabot: reduce the open pull requests limit to 2
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-526'>SEDONA-526</a>] - Upgrade `actions/setup-java` to `v4`
</li>
</ul>

## Sedona 1.5.1

Sedona 1.5.1 is compiled against Spark 3.3 / Spark 3.4 / Spark 3.5, Flink 1.12, Snowflake 7+, Java 8.

### Highlights

* [X] **Sedona Snowflake** Add support for Snowflake
* [X] **Sedona Spark** Support Spark 3.5
* [X] **Sedona Spark** Support Snowflake 7+
* [X] **Sedona Spark** Added 20+ raster functions (or variants)
* [X] **Sedona Spark/Flink/Snowflake** Added 7 vector functions (or variants)
* [X] **Sedona Spark** GeoParquet reader and writer supports projjson in metadata
* [X] **Sedona Spark** GeoParquet reader and writer conform to GeoParquet spec 1.0.0 instead of 1.0.0-beta1
* [X] **Sedona Spark** Added a legacyMode in GeoParquet reader for 1.5.1+ users to read Parquet files written by Sedona 1.3.1 and earlier
* [X] **Sedona Spark** Fixed a bug in GeoParquet writer so 1.3.1 and earlier users can read Parquet files written by 1.5.1+

### Behavior change

* All raster functions that take a geometry will implicitly transform the CRS of the geometry if needed.
* The default CRS for these functions is 4326 for raster and geometry involved in raster functions, if not specified.
* KeplerGL and DeckGL become optional dependencies for Sedona Spark Python.

### New Contributors

* @hongbo-miao made their first contribution in https://github.com/apache/sedona/pull/1063
* @prantogg made their first contribution in https://github.com/apache/sedona/pull/1122
* @MyEnthusiastic made their first contribution in https://github.com/apache/sedona/pull/1130
* @duhaode520 made their first contribution in https://github.com/apache/sedona/pull/1193

### Bug

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-414'>SEDONA-414</a>] - ST_MakeLine in sedona-spark does not work with array inputs
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-417'>SEDONA-417</a>] - Fix SedonaUtils.display_image
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-419'>SEDONA-419</a>] - SedonaKepler and SedonaPyDeck should not be in `sedona.spark`
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-420'>SEDONA-420</a>] - Make SedonaKepler and SedonaPydeck optional dependencies
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-424'>SEDONA-424</a>] - Specify jt-jiffle as a provided dependency
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-426'>SEDONA-426</a>] - Change cloning of rasters to be able to include metadata.
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-440'>SEDONA-440</a>] - GeoParquet reader should support filter pushdown on nested fields
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-443'>SEDONA-443</a>] - Upload-artifact leads to 503 error
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-453'>SEDONA-453</a>] - Performance degrade when indexing points using Quadtree
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-456'>SEDONA-456</a>] - SedonaKepler cannot work with geopandas &gt;= 0.13.0 correctly
</li>
</ul>

### New Feature

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-369'>SEDONA-369</a>] - Add ST_DWITHIN
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-411'>SEDONA-411</a>] - Add RS_Rotation
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-413'>SEDONA-413</a>] - Add buffer parameters to ST_Buffer
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-415'>SEDONA-415</a>] - Add optional parameter to ST_Transform
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-421'>SEDONA-421</a>] - Add RS_Clip
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-422'>SEDONA-422</a>] - Add a feature in RS_SetBandNoDataValue and fix NoDataValue in RS_Clip
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-427'>SEDONA-427</a>] - Add RS_RasterToWorldCoord
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-428'>SEDONA-428</a>] - Add RS_ZonalStats &amp; RS_ZonalStatsAll
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-430'>SEDONA-430</a>] - geoparquet writer should have an option called `writeToCrs`
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-431'>SEDONA-431</a>] - Add RS_PixelAsPoints
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-432'>SEDONA-432</a>] - Add RS_PixelAsCentroids
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-433'>SEDONA-433</a>] - Improve RS_SummaryStats performance
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-435'>SEDONA-435</a>] - Add RS_PixelAsPolygons
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-438'>SEDONA-438</a>] - Add NetCDF reader to Sedona
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-439'>SEDONA-439</a>] - Add RS_Union_Aggr
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-441'>SEDONA-441</a>] - Implement ST_LineLocatePoint
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-449'>SEDONA-449</a>] - Add two raster column support to RS_MapAlgebra
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-455'>SEDONA-455</a>] - Add a new data source namely geoparquet.metadata
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-459'>SEDONA-459</a>] - Add Snowflake support
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-460'>SEDONA-460</a>] - RS_Tile and RS_TileExplode
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-461'>SEDONA-461</a>] - ST_IsValidReason
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-465'>SEDONA-465</a>] - Support reading legacy parquet files written by Apache Sedona &lt;= 1.3.1-incubating
</li>
</ul>

### Improvement

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-339'>SEDONA-339</a>] - Skip irrelevant GitHub actions
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-416'>SEDONA-416</a>] - importing SedonaContext, kepler.gl is not found.
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-429'>SEDONA-429</a>] - geoparquet reader/writer should print &quot;1.0.0&quot; in its version
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-434'>SEDONA-434</a>] - Improve reliability by resolve the nondeterministic of the order of the Map
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-436'>SEDONA-436</a>] - Fix RS_SetValues bug
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-437'>SEDONA-437</a>] - Add implicit CRS transformation
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-446'>SEDONA-446</a>] - Add floating point datatype support in RS_AsBase64
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-448'>SEDONA-448</a>] - RS_SetBandNoDataValue should have `replace` option
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-454'>SEDONA-454</a>] - Change the default value of sedona.global.indextype from quadtree to rtree
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-457'>SEDONA-457</a>] - Don&#39;t write GeometryUDT into org.apache.spark.sql.parquet.row.metadata when writing GeoParquet files
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-464'>SEDONA-464</a>] - ST_Valid should have integer flags
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-466'>SEDONA-466</a>] - RS_AsRaster does not use the weight and height of the raster in its parameters.
</li>
</ul>

### Test

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-410'>SEDONA-410</a>] - pre-commit: check that scripts with shebangs are executable
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-412'>SEDONA-412</a>] - pre-commit: add hook `end-of-file-fixer`
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-423'>SEDONA-423</a>] - pre-commit: apply hook `end-of-file-fixer` to more files
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-442'>SEDONA-442</a>] - pre-commit: add hook markdown-lint
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-444'>SEDONA-444</a>] - pre-commit: add hook to trim trailing whitespace
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-445'>SEDONA-445</a>] - pre-commit: apply hook end-of-file-fixer to more files
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-447'>SEDONA-447</a>] - pre-commit: apply end-of-file-fixer to more files
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-463'>SEDONA-463</a>] - Add a Makefile for convenience
</li>
</ul>

### Task

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-450'>SEDONA-450</a>] - Support Spark 3.5
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-458'>SEDONA-458</a>] - The docs should have examples for UDF
</li>
</ul>

## Sedona 1.5.0

Sedona 1.5.0 is compiled against Spark 3.3 / Spark 3.4 / Flink 1.12, Java 8.

### Highlights

**API breaking changes**:

* The following functions in Sedona requires the input data must be in longitude/latitude order otherwise they might throw errors. You can use `FlipCoordinates` to swap X and Y.
	* ST_Transform
	* ST_DistanceSphere
	* ST_DistanceSpheroid
	* ST_GeoHash
	* All ST_H3 functions
	* All ST_S2 functions
	* All RS constructors
	* All RS predicates
	* Spark RDD: CRStransform
* Rename `RS_Count` to `RS_CountValue`
* Drop `RS_HTML`
* Unshaded Sedona Spark code are all merged to a single jar `sedona-spark`

**New features**

* Add 18 more ST functions for vector data processing in Sedona Spark and Sedona Flink
* Add 36 more RS functions in Sedona Spark to support [comprehensive raster data ETL and analytics](../tutorial/raster.md)
	* You can now directly join vector and raster datasets together
	* Flexible map algebra equations: `SELECT RS_MapAlgebra(rast, 'D', 'out = (rast[3] - rast[0]) / (rast[3] + rast[0]);') as ndvi FROM raster_table`
* Add native support of [Uber H3 functions](../api/sql/Geometry-Functions.md#spatial-indexing) in Sedona Spark and Sedona Flink.
* Add SedonaKepler and SedonaPyDeck for [interactive map visualization](../tutorial/sql.md#visualize-query-results) on Sedona Spark.

### Bug

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-318'>SEDONA-318</a>] - SerDe for RasterUDT performs poorly
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-319'>SEDONA-319</a>] - RS_AddBandFromArray does not always produce serializable rasters
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-322'>SEDONA-322</a>] - The &quot;Scala and Java build&quot; CI job occasionally fail
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-325'>SEDONA-325</a>] - RS_FromGeoTiff is leaking file descriptors
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-329'>SEDONA-329</a>] - Remove geometry_col parameter from SedonaKepler APIs
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-330'>SEDONA-330</a>] - Fix bugs in SedonaPyDeck
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-332'>SEDONA-332</a>] - RS_Value and RS_Values don&#39;t need to fetch all the pixel data
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-337'>SEDONA-337</a>] - Failure falling back to pure python implementation when geomserde_speedup is unavailable
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-338'>SEDONA-338</a>] - Refactor Raster construction in sedona to use AffineTransform instead of envelope
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-358'>SEDONA-358</a>] - Refactor Functions to remove geotools dependency for most vector functions
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-362'>SEDONA-362</a>] - RS_BandAsArray truncates the decimal part of float/double pixel values.
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-373'>SEDONA-373</a>] - Move RasterPredicates to correct raster package to prevent redundant imports
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-394'>SEDONA-394</a>] - fix RS_Band data type bug
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-401'>SEDONA-401</a>] - Handle null values in RS_AsMatrix
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-402'>SEDONA-402</a>] - Floor grid coordinates received from geotools
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-403'>SEDONA-403</a>] - Add Null tolerance to RS_AddBandFromArray
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-405'>SEDONA-405</a>] - Sedona driver Out of Memory on 1.4.1
</li>
</ul>

### New Feature

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-200'>SEDONA-200</a>] - Add ST_CoordDim to Sedona
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-213'>SEDONA-213</a>] - Add ST_BoundingDiagonal to Sedona
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-237'>SEDONA-237</a>] - Implement ST_Dimension
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-238'>SEDONA-238</a>] - Implement OGC GeometryType
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-293'>SEDONA-293</a>] - Implement ST_IsCollection
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-294'>SEDONA-294</a>] - Implement ST_Angle
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-295'>SEDONA-295</a>] - Implement ST_LineInterpolatePoint in Flink
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-296'>SEDONA-296</a>] - Implement ST_Multi in Sedona Flink
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-298'>SEDONA-298</a>] - Implement ST_ClosestPoint
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-299'>SEDONA-299</a>] - Implement ST_FrechetDistance
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-300'>SEDONA-300</a>] - Implement ST_HausdorffDistance
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-301'>SEDONA-301</a>] - Implement ST_Affine
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-303'>SEDONA-303</a>] - Port all Sedona Spark functions to Sedona Flink
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-310'>SEDONA-310</a>] - Add ST_Degrees to sedona
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-314'>SEDONA-314</a>] - Support Optimized join on ST_HausdorffDistance
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-315'>SEDONA-315</a>] - Support Optimized join on ST_FrechetDistance
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-321'>SEDONA-321</a>] - Implement RS_Intersects(raster, geom)
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-323'>SEDONA-323</a>] - Add wrapper for KeplerGl visualization in sedona
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-328'>SEDONA-328</a>] - Add wrapper for pydeck visualizations in sedona
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-331'>SEDONA-331</a>] - Add RS_Height and RS_Width
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-334'>SEDONA-334</a>] - Add ScaleX and ScaleY
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-335'>SEDONA-335</a>] - Add RS_PixelAsPoint
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-336'>SEDONA-336</a>] - Add RS_UpperLeftX and RS_UpperLeftY
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-340'>SEDONA-340</a>] - Add RS_ConvexHull
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-343'>SEDONA-343</a>] - Add raster predicates: Contains and Within
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-344'>SEDONA-344</a>] - Add RS_RasterToWorldCoordX, RS_RasterToWorldCoordY
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-346'>SEDONA-346</a>] - Add RS_WorldToRaster APIs
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-353'>SEDONA-353</a>] - Add RS_BandNoDataValue
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-354'>SEDONA-354</a>] - Add RS_SkewX and RS_SkewY
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-355'>SEDONA-355</a>] - Add RS_BandPixelType
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-357'>SEDONA-357</a>] - Implement ST_VoronoiPolygons
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-359'>SEDONA-359</a>] - Add RS_GeoReference
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-361'>SEDONA-361</a>] - Add RS_MapAlgebra for performing map algebra operations using simple expressions
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-363'>SEDONA-363</a>] - Add RS_PixelAsPolygon
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-364'>SEDONA-364</a>] - Add RS_MinConvexHull
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-366'>SEDONA-366</a>] - Add RS_Count
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-367'>SEDONA-367</a>] - Add RS_PixelAsCentroid
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-368'>SEDONA-368</a>] - Add RS_SummaryStats
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-371'>SEDONA-371</a>] - Add optimized join support for raster-vector and raster-raster(if any) joins
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-372'>SEDONA-372</a>] - Add RS_SetGeoReference
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-375'>SEDONA-375</a>] - Add RS_SetBandNoDataValue
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-376'>SEDONA-376</a>] - Add RS_SetValues
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-378'>SEDONA-378</a>] - Add RS_SetValue
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-379'>SEDONA-379</a>] - Add RS_AsBase64
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-383'>SEDONA-383</a>] - Add RS_Band
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-387'>SEDONA-387</a>] - Add RS_BandIsNoData
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-388'>SEDONA-388</a>] - Add RS_AsRaster
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-391'>SEDONA-391</a>] - Add RS_AsMatrix
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-393'>SEDONA-393</a>] - Add RS_AsPNG
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-395'>SEDONA-395</a>] - Add RS_AsImage
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-396'>SEDONA-396</a>] - Add RS_SetValues Geometry variant
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-398'>SEDONA-398</a>] - Add RS_AddBand
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-404'>SEDONA-404</a>] - Add RS_Resample
</li>
</ul>

### Improvement

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-39'>SEDONA-39</a>] - Fix the Lon/lat order issue in Sedona
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-114'>SEDONA-114</a>] - Add ST_MakeLine to Apache Sedona
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-142'>SEDONA-142</a>] - Add ST_Collect to Flink Catalog
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-311'>SEDONA-311</a>] - Refactor InferredExpression to handle functions with arbitrary arity
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-313'>SEDONA-313</a>] - Refactor ST_Affine to support signature like PostGIS
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-324'>SEDONA-324</a>] - R – Fix failing tests
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-326'>SEDONA-326</a>] - Improve raster band algebra functions for easier preprocessing of raster data
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-327'>SEDONA-327</a>] - Refactor InferredExpression to handle GridCoverage2D
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-333'>SEDONA-333</a>] - Support EWKT parser in ST_GeomFromWKT
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-347'>SEDONA-347</a>] - Centralize usages of transform()
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-350'>SEDONA-350</a>] - Refactor RS_AddBandFromArray to allow adding a custom noDataValue
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-352'>SEDONA-352</a>] - Refactor MakeEmptyRaster to allow setting custom datatype for the raster
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-360'>SEDONA-360</a>] - Handle nodata values of raster bands in a more concise way
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-365'>SEDONA-365</a>] - Refactor RS_Count to RS_CountValue
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-374'>SEDONA-374</a>] - RS predicates should support (geom, rast) and (rast, rast) as arguments, and use the convex hull of rasters for spatial relationship testing
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-385'>SEDONA-385</a>] - Set the Maven Central to be the first repository to check
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-386'>SEDONA-386</a>] - Speed up GridCoverage2D serialization
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-392'>SEDONA-392</a>] - Add five more pre-commit hooks
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-399'>SEDONA-399</a>] - Support Uber H3 cells
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-400'>SEDONA-400</a>] - pre-commit add hook to ensure that links to vcs websites are permalinks
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-408'>SEDONA-408</a>] - Set a reasonable default size for RasterUDT
</li>
</ul>

### Task

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-316'>SEDONA-316</a>] - Refactor Sedona Jupyter notebook examples with unified SedonaContext entrypoint
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-317'>SEDONA-317</a>] - Change map visualization in Jupyter notebooks with KeplerGL
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-341'>SEDONA-341</a>] - Move RS_Envelope to GeometryFunctions
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-356'>SEDONA-356</a>] - Change CRS transformation from lat/lon to lon/lat order
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-370'>SEDONA-370</a>] - Completely drop the old GeoTiff reader and writer
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-377'>SEDONA-377</a>] - Change sphere/spheroid functions to work with coordinates in lon/lat order
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-380'>SEDONA-380</a>] - Merge all Sedona Spark module to a single module
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-381'>SEDONA-381</a>] - Merge python-adapter to sql module
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-382'>SEDONA-382</a>] - Merge SQL and Core module to a single Spark module
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-384'>SEDONA-384</a>] - Merge viz module to the spark module
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-397'>SEDONA-397</a>] - Move Map Algebra functions
</li>
</ul>

## Sedona 1.4.1

Sedona 1.4.1 is compiled against Spark 3.3 / Spark 3.4 / Flink 1.12, Java 8.

### Highlights

* [X] **Sedona Spark** More raster functions and bridge RasterUDT and Map Algebra operators. See [Raster based operators](../api/sql/Raster-Functions.md#raster-operators) and [Raster to Map Algebra operators](../api/sql/Raster-Functions.md#raster-map-algebra-operators).
* [X] **Sedona Spark & Flink** Added geodesic / geography functions:
    * ST_DistanceSphere
    * ST_DistanceSpheroid
    * ST_AreaSpheroid
    * ST_LengthSpheroid
* [X] **Sedona Spark & Flink** Introduced `SedonaContext` to unify Sedona entry points.
* [X] **Sedona Spark** Support Spark 3.4.
* [X] **Sedona Spark** Added a number of new ST functions.
* [X] **Zeppelin** Zeppelin helium plugin supports plotting geometries like linestring, polygon.

### API change

* **Sedona Spark & Flink** Introduced a new entry point called SedonaContext to unify all Sedona entry points in different compute engines and deprecate old Sedona register entry points. Users no longer have to register Sedona kryo serializer and import many tedious Python classes.
    * **Sedona Spark**:
        * Scala:

        ```scala
        import org.apache.sedona.spark.SedonaContext
        val sedona = SedonaContext.create(SedonaContext.builder().master("local[*]").getOrCreate())
        sedona.sql("SELECT ST_GeomFromWKT(XXX) FROM")
        ```

        * Python:

        ```python
        from sedona.spark import *

        config = (
            SedonaContext.builder()
            .config(
                "spark.jars.packages",
                "org.apache.sedona:sedona-spark-shaded-3.3_2.12:1.4.1,"
                "org.datasyslab:geotools-wrapper:1.4.0-28.2",
            )
            .getOrCreate()
        )
        sedona = SedonaContext.create(config)
        sedona.sql("SELECT ST_GeomFromWKT(XXX) FROM")
        ```

    * **Sedona Flink**:

    ```java
    import org.apache.sedona.flink.SedonaContext;
    StreamTableEnvironment sedona = SedonaContext.create(env, tableEnv);
    sedona.sqlQuery("SELECT ST_GeomFromWKT(XXX) FROM");
    ```

### Bug

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-266'>SEDONA-266</a>] - RS_Values throws UnsupportedOperationException for shuffled point arrays
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-267'>SEDONA-267</a>] - Cannot pip install apache-sedona 1.4.0 from source distribution
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-273'>SEDONA-273</a>] - Set a upper bound for Shapely, Pandas and GeoPandas
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-277'>SEDONA-277</a>] - Sedona spark artifacts for scala 2.13 do not have proper POMs
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-283'>SEDONA-283</a>] - Artifacts were deployed twice when running mvn clean deploy
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-284'>SEDONA-284</a>] - Property values in dependency deduced POMs for shaded modules were not substituted
</li>
</ul>

### New Feature

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-196'>SEDONA-196</a>] - Add ST_Force3D to Sedona
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-239'>SEDONA-239</a>] - Implement ST_NumPoints
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-264'>SEDONA-264</a>] - zeppelin helium plugin supports plotting geometry like linestring, polygon
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-280'>SEDONA-280</a>] - Add ST_GeometricMedian
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-281'>SEDONA-281</a>] - Support geodesic / geography functions
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-286'>SEDONA-286</a>] - Support optimized distance join on ST_DistanceSpheroid and ST_DistanceSphere
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-287'>SEDONA-287</a>] - Use SedonaContext to unify Sedona entry points
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-292'>SEDONA-292</a>] - Bridge Sedona Raster and Map Algebra operators
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-297'>SEDONA-297</a>] - Implement ST_NRings
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-302'>SEDONA-302</a>] - Implement ST_Translate
</li>
</ul>

### Improvement

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-167'>SEDONA-167</a>] - Add __pycache__ to Python .gitignore
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-265'>SEDONA-265</a>] - Migrate all ST functions to Sedona Inferred Expressions
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-269'>SEDONA-269</a>] - Add data source for writing binary files
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-270'>SEDONA-270</a>] - Remove redundant serialization for rasters
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-271'>SEDONA-271</a>] - Add raster function RS_SRID
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-274'>SEDONA-274</a>] - Move all ST function logics to Sedona common
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-275'>SEDONA-275</a>] - Add raster function RS_SetSRID
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-276'>SEDONA-276</a>] - Add support for Spark 3.4
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-279'>SEDONA-279</a>] - Sedona-Flink should not depend on Sedona-Spark modules
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-282'>SEDONA-282</a>] - R – Add raster write function
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-290'>SEDONA-290</a>] - RDD Spatial Joins should follow the iterator model
</li>
</ul>

## Sedona 1.4.0

Sedona 1.4.0 is compiled against, Spark 3.3 / Flink 1.12, Java 8.

### Highlights

* [X] **Sedona Spark & Flink** Serialize and deserialize geometries 3 - 7X faster
* [X] **Sedona Spark & Flink** Google S2 based spatial join for fast approximate point-in-polygon join. See [Join query in Spark](../api/sql/Optimizer.md#google-s2-based-approximate-equi-join) and [Join query in Flink](../tutorial/flink/sql.md#join-query)
* [X] **Sedona Spark** Pushdown spatial predicate on GeoParquet to reduce memory consumption by 10X: see [explanation](../api/sql/Optimizer.md#push-spatial-predicates-to-geoparquet)
* [X] **Sedona Spark** Automatically use broadcast index spatial join for small datasets
* [X] **Sedona Spark** New RasterUDT added to Sedona GeoTiff reader.
* [X] **Sedona Spark** A number of bug fixes and improvement to the Sedona R module.

### API change

* **Sedona Spark & Flink** Packaging strategy changed. See [Maven Coordinate](maven-coordinates.md). Please change your Sedona dependencies if needed. We recommend `sedona-spark-shaded-3.0_2.12-1.4.0` and `sedona-flink-shaded_2.12-1.4.0`
* **Sedona Spark & Flink** GeoTools-wrapper version upgraded. Please use `geotools-wrapper-1.4.0-28.2`.

### Behavior change

* **Sedona Flink** Sedona Flink no longer outputs any LinearRing type geometry. All LinearRing are changed to LineString.
* **Sedona Spark** Join optimization strategy changed. Sedona no longer optimizes spatial join when use a spatial predicate together with an equijoin predicate. By default, it prefers equijoin whenever possible. SedonaConf adds a config option called `sedona.join.optimizationmode`, it can be configured as one of the following values:
	* `all`: optimize all joins having spatial predicate in join conditions. This was the behavior of Apache Sedona prior to 1.4.0.
	* `none`: disable spatial join optimization.
	* `nonequi`: only enable spatial join optimization on non-equi joins. This is the default mode.

When `sedona.join.optimizationmode` is configured as `nonequi`, it won't optimize join queries such as `SELECT * FROM A, B WHERE A.x = B.x AND ST_Contains(A.geom, B.geom)`, since it is an equi-join with equi-condition `A.x = B.x`. Sedona will optimize for `SELECT * FROM A, B WHERE ST_Contains(A.geom, B.geom)`

### Bug

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-218'>SEDONA-218</a>] - Flaky test caused by improper handling of null struct values in Adapter.toDf
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-221'>SEDONA-221</a>] - Outer join throws NPE for null geometries
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-222'>SEDONA-222</a>] - GeoParquet reader does not work in non-local mode
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-224'>SEDONA-224</a>] - java.lang.NoSuchMethodError when loading GeoParquet files using Spark 3.0.x ~ 3.2.x
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-225'>SEDONA-225</a>] - Cannot count dataframes loaded from GeoParquet files
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-227'>SEDONA-227</a>] - Python SerDe Performance Degradation
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-230'>SEDONA-230</a>] - rdd.saveAsGeoJSON should generate feature properties with field names
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-233'>SEDONA-233</a>] - Incorrect results for several joins in a single stage
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-236'>SEDONA-236</a>] - Flakey python tests in tests.serialization.test_[de]serializers
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-242'>SEDONA-242</a>] - Update jars dependencies in Sedona R to Sedona 1.4.0 version
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-250'>SEDONA-250</a>] - R Deprecate use of Spark 2.4
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-252'>SEDONA-252</a>] - Fix disabled RS_Base64 test
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-255'>SEDONA-255</a>] - R – Translation issue for ST_Point and ST_PolygonFromEnvelope
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-258'>SEDONA-258</a>] - Cannot directly assign raw spatial RDD to CircleRDD using Python binding
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-259'>SEDONA-259</a>] - Adapter.toSpatialRdd in Python binding does not have valid implementation for specifying custom field names for user data
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-261'>SEDONA-261</a>] - Cannot run distance join using broadcast index join when the distance expression references to attributes from the right-side relation
</li>
</ul>

### New Feature

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-156'>SEDONA-156</a>] - predicate pushdown support for GeoParquet
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-215'>SEDONA-215</a>] - Add ST_ConcaveHull
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-216'>SEDONA-216</a>] - Upgrade jts version to 1.19.0
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-235'>SEDONA-235</a>] - Create ST_S2CellIds in Sedona
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-246'>SEDONA-246</a>] - R GeoTiff read/write
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-254'>SEDONA-254</a>] - R – Add raster type
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-262'>SEDONA-262</a>] - Don&#39;t optimize equi-join by default, add an option to configure when to optimize spatial joins
</li>
</ul>

### Improvement

<ul>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-205'>SEDONA-205</a>] - Use BinaryType in GeometryUDT in Sedona Spark
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-207'>SEDONA-207</a>] - Faster serialization/deserialization of geometry objects
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-212'>SEDONA-212</a>] - Move shading to separate maven modules
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-217'>SEDONA-217</a>] - Automatically broadcast small datasets
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-220'>SEDONA-220</a>] - Upgrade Ubuntu build image from 18.04 to 20.04
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-226'>SEDONA-226</a>] - Support reading and writing GeoParquet file metadata
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-228'>SEDONA-228</a>] - Standardize logging dependencies
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-231'>SEDONA-231</a>] - Redundant Serde Removal
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-234'>SEDONA-234</a>] - ST_Point inconsistencies
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-243'>SEDONA-243</a>] - Improve Sedona R file readers: GeoParquet and Shapefile
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-244'>SEDONA-244</a>] - Align R read/write functions with the Sparklyr framework
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-249'>SEDONA-249</a>] - Add jvm flags for running tests on Java 17
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-251'>SEDONA-251</a>] - Add raster type to Sedona
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-253'>SEDONA-253</a>] - Upgrade geotools to version 28.2
</li>
<li>[<a href='https://issues.apache.org/jira/browse/SEDONA-260'>SEDONA-260</a>] - More intuitive configuration of partition and index-build side of spatial joins in Sedona SQL
</li>
</ul>

## Sedona 1.3.1

This version is a minor release on Sedona 1.3.0 line. It fixes a few critical bugs in 1.3.0. We suggest all 1.3.0 users to migrate to this version.

### Bug fixes

* [SEDONA-204](https://issues.apache.org/jira/browse/SEDONA-204) - Init value in X/Y/Z max should be -Double.MAX
* [SEDONA-206](https://issues.apache.org/jira/browse/SEDONA-206) - Performance regression of ST_Transform in 1.3.0-incubating
* [SEDONA-210](https://issues.apache.org/jira/browse/SEDONA-210) - 1.3.0-incubating doesn't work with Scala 2.12 sbt projects
* [SEDONA-211](https://issues.apache.org/jira/browse/SEDONA-211) - Enforce release managers to use JDK 8
* [SEDONA-201](https://issues.apache.org/jira/browse/SEDONA-201) - Implement ST_MLineFromText and ST_MPolyFromText methods

### New Feature

* [SEDONA-196](https://issues.apache.org/jira/browse/SEDONA-196) - Add ST_Force3D to Sedona
* [SEDONA-197](https://issues.apache.org/jira/browse/SEDONA-197) - Add ST_ZMin, ST_ZMax to Sedona
* [SEDONA-199](https://issues.apache.org/jira/browse/SEDONA-199) - Add ST_NDims to Sedona

### Improvement

* [SEDONA-194](https://issues.apache.org/jira/browse/SEDONA-194) - Merge org.datasyslab.sernetcdf into Sedona
* [SEDONA-208](https://issues.apache.org/jira/browse/SEDONA-208) - Use Spark RuntimeConfig in SedonaConf

!!!note
	Support of Spark 2.X and Scala 2.11 was removed in Sedona 1.3.0+ although some parts of the source code might still be compatible. Sedona 1.3.0+ releases binary for both Scala 2.12 and 2.13.

## Sedona 1.3.0

This version is a major release on Sedona 1.3.0 line and consists of 50 PRs. It includes many new functions, optimization and bug fixes.

### Highlights

* [X] Sedona on Spark in this release is compiled against Spark 3.3.
* [X] Sedona on Flink in this release is compiled against Flink 1.14.
* [X] Scala 2.11 support is removed.
* [X] Spark 2.X support is removed.
* [X] Python 3.10 support is added.
* [X] Aggregators in Flink are added
* [X] Correctness fixes for corner cases in range join and distance join.
* [X] Native GeoParquet read and write (../../tutorial/sql/#load-geoparquet).
    * `df = spark.read.format("geoparquet").option("fieldGeometry", "myGeometryColumn").load("PATH/TO/MYFILE.parquet")`
    * `df.write.format("geoparquet").save("PATH/TO/MYFILE.parquet")`
* [X] DataFrame style API (../../tutorial/sql.md/#dataframe-style-api)
    * `df.select(ST_Point(min_value, max_value).as("point"))`
* [X] Allow WKT format CRS in ST_Transform
    * `ST_Transform(geom, "srcWktString", "tgtWktString")`

```yaml
GEOGCS["WGS 84",
  DATUM["WGS_1984",
  SPHEROID["WGS 84",6378137,298.257223563,
  AUTHORITY["EPSG","7030"]],
  AUTHORITY["EPSG","6326"]],
  PRIMEM["Greenwich",0,
  AUTHORITY["EPSG","8901"]],
  UNIT["degree",0.0174532925199433,
  AUTHORITY["EPSG","9122"]],
  AUTHORITY["EPSG","4326"]]
```

### Bug fixes

  * [SEDONA-119](https://issues.apache.org/jira/browse/SEDONA-119) - ST_Touches join query returns true for polygons whose interiors intersect
  * [SEDONA-136](https://issues.apache.org/jira/browse/SEDONA-136) - Enable testAsEWKT for Flink
  * [SEDONA-137](https://issues.apache.org/jira/browse/SEDONA-137) - Fix ST_Buffer for Flink to work
  * [SEDONA-138](https://issues.apache.org/jira/browse/SEDONA-138) - Fix ST_GeoHash for Flink to work
  * [SEDONA-153](https://issues.apache.org/jira/browse/SEDONA-153) - Python Serialization Fails with Nulls
  * [SEDONA-158](https://issues.apache.org/jira/browse/SEDONA-158) - Fix wrong description about ST_GeometryN in the API docs
  * [SEDONA-169](https://issues.apache.org/jira/browse/SEDONA-169) - Fix ST_RemovePoint in accordance with the API document
  * [SEDONA-178](https://issues.apache.org/jira/browse/SEDONA-178) - Correctness issue in distance join queries
  * [SEDONA-182](https://issues.apache.org/jira/browse/SEDONA-182) - ST_AsText should not return SRID
  * [SEDONA-186](https://issues.apache.org/jira/browse/SEDONA-186) - collecting result rows of a spatial join query with SELECT * fails with serde error
  * [SEDONA-188](https://issues.apache.org/jira/browse/SEDONA-188) - Python warns about missing `jars` even when some are found
  * [SEDONA-193](https://issues.apache.org/jira/browse/SEDONA-193) - ST_AsBinary produces EWKB by mistake

### New Features

  * [SEDONA-94](https://issues.apache.org/jira/browse/SEDONA-94) - GeoParquet  Support For Sedona
  * [SEDONA-125](https://issues.apache.org/jira/browse/SEDONA-125) - Allows customized CRS in ST_Transform
  * [SEDONA-166](https://issues.apache.org/jira/browse/SEDONA-166) - Provide Type-safe DataFrame Style API
  * [SEDONA-168](https://issues.apache.org/jira/browse/SEDONA-168) - Add ST_Normalize to Apache Sedona
  * [SEDONA-171](https://issues.apache.org/jira/browse/SEDONA-171) - Add ST_SetPoint to Apache Sedona

### Improvement

  * [SEDONA-121](https://issues.apache.org/jira/browse/SEDONA-121) - Add equivalent constructors left over from Spark to Flink
  * [SEDONA-132](https://issues.apache.org/jira/browse/SEDONA-132) - Create common module for SQL functions
  * [SEDONA-133](https://issues.apache.org/jira/browse/SEDONA-133) - Allow user-defined schemas in Adapter.toDf()
  * [SEDONA-139](https://issues.apache.org/jira/browse/SEDONA-139) - Fix wrong argument order in Flink unit tests
  * [SEDONA-140](https://issues.apache.org/jira/browse/SEDONA-140) - Update Sedona Dependencies in R Package
  * [SEDONA-143](https://issues.apache.org/jira/browse/SEDONA-143) - Add missing unit tests for the Flink predicates
  * [SEDONA-144](https://issues.apache.org/jira/browse/SEDONA-144) - Add ST_AsGeoJSON to the Flink API
  * [SEDONA-145](https://issues.apache.org/jira/browse/SEDONA-145) - Fix ST_AsEWKT to reserve the Z coordinate
  * [SEDONA-146](https://issues.apache.org/jira/browse/SEDONA-146) - Add missing output functions to the Flink API
  * [SEDONA-147](https://issues.apache.org/jira/browse/SEDONA-147) - Add SRID functions to the Flink API
  * [SEDONA-148](https://issues.apache.org/jira/browse/SEDONA-148) - Add boolean functions to the Flink API
  * [SEDONA-149](https://issues.apache.org/jira/browse/SEDONA-149) - Add Python 3.10 support
  * [SEDONA-151](https://issues.apache.org/jira/browse/SEDONA-151) - Add ST aggregators to Sedona Flink
  * [SEDONA-152](https://issues.apache.org/jira/browse/SEDONA-152) - Add reader/writer functions for GML and KML
  * [SEDONA-154](https://issues.apache.org/jira/browse/SEDONA-154) - Add measurement functions to the Flink API
  * [SEDONA-157](https://issues.apache.org/jira/browse/SEDONA-157) - Add coordinate accessors to the Flink API
  * [SEDONA-159](https://issues.apache.org/jira/browse/SEDONA-159) - Add Nth accessor functions to the Flink API
  * [SEDONA-160](https://issues.apache.org/jira/browse/SEDONA-160) - Fix geoparquetIOTests.scala to cleanup after test
  * [SEDONA-161](https://issues.apache.org/jira/browse/SEDONA-161) - Add ST_Boundary to the Flink API
  * [SEDONA-162](https://issues.apache.org/jira/browse/SEDONA-162) - Add ST_Envelope to the Flink API
  * [SEDONA-163](https://issues.apache.org/jira/browse/SEDONA-163) - Better handle of unsupported types in shapefile reader
  * [SEDONA-164](https://issues.apache.org/jira/browse/SEDONA-164) - Add geometry count functions to the Flink API
  * [SEDONA-165](https://issues.apache.org/jira/browse/SEDONA-165) - Upgrade Apache Rat to 0.14
  * [SEDONA-170](https://issues.apache.org/jira/browse/SEDONA-170) - Add ST_AddPoint and ST_RemovePoint to the Flink API
  * [SEDONA-172](https://issues.apache.org/jira/browse/SEDONA-172) - Add ST_LineFromMultiPoint to Apache Sedona
  * [SEDONA-176](https://issues.apache.org/jira/browse/SEDONA-176) - Make ST_Contains conform with OGC standard, and add ST_Covers and ST_CoveredBy functions.
  * [SEDONA-177](https://issues.apache.org/jira/browse/SEDONA-177) - Support spatial predicates other than INTERSECTS and COVERS/COVERED_BY in RangeQuery.SpatialRangeQuery and JoinQuery.SpatialJoinQuery
  * [SEDONA-181](https://issues.apache.org/jira/browse/SEDONA-181) - Build fails with java.lang.IllegalAccessError: class org.apache.spark.storage.StorageUtils$
  * [SEDONA-189](https://issues.apache.org/jira/browse/SEDONA-189) - Prepare geometries in broadcast join
  * [SEDONA-192](https://issues.apache.org/jira/browse/SEDONA-192) - Null handling in predicates
  * [SEDONA-195](https://issues.apache.org/jira/browse/SEDONA-195) - Add wkt validation and an optional srid to ST_GeomFromWKT/ST_GeomFromText

### Task

* [SEDONA-150](https://issues.apache.org/jira/browse/SEDONA-150) - Drop Spark 2.4 and Scala 2.11 support

## Sedona 1.2.1

This version is a maintenance release on Sedona 1.2.0 line. It includes bug fixes.

Sedona on Spark is now compiled against Spark 3.3, instead of Spark 3.2.

### SQL (for Spark)

Bug fixes:

* [SEDONA-104](https://issues.apache.org/jira/browse/SEDONA-104): Bug in reading band values of GeoTiff images
* [SEDONA-118](https://issues.apache.org/jira/browse/SEDONA-118): Fix the wrong result in ST_Within
* [SEDONA-123](https://issues.apache.org/jira/browse/SEDONA-123): Fix the check for invalid lat/lon in ST_GeoHash

Improvement:

* [SEDONA-96](https://issues.apache.org/jira/browse/SEDONA-96): Refactor ST_MakeValid to use GeometryFixer
* [SEDONA-108](https://issues.apache.org/jira/browse/SEDONA-108): Write support for GeoTiff images
* [SEDONA-122](https://issues.apache.org/jira/browse/SEDONA-122): Overload ST_GeomFromWKB for BYTES column
* [SEDONA-127](https://issues.apache.org/jira/browse/SEDONA-127): Add null safety to ST_GeomFromWKT/WKB/Text
* [SEDONA-129](https://issues.apache.org/jira/browse/SEDONA-129): Support Spark 3.3
* [SEDONA-135](https://issues.apache.org/jira/browse/SEDONA-135): Consolidate and upgrade hadoop dependency

New features:

* [SEDONA-107](https://issues.apache.org/jira/projects/SEDONA/issues/SEDONA-107): Add St_Reverse function
* [SEDONA-105](https://issues.apache.org/jira/browse/SEDONA-105): Add ST_PointOnSurface function
* [SEDONA-95](https://issues.apache.org/jira/browse/SEDONA-95): Add ST_Disjoint predicate
* [SEDONA-112](https://issues.apache.org/jira/browse/SEDONA-112): Add ST_AsEWKT
* [SEDONA-106](https://issues.apache.org/jira/browse/SEDONA-106): Add ST_LineFromText
* [SEDONA-117](https://issues.apache.org/jira/browse/SEDONA-117): Add RS_AppendNormalizedDifference
* [SEDONA-97](https://issues.apache.org/jira/browse/SEDONA-97): Add ST_Force_2D
* [SEDONA-98](https://issues.apache.org/jira/browse/SEDONA-98): Add ST_IsEmpty
* [SEDONA-116](https://issues.apache.org/jira/browse/SEDONA-116): Add ST_YMax and ST_YMin
* [SEDONA-115](https://issues.apache.org/jira/browse/SEDONA-15): Add ST_XMax and ST_Min
* [SEDONA-120](https://issues.apache.org/jira/browse/SEDONA-120): Add ST_BuildArea
* [SEDONA-113](https://issues.apache.org/jira/browse/SEDONA-113): Add ST_PointN
* [SEDONA-124](https://issues.apache.org/jira/browse/SEDONA-124): Add ST_CollectionExtract
* [SEDONA-109](https://issues.apache.org/jira/browse/SEDONA-109): Add ST_OrderingEquals

### Flink

New features:

* [SEDONA-107](https://issues.apache.org/jira/projects/SEDONA/issues/SEDONA-107): Add St_Reverse function
* [SEDONA-105](https://issues.apache.org/jira/browse/SEDONA-105): Add ST_PointOnSurface function
* [SEDONA-95](https://issues.apache.org/jira/browse/SEDONA-95): Add ST_Disjoint predicate
* [SEDONA-112](https://issues.apache.org/jira/browse/SEDONA-112): Add ST_AsEWKT
* [SEDONA-97](https://issues.apache.org/jira/browse/SEDONA-97): Add ST_Force_2D
* [SEDONA-98](https://issues.apache.org/jira/browse/SEDONA-98): Add ST_IsEmpty
* [SEDONA-116](https://issues.apache.org/jira/browse/SEDONA-116): Add ST_YMax and ST_YMin
* [SEDONA-115](https://issues.apache.org/jira/browse/SEDONA-15): Add ST_XMax and ST_Min
* [SEDONA-120](https://issues.apache.org/jira/browse/SEDONA-120): Add ST_BuildArea
* [SEDONA-113](https://issues.apache.org/jira/browse/SEDONA-113): Add ST_PointN
* [SEDONA-110](https://issues.apache.org/jira/browse/SEDONA-110): Add ST_GeomFromGeoHash
* [SEDONA-121](https://issues.apache.org/jira/browse/SEDONA-124): More ST constructors to Flink
* [SEDONA-122](https://issues.apache.org/jira/browse/SEDONA-122): Overload ST_GeomFromWKB for BYTES column

## Sedona 1.2.0

This version is a major release on Sedona 1.2.0 line. It includes bug fixes and new features: Sedona with Apache Flink.

### RDD

Bug fix:

* [SEDONA-18](https://issues.apache.org/jira/browse/SEDONA-18): Fix an error reading Shapefile
* [SEDONA-73](https://issues.apache.org/jira/browse/SEDONA-73): Exclude scala-library from scala-collection-compat

Improvement:

* [SEDONA-77](https://issues.apache.org/jira/browse/SEDONA-77): Refactor Format readers and spatial partitioning functions to be standalone libraries. So they can be used by Flink and others.

### SQL

New features:

* [SEDONA-4](https://issues.apache.org/jira/browse/SEDONA-4): Handle nulls in SQL functions
* [SEDONA-65](https://issues.apache.org/jira/browse/SEDONA-65): Create ST_Difference function
* [SEDONA-68](https://issues.apache.org/jira/browse/SEDONA-68) Add St_Collect function.
* [SEDONA-82](https://issues.apache.org/jira/browse/SEDONA-82): Create ST_SymDifference function
* [SEDONA-75](https://issues.apache.org/jira/browse/SEDONA-75): Add support for "3D" geometries: Preserve Z coordinates on geometries when serializing, ST_AsText, ST_Z, ST_3DDistance
* [SEDONA-86](https://issues.apache.org/jira/browse/SEDONA-86): Support empty geometries in ST_AsBinary and ST_AsEWKB
* [SEDONA-90](https://issues.apache.org/jira/browse/SEDONA-90): Add ST_Union
* [SEDONA-100](https://issues.apache.org/jira/browse/SEDONA-100): Add st_multi function

Bug fix:

* [SEDONA-89](https://issues.apache.org/jira/browse/SEDONA-89): GeometryUDT equals should test equivalence of the other object

### Flink

Major update:

* [SEDONA-80](https://issues.apache.org/jira/browse/SEDONA-80): Geospatial stream processing support in Flink Table API
* [SEDONA-85](https://issues.apache.org/jira/browse/SEDONA-85): ST_Geohash function in Flink
* [SEDONA-87](https://issues.apache.org/jira/browse/SEDONA-87): Support Flink Table and DataStream conversion
* [SEDONA-93](https://issues.apache.org/jira/browse/SEDONA-93): Add ST_GeomFromGeoJSON

## Sedona 1.1.1

This version is a maintenance release on Sedona 1.1.X line. It includes bug fixes and a few new functions.

### Global

New feature:

* [SEDONA-73](https://issues.apache.org/jira/browse/SEDONA-73): Scala source code supports Scala 2.13

### SQL

Bug fix:

* [SEDONA-67](https://issues.apache.org/jira/browse/SEDONA-67): Support Spark 3.2

New features:

* [SEDONA-43](https://issues.apache.org/jira/browse/SEDONA-43): Add ST_GeoHash and ST_GeomFromGeoHash
* [SEDONA-45](https://issues.apache.org/jira/browse/SEDONA-45): Add ST_MakePolygon
* [SEDONA-71](https://issues.apache.org/jira/browse/SEDONA-71): Add ST_AsBinary, ST_AsEWKB, ST_SRID, ST_SetSRID

## Sedona 1.1.0

This version is a major release on Sedona 1.1.0 line. It includes bug fixes and new features: R language API, Raster data and Map algebra support

### Global

Dependency upgrade:

* [SEDONA-30](https://issues.apache.org/jira/browse/SEDONA-30): Use Geotools-wrapper 1.1.0-24.1 to include geotools GeoTiff libraries.

Improvement on join queries in core and SQL:

* [SEDONA-63](https://issues.apache.org/jira/browse/SEDONA-63): Skip empty partitions in NestedLoopJudgement
* [SEDONA-64](https://issues.apache.org/jira/browse/SEDONA-64): Broadcast dedupParams to improve performance

Behavior change:

* [SEDONA-62](https://issues.apache.org/jira/browse/SEDONA-62): Ignore HDF test in order to avoid NASA copyright issue

### Core

Bug fix:

* [SEDONA-41](https://issues.apache.org/jira/browse/SEDONA-41): Fix rangeFilter bug when the leftCoveredByRight para is false
* [SEDONA-53](https://issues.apache.org/jira/browse/SEDONA-53): Fix SpatialKnnQuery NullPointerException

### SQL

Major update:

* [SEDONA-30](https://issues.apache.org/jira/browse/SEDONA-30): Add GeoTiff raster I/O and Map Algebra function

New function:

* [SEDONA-27](https://issues.apache.org/jira/browse/SEDONA-27): Add ST_Subdivide and ST_SubdivideExplode functions

Bug fix:

* [SEDONA-56](https://issues.apache.org/jira/browse/SEDONA-56): Fix broadcast join with Adapter Query Engine enabled
* [SEDONA-22](https://issues.apache.org/jira/browse/SEDONA-22), [SEDONA-60](https://issues.apache.org/jira/browse/SEDONA-60): Fix join queries in SparkSQL when one side has no rows or only one row

### Viz

N/A

### Python

Improvement:

* [SEDONA-59](https://issues.apache.org/jira/browse/SEDONA-59): Make pyspark dependency of Sedona Python optional

Bug fix:

* [SEDONA-50](https://issues.apache.org/jira/browse/SEDONA-50): Remove problematic logging conf that leads to errors on Databricks
* Fix the issue: Spark dependency in setup.py was configured to be < v3.1.0 by mistake.

### R

Major update:

* [SEDONA-31](https://issues.apache.org/jira/browse/SEDONA-31): Add R interface for Sedona

## Sedona 1.0.1

This version is a maintenance release on Sedona 1.0.0 line. It includes bug fixes, some new features, one ==API change==

### Known issue

In Sedona v1.0.1 and earlier versions, the Spark dependency in setup.py was configured to be ==< v3.1.0== [by mistake](https://github.com/apache/sedona/blob/8235924ac80939cbf2ce562b0209b71833ed9429/python/setup.py#L39). When you install Sedona Python (apache-sedona v1.0.1) from PyPI, pip might uninstall PySpark 3.1.1 and install PySpark 3.0.2 on your machine.

Three ways to fix this:

1. After install apache-sedona v1.0.1, uninstall PySpark 3.0.2 and reinstall PySpark 3.1.1

2. Ask pip not to install Sedona dependencies: `pip install --no-deps apache-sedona`

3. Install Sedona from the latest setup.py (on GitHub) manually.

### Global

Dependency upgrade:

* [SEDONA-16](https://issues.apache.org/jira/browse/SEDONA-16): Use a GeoTools Maven Central wrapper to fix failed Jupyter notebook examples
* [SEDONA-29](https://issues.apache.org/jira/browse/SEDONA-29): upgrade to Spark 3.1.1
* [SEDONA-33](https://issues.apache.org/jira/browse/SEDONA-33): jts2geojson version from 0.14.3 to 0.16.1

### Core

Bug fix:

* [SEDONA-35](https://issues.apache.org/jira/browse/SEDONA-35): Address user-data mutability issue with Adapter.toDF()

### SQL

Bug fix:

* [SEDONA-14](https://issues.apache.org/jira/browse/SEDONA-14): Saving dataframe to CSV or Parquet fails due to unknown type
* [SEDONA-15](https://issues.apache.org/jira/browse/SEDONA-15): Add ST_MinimumBoundingRadius and ST_MinimumBoundingCircle functions
* [SEDONA-19](https://issues.apache.org/jira/browse/SEDONA-19): Global indexing does not work with SQL joins
* [SEDONA-20](https://issues.apache.org/jira/browse/SEDONA-20): Case object GeometryUDT and GeometryUDT instance not equal in Spark 3.0.2

New function:

* [SEDONA-21](https://issues.apache.org/jira/browse/SEDONA-21): allows Sedona to be used in pure SQL environment
* [SEDONA-24](https://issues.apache.org/jira/browse/SEDONA-24): Add ST_LineSubString and ST_LineInterpolatePoint
* [SEDONA-26](https://issues.apache.org/jira/browse/SEDONA-26): Add broadcast join support

### Viz

Improvement:

* [SEDONA-32](https://issues.apache.org/jira/browse/SEDONA-32): Speed up ST_Render

API change:

* [SEDONA-29](https://issues.apache.org/jira/browse/SEDONA-29): Upgrade to Spark 3.1.1 and fix ST_Pixelize

### Python

Bug fix:

* [SEDONA-19](https://issues.apache.org/jira/browse/SEDONA-19): Global indexing does not work with SQL joins

## Sedona 1.0.0

This version is the first Sedona release since it joins the Apache Incubator. It includes new functions, bug fixes, and ==API changes==.

### Global

Key dependency upgrade:

* [SEDONA-1](https://issues.apache.org/jira/browse/SEDONA-1): upgrade to JTS 1.18
* upgrade to GeoTools 24.0
* upgrade to jts2geojson 0.14.3

Key dependency packaging strategy change:

* JTS, GeoTools, jts2geojson are no longer packaged in Sedona jars. End users need to add them manually. See [here](maven-coordinates.md).

Key compilation target change:

* [SEDONA-3](https://issues.apache.org/jira/browse/SEDONA-3): Paths and class names have been changed to Apache Sedona
* [SEDONA-7](https://issues.apache.org/jira/browse/SEDONA-7): build the source code for Spark 2.4, 3.0, Scala 2.11, 2.12, Python 3.7, 3.8, 3.9. See [here](compile.md).

### Sedona-core

Bug fix:

* PR [443](https://github.com/apache/sedona/pull/443): read multiple Shape Files by multiPartitions
* PR [451](https://github.com/apache/sedona/pull/451) (==API change==): modify CRSTransform to ignore datum shift

New function:

* [SEDONA-8](https://issues.apache.org/jira/browse/SEDONA-8): spatialRDD.flipCoordinates()

API / behavior change:

* PR [488](https://github.com/apache/sedona/pull/488): JoinQuery.SpatialJoinQuery/DistanceJoinQuery now returns `<Geometry, List>` instead of `<Geometry, HashSet>` because we can no longer use HashSet in Sedona for duplicates removal. All original duplicates in both input RDDs will be preserved in the output.

### Sedona-sql

Bug fix:

* [SEDONA-8](https://issues.apache.org/jira/browse/SEDONA-8) (==API change==): ST_Transform slow due to lock contention.
* PR [427](https://github.com/apache/sedona/pull/427): ST_Point and ST_PolygonFromEnvelope now allows Double type

New function:

* PR [499](https://github.com/apache/sedona/pull/449): ST_Azimuth, ST_X, ST_Y, ST_StartPoint, ST_Boundary, ST_EndPoint, ST_ExteriorRing, ST_GeometryN, ST_InteriorRingN, ST_Dump, ST_DumpPoints, ST_IsClosed, ST_NumInteriorRings, ST_AddPoint, ST_RemovePoint, ST_IsRing
* PR [459](https://github.com/apache/sedona/pull/459): ST_LineMerge
* PR [460](https://github.com/apache/sedona/pull/460): ST_NumGeometries
* PR [469](https://github.com/apache/sedona/pull/469): ST_AsGeoJSON
* [SEDONA-8](https://issues.apache.org/jira/browse/SEDONA-8): ST_FlipCoordinates

Behavior change:

* PR [480](https://github.com/apache/sedona/pull/480): Aggregate Functions rewrite for new Aggregator API. The functions can be used as typed functions in code and enable compilation-time type check.

API change:

* [SEDONA-11](https://issues.apache.org/jira/browse/SEDONA-11): Adapter.toDf() will directly generate a geometry type column. ST_GeomFromWKT is no longer needed.

### Sedona-viz

API change: Drop the function which can generate SVG vector images because the required library has an incompatible license and the SVG image is not good at plotting big data

### Sedona Python

API/Behavior change:

* Python-to-Sedona adapter is moved to a separate module. To use Sedona Python, see [here](install-python.md)

New function:

* PR [448](https://github.com/apache/sedona/pull/448): Add support for partition number in spatialPartitioning function `spatial_rdd.spatialPartitioning(grid_type, NUM_PARTITION)`
