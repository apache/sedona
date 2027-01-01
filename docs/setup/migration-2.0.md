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

# Migrating to Sedona 2.0

Sedona 2.0 is a major release. Most code runs unchanged, but a few behaviours change on
purpose: Sedona now matches PostGIS in places where it used to differ, and some inputs that
were silently mishandled now raise an error instead. This page walks through what to check
when you upgrade from 1.x. The [release notes](release-notes.md#sedona-200) list every change.

## Check your platform

* **Spark 3.5 or newer.** Spark 3.4 is no longer supported, and no `sedona-spark-3.4_*`
  artifacts are published for 2.0. Supported versions are Spark 3.5, 4.0, 4.1 and 4.2. The
  Python package requires `pyspark>=3.5.0`.
* **Spark 4.2 uses Spark's native spatial types.** The `sedona-spark-4.2_2.13` and
  `sedona-spark-shaded-4.2_2.13` artifacts use Spark's `GEOMETRY` and `GEOGRAPHY` types. See
  [Spark 4.2 native types](sql-geometry-serialization.md#spark-42-native-types).
* **Flink 1.19 or newer.** Flink 1.12 to 1.18 are no longer supported. Flink 2.2 is supported.
  Stateful Flink jobs that hold an `ST_MinimumBoundingRadius` result in their state can't
  restore from a checkpoint or savepoint taken with 1.x. Restart them without state.

## Sedona types stored in plain Parquet files

Sedona 2.0 stores a `GeometryUDT` or `GeographyUDT` value as a four-byte little-endian SRID
followed by ISO WKB. A Parquet file (not GeoParquet) that Sedona 1.x wrote with columns of these
types holds the old bytes, and Sedona 2.0 can't read them. Before upgrading, export such columns
as EWKB with the Sedona version that wrote them, and load them back with Sedona 2.0.
[Migrating persisted UDT values](sql-geometry-serialization.md#migrating-persisted-udt-values)
shows how. GeoParquet files and WKB or EWKB columns are not affected.

## Element and pixel positions now count from 1

Four functions used to count positions from 0 and now count from 1, as PostGIS does. Existing
queries can still run but return different results: the same positive geometry or ring index
now selects the previous element. Keeping both positive raster grid coordinates unchanged
selects a pixel one column to the left and one row up in grid order. An element index or either
grid coordinate of `0` returns `NULL`. Update existing calls as shown below.

| Function | Sedona 1.x | Sedona 2.0 (= PostGIS) |
|---|---|---|
| `ST_GeometryN(geom, n)` | `n = 0` is the first geometry | `n = 1` is the first geometry |
| `ST_InteriorRingN(polygon, n)` | `n = 0` is the first hole | `n = 1` is the first hole |
| `RS_Value(raster, colX, rowY, band)` | `(0, 0)` is the upper-left pixel | `(1, 1)` is the upper-left pixel |
| `RS_Values(raster, xs, ys, band)` | `(0, 0)` is the upper-left pixel | `(1, 1)` is the upper-left pixel |

In 2.0, an index of `0`, a negative index, or one past the last element returns `NULL`.

**What to change:** add 1 to the geometry or ring index, or to both the raster column and row
coordinates (every entry of both coordinate arrays for `RS_Values`), whether they are literals
or columns. Band arguments were already 1-based and do not change. For example:

```sql
-- Sedona 1.x
SELECT ST_GeometryN(geom, 0), RS_Value(rast, 3, 4, 1) FROM t
-- Sedona 2.0
SELECT ST_GeometryN(geom, 1), RS_Value(rast, 4, 5, 1) FROM t
```

Code that builds the index with `sequence(0, n - 1)` or a `range(0, n)` loop needs
`sequence(1, n)` or `range(1, n + 1)` instead.

**What doesn't change:**

* The point-geometry forms `RS_Value(raster, point[, band])` and `RS_Values(raster, points[, band])`.
* `RS_PixelAsPoint`, `RS_PixelAsCentroid`, `RS_PixelAsPolygon`, `RS_SetValue`, `RS_SetValues`,
  `RS_RasterToWorldCoord` and `RS_WorldToRasterCoord`, which were already 1-based, as were all
  band arguments and `ST_PointN`.
* `ST_AddPoint`, `ST_SetPoint` and `ST_RemovePoint`, which stay 0-based because PostGIS is
  0-based for these.
* The GeoPandas API: `GeoSeries.get_geometry` and `GeoSeries.interiors` keep GeoPandas'
  0-based indexing and handle the change internally.

The Python `ST_GeometryN` and `ST_InteriorRingN` DataFrame functions now reject an integer
`n` below 1 rather than below 0.

## Renamed functions

`RS_Union` and `RS_Union_Aggr` are now `RS_Stack` and `RS_Stack_Aggr`. They stack the bands of
several rasters into one raster, and never merged grids the way the old names suggested. The old
names are removed, so queries that use them fail until renamed; the behaviour is unchanged.

## Replacing a band's no-data value is a separate function

The four-argument `RS_SetBandNoDataValue(raster, band, noDataValue, replace)` form is removed,
so queries that use it fail until rewritten:

* `RS_SetBandNoDataValue(raster, band, value, true)` becomes
  `RS_ReplaceBandNoDataValue(raster, band, value)`, which rewrites the pixels holding the old
  no-data value to the new one before declaring it.
* `RS_SetBandNoDataValue(raster, band, value, false)` becomes
  `RS_SetBandNoDataValue(raster, band, value)`, which declares the new value and leaves the pixels
  as they are.

## `RS_MapAlgebra` is removed { #rs_mapalgebra-removed }

`RS_MapAlgebra`, deprecated since 1.9.1, is removed together with the Jiffle script library it
ran on, so queries that use it fail until rewritten. The Java methods behind it,
`org.apache.sedona.common.raster.MapAlgebra.mapAlgebra(...)`, are removed too. Sedona's jars no
longer contain Jiffle, or the ANTLR and Janino classes that were bundled for it.

Replace a script with a [Raster UDF](../api/sql/Raster-UDF.md). The UDF receives the pixels as a
NumPy array and returns a raster, and it takes one raster or several, so it covers both forms of
`RS_MapAlgebra`. For example, NDVI from a raster whose first band is red and fourth band is
near-infrared:

```python
# Sedona 1.x
df.selectExpr(
    "RS_MapAlgebra(rast, 'D', 'out = (rast[3] - rast[0]) / (rast[3] + rast[0]);') AS ndvi"
)


# Sedona 2.0
@udf(returnType=RasterType())
def ndvi(raster):
    a = raster.as_numpy().astype(np.float64)
    return raster.with_bands((a[3] - a[0]) / (a[3] + a[0]), nodata=float("nan"))


df.select(ndvi(col("rast")).alias("ndvi"))
```

The NumPy array numbers bands from 0, as the script did. The array's dtype sets the pixel type
of the result, which was the `pixelType` argument. `nodata=` replaces the `noDataValue`
argument: `float("nan")` gives a result with no NODATA value, as `RS_MapAlgebra` did when that
argument was omitted, and a number sets the value. Without `nodata=`, each band of the result
inherits the NODATA value of the input band in the same position.

`RS_MapAlgebra` did not read NODATA pixels the same way for every raster. A script saw NaN at
them in a raster made by `RS_FromGeoTiff`, and the stored values in a raster loaded by
`sedona.read.format("raster")` with its default options. A UDF reads the same way whatever the
source of the raster: `as_numpy()` returns the stored values, and
[`as_numpy_masked()`](../api/sql/Raster-UDF.md#reading-pixel-data) returns NaN at NODATA
pixels. Read with `as_numpy_masked()` where a result relied on the NaN.

To keep a SQL query, register the UDF with `sedona.udf.register("ndvi", ndvi)` and call
`ndvi(rast)` in the query. [Raster UDFs](../api/sql/Raster-UDF.md) covers UDFs over two
rasters, NODATA handling and UDFs written in Scala or Java.

## `ST_KNN` ranks geometries in the plane only { #st_knn-use_spheroid }

The `use_spheroid` argument of `ST_KNN(a, b, k, use_spheroid)` is removed. `ST_KNN` ranks
geometries by their distance in the plane, in the units of the coordinates.

!!!warning
    A query that still passes the argument does not fail. The fourth argument of `ST_KNN` is now
    `include_tie_breakers`, which says whether the join also returns the objects that are as near
    as the k-th nearest one. In Sedona 1.x `ST_KNN(a, b, k, true)` ranked the neighbors on the
    sphere. In Sedona 2.0 it ranks them in the plane and returns ties. Find every call of
    `ST_KNN` with four arguments and rewrite it.

* `ST_KNN(a, b, k, false)` becomes `ST_KNN(a, b, k)`. Left as it is, it ranks the neighbors in
  the plane as before, and it returns no ties, whatever
  `spark.sedona.join.knn.includeTieBreakers` is set to.
* `ST_KNN(a, b, k, true)` ranked the neighbors by their distance on the sphere, in meters. Use the
  Geography type for that: convert the geometries to geographies in the join condition.

Before:

```sql
SELECT *
FROM queries AS q
JOIN objects AS o
ON ST_KNN(q.geom, o.geom, 3, true)
```

In Sedona 2.0:

```sql
SELECT /*+ BROADCAST(o) */ *
FROM queries AS q
JOIN objects AS o
ON ST_KNN(
    ST_GeomToGeography(ST_SetSRID(q.geom, 4326)),
    ST_GeomToGeography(ST_SetSRID(o.geom, 4326)),
    3)
```

A table that already has a geography column needs no conversion: `ST_KNN(q.geog, o.geog, 3)`. See
[ST_KNN on Geography](../api/sql/NearestNeighbourSearching.md#st_knn-on-geography) for the rules
and a complete example. The rewritten query differs from the old one in these ways:

* Neighbors are found across the antimeridian and around the poles.
* For lines and polygons the distance is the shortest distance on the sphere between the two.
  The removed option measured between their centroids.
* A geography `ST_KNN` join is a broadcast join, so one side must fit in memory. Add a broadcast
  hint to the smaller side, as above, or set `sedona.join.autoBroadcastJoinThreshold`.
* `ST_SetSRID(geom, 4326)` is for geometries that have no SRID and whose coordinates are WGS84
  longitude and latitude. It sets the SRID and leaves the coordinates as they are. On Spark 4.2
  and later `ST_GeomToGeography` fails for a geometry without an SRID, because a geography
  there must have the SRID of a geographic coordinate reference system. Leave it out when the
  geometries have SRID 4326.
* Geometries in another coordinate reference system must be transformed to WGS84 first, as in
  `ST_GeomToGeography(ST_Transform(geom, 'EPSG:4806', 'EPSG:4326'))`. This also holds for
  another system in longitude and latitude, which can have another datum or prime meridian.
* On Spark 4.2 and later a geography takes longitudes from -180 to 180 only, and
  `ST_GeomToGeography` fails for a longitude above 180.

When neither table fits in memory, transform both sides with `ST_Transform` to a projected
coordinate reference system that suits the area of the data, and call `ST_KNN(a, b, k)`. The
neighbors are then ranked by their distance in that projection.

The removed option searched an index in degrees for a distance in meters. It could return a
farther neighbor when a nearer one was on the other side of the antimeridian, or was written
with longitudes from 0 to 360 where the query used -180 to 180. It could also measure the
distance to every object of a searched partition for one query.

The same change reaches the other APIs:

* The fourth argument of the Scala DataFrame functions `ST_KNN(a, b, k, useSphere)` is now
  `includeTieBreakers` as well.
* `ST_LocalOutlierFactor`, `localOutlierFactor` and `local_outlier_factor` no longer take
  `useSphere` (`use_spheroid` in Python). Call `ST_LocalOutlierFactor(geometry, k)`: a call with
  three arguments raises an error. To rank geometries in longitude and latitude on the sphere,
  pass their geography, as shown on the page of
  [ST_LocalOutlierFactor](../api/sql/Clustering-Functions/ST_LocalOutlierFactor.md).
  Called without a column name, `localOutlierFactor` and `local_outlier_factor` now consider
  geography columns as well: a dataframe with a geometry and a geography column needs the name,
  unless one of them is named `geometry`, and a geography named `geometry` is now ranked on the
  sphere.
* `ST_DBSCAN`, `ST_BinaryDistanceBandColumn` and `ST_WeightedDistanceBandColumn` no longer take
  `useSpheroid`. Neither do `DBSCAN.dbscan` and the `Weighting` functions `addDistanceBandColumn`,
  `addBinaryDistanceBandColumn` and `addWeightedDistanceBandColumn`, nor `dbscan`,
  `add_distance_band_column`, `add_binary_distance_band_column` and
  `add_weighted_distance_band_column` in Python, where it was `use_spheroid`. A call that still
  passes it raises an error, in SQL and in Python. In Python, pass the arguments that followed
  `use_spheroid` by name. To measure geometries in longitude and latitude on the sphere, in
  meters, pass their geography, as shown on the page of
  [ST_DBSCAN](../api/sql/Clustering-Functions/ST_DBSCAN.md). The removed option measured on the
  WGS84 spheroid, so the distances differ slightly. Called without a column name, these
  functions now consider geography columns as well, as `localOutlierFactor` does.
* In the RDD API, `JoinQuery.KNNJoinQuery` and `JoinQuery.JoinParams` no longer take a
  `DistanceMetric`. The classes `DistanceMetric`, `HaversineItemDistance` and `SpheroidDistance`
  are removed.

## Other behaviour changes

* **`ST_Envelope_Agg` and its alias `ST_Envelope_Aggr` now store the SRID in the aggregate state.**
  Jobs using either name cannot restore state written with the old format. In Spark Structured
  Streaming, use a new checkpoint location. In Flink, start without restoring a checkpoint or
  savepoint. Replay the input to rebuild the envelopes. `ST_Extent` is unaffected.
* **Mixed SRIDs.** `ST_Intersection`, `ST_Union`, `ST_Difference`,
  `ST_SymDifference`, `ST_Split` and `ST_Snap` raise an error when the input SRIDs differ.
  SRID 0 matches only SRID 0. If one geometry lacks an SRID and you know its coordinates are
  already in the other geometry's CRS, assign that SRID with `ST_SetSRID`. If the coordinates
  are in different CRSs, use `ST_Transform` to bring them into the same CRS first.

    In Spark, Sedona 2.0 can infer a shapefile's SRID from its `.prj` file even without GeoTools.
    A WGS 84 shapefile that Sedona 1.9.1 read with SRID 0 can now have SRID 4326. A buffer
    around `ST_Point(0.5, 0.5)` still has SRID 0, so `ST_Intersection` can fail after the upgrade.
    Check `ST_SRID(geometry)` first. If it returns 4326 and the point coordinates are also in
    WGS 84, assign the same SRID to the buffer.

    ```sql
    SELECT ST_Intersection(geometry, ST_SetSRID(ST_Buffer(ST_Point(0.5, 0.5), 0.25), 4326))
    FROM shp
    ```

* **`ST_LocateAlong` requires an M dimension** on every nonempty point or line in the input.
  For an unmeasured line, use `ST_AddMeasure(line, startMeasure, endMeasure)` to assign measures
  before calling `ST_LocateAlong`.
* **Spark RDD coordinate transformations use proj4sedona by default.** Range and KNN queries
  use the same transformation as the RDD. To keep using GeoTools, install the GeoTools wrapper
  and set `spark.sedona.crs.geotools=all` before calling `SpatialRDD.CRSTransform`.
  Spheroidal `ST_Buffer` uses proj4sedona regardless of this setting. Results near the poles
  can differ from earlier releases.
* **WKB output keeps M.** `ST_AsBinary`, `ST_AsEWKB` and `ST_AsHEXEWKB` now write the M
  ordinate of measured geometries, so these inputs produce XYM or XYZM rather than XY or XYZ.
* **WKT output keeps every digit.** `ST_AsText` and `ST_AsEWKT` write each coordinate with the
  digits needed to read the same value back. Coordinates that were cut to 16 decimal places
  change, for example `0.30000000000000004` where it was `0.3`. Use `ST_ReducePrecision` to round
  them.
* **`ST_IsPolygonCW` and `ST_IsPolygonCCW`** look inside nested `GeometryCollection` values and
  return `true` for inputs with no polygons, as PostGIS does. In Flink, a `NULL` input now returns
  `NULL`.
* **Mixed coordinate layouts are rejected.** Serializing a polygon or multi-geometry whose parts
  mix XY, XYZ, XYM or XYZM (for example from `ST_Collect`) now raises an error instead of
  corrupting ordinates. Normalize the parts to one layout, or use a `GeometryCollection`.
* **Distance filters in meters no longer skip GeoParquet files.** `ST_DistanceSphere`,
  `ST_DistanceSpheroid` and `ST_DWithin` with `useSpheroid` set to `true` on a geometry column
  are applied to every row of a GeoParquet dataset, and of a STAC collection. They used to skip
  files by a planar bounding box, which could lose rows across the antimeridian and for
  geometries that are not points. Store the column as a geography column and filter it with `ST_DWithin`
  to skip data by a distance in meters, or read the geometry column as geographies in the query,
  as in `ST_DWithin(ST_GeomToGeography(geom), ...)`. See
  [Filter by a distance](../api/sql/Optimizer.md#filter-by-a-distance).
* **Lines select pixels as GDAL does.** This changes `RS_AsRaster`, `RS_ZonalStats`,
  `RS_ZonalStatsAll`, `RS_Clip` and `RS_SetValues`. Sedona 1.x traced a line the same way
  whatever `allTouched` was. From 1.7.1 to 1.9.0 it sampled the line every 0.2 pixels, which
  selected most of the pixels the line passes through. Sedona 1.9.1 walked the line from pixel to
  pixel and selected every pixel it passes through. In 2.0 `allTouched` decides, and neither value
  gives the 1.9.1 result for every line. See
  [RS_AsRaster](../api/sql/Raster-Operators/RS_AsRaster.md).
    * With `false`, the default, a line selects one pixel in each pixel column or row between the
      two ends of a segment, as GDAL, rasterio and SedonaDB do by default. That is fewer pixels,
      and a line and its reverse can select different ones.
    * With `true`, a line selects the pixels GDAL selects with `ALL_TOUCHED`. These are the pixels
      the line passes through, as in 1.9.1, except where the line meets a pixel only at a point on
      the pixel's edge. Where the line crosses a pixel corner exactly, 2.0 also selects the pixel
      after that corner in pixel order. Sedona 1.9.1 selected only the pixels the line runs
      through, so 2.0 can select one more pixel at each such corner. Where the line ends on a grid
      line, 2.0 can leave out the pixel beyond that end, which 1.9.1 selected.
    * For example, `LINESTRING (2.5 2.5, 9.5 9.5)` on a north-up raster with pixels of size 1
      crosses seven pixel corners. It selects 8 pixels in 1.9.1, with either value of
      `allTouched`. In 2.0 it selects 8 by default and 15 with `allTouched = true`. Pass
      `allTouched = true` to keep selecting the pixels under a line, and expect counts that differ
      from 1.9.1 for lines that pass through pixel corners.
    * A segment that crosses the raster with both of its ends outside the raster selected nothing
      from 1.7.1 to 1.9.1. It now selects the pixels it crosses, with either value of
      `allTouched`.
* **`RS_Intersects`, `RS_Contains` and `RS_Within` compare a raster and a point in the raster's
  CRS** when the two are in different CRSs. They used to transform both to WGS84, where a raster
  was the quadrilateral through its four corners. The sides of a raster are curves in longitude
  and latitude, so results change for points near the sides of a raster in a conic, azimuthal or
  polar projection, and a point inside a raster around a pole is now found. So are the points in
  a projected raster wider than 180 degrees of longitude, such as a Web Mercator raster of the
  whole world, which was taken for a raster across the antimeridian. Results for a smaller raster
  in a UTM zone or in Web Mercator change little or not at all. A join on one of these predicates
  used to return nothing for most of a raster around a pole or wider than 180 degrees, and now
  returns the points in all of it. A point in longitude and latitude with a longitude outside -180
  to 180 degrees, such as 184.93 degrees west in NAD27, is in no raster: the way from another
  datum to WGS84 used to take it to 175.07 degrees east. A line or a polygon is still compared
  with a raster in WGS84. See [RS_Intersects](../api/sql/Raster-Predicates/RS_Intersects.md).
* **`RS_Resample` and `RS_ReprojectMatch`** raise an error for an unknown algorithm name.
  Previously they silently fell back to nearest neighbour.
* **`RS_Resample` checks the reference raster's CRS even when both SRIDs are 0.** Two rasters
  can have different CRSs without EPSG codes. Use `RS_ReprojectMatch` to reproject the input
  to the reference raster's CRS and grid.
* **`RS_SetBandNoDataValue(raster, band, NULL)`** now removes that band's no-data value from
  Spark SQL, as documented, and `RS_AsGeoTiff` no longer writes a no-data value of `0` for a
  raster that has none.
* **`RS_ZonalStats`, `RS_ZonalStatsAll`, `RS_Value`, `RS_Values` and `RS_SetValues` move a
  geometry into the CRS of a raster whose CRS has no EPSG code**, such as a CRS that `RS_SetCRS`
  set from a PROJ string. `RS_SRID` is 0 for such a raster, and these functions took that to
  mean that the raster has no CRS: they returned `NULL` for a geometry inside the raster or
  rejected it, and `RS_SetValues` returned a raster in EPSG:4326. They now treat it as any other
  raster with a CRS. Three results change with that:
    * A geometry without an SRID is read as EPSG:4326 for such a raster, as it is for a raster
      in an EPSG CRS. `RS_Value`, `RS_Values` and `RS_SetValues` used to take its coordinates as
      they are. Give the geometry in EPSG:4326, or in any other CRS with its SRID set.
    * `RS_SetValues` returns a raster with the CRS of its input. For a raster without a CRS it
      used to return a raster in EPSG:4326, and now returns a raster without a CRS.
    * For a raster without a CRS, `RS_ZonalStats` and `RS_ZonalStatsAll` transform a zone whose
      SRID is not 4326 to EPSG:4326, as the other three functions do. They used to take its
      coordinates as they are.
* **The raster predicates do not take a missing CRS for WGS84.** This changes `RS_Intersects`,
  `RS_Contains`, `RS_Within` and `RS_DWithin`, with a raster and a geometry and with two rasters.
  A raster has no CRS when `RS_CRS(raster)` is `'0'`, and a geometry has none when its SRID is 0.
    * `RS_Intersects`, `RS_Contains` and `RS_Within` compare two values without a CRS as they
      are, as before. With a CRS on one side only they raise an error, where they took the
      other side to be in WGS84. A raster whose CRS has no EPSG code has a CRS, so a geometry
      without an SRID is not compared with it either.
    * `RS_DWithin` raises an error if either side has no CRS, also when neither has, because
      its distance is in meters on the globe. For a distance in the units of the coordinates,
      use `ST_DWithin(RS_ConvexHull(raster), geom, distance)`.
    * A join on one of these predicates raises the error for its two columns as a whole: every
      value of both columns has a CRS, or none has, whichever pairs would have matched. The
      join reads no input once more for it. A join that Spark runs by an equality condition
      beside the predicate, which is the default for such a condition, does not check the two
      columns: there the predicate raises the error for a pair with equal keys.
    * A raster in a local CRS, such as one given as `LOCAL_CS[...]`, is compared with a raster
      in the same local CRS only, and a join takes rasters that are all in the same one. It
      was taken to be in WGS84 as well.
    * To keep the old results, set the SRID of geometries in longitude and latitude with
      `ST_SetSRID(geom, 4326)` and the CRS of such rasters with `RS_SetSRID(raster, 4326)`.
    * The other functions that take a raster and a geometry, such as `RS_Value`,
      `RS_ZonalStats` and `RS_Clip`, still take a missing CRS for WGS84.
* **`RS_CRS` returns `'0'` for a raster without a CRS**, in every format. It used to return
  `NULL`, which took the row with it in `RS_SetCRS(a, RS_CRS(b))`.
    * Test for a raster without a CRS with `RS_CRS(rast) = '0'` in place of
      `RS_CRS(rast) IS NULL`.
    * `RS_SetCRS(rast, '0')` removes the CRS of a raster, as `RS_SetSRID(rast, 0)` does. It used
      to raise an error.
    * The `crs` column of the `geotiff.metadata` and `netcdf.metadata` readers is `'0'` where it
      was `NULL`: for a file without a CRS, and for a NetCDF file whose grid mapping is not
      translated.
* **GeoPandas `set_crs`** defaults to `allow_override=False`, as GeoPandas does, so replacing an
  existing CRS needs `allow_override=True`.
* **GeoPandas `fillna`** validates a replacement Series' index when Spark evaluates the result,
  so a bad index raises a Spark error instead of an immediate `ValueError`.

## Deprecations

* **`ST_Force_2D`** is deprecated in favour of `ST_Force2D`, the name PostGIS uses. The old name
  still works in 2.0 but logs a warning.
* **The raster map algebra functions on band arrays**, such as `RS_Add` and
  `RS_NormalizedDifference`, are deprecated in favour of
  [Raster UDFs](../api/sql/Raster-UDF.md). They still work in 2.0 but log a warning. The
  [Map Algebra Operators](../api/sql/Raster-Functions.md#map-algebra-operators) table lists
  them.
