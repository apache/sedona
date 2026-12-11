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

Sedona Spatial operators fully supports Apache SparkSQL query optimizer. It has the following query optimization features:

* Automatically optimizes range join query and distance join query.
* Automatically performs predicate pushdown.

!!! tip
	Sedona join performance is heavily affected by the number of partitions. If the join performance is not ideal, please increase the number of partitions by doing `df.repartition(XXX)` right after you create the original DataFrame.

## Range join

Introduction: Find geometries from A and geometries from B such that each geometry pair satisfies a certain predicate. Most predicates supported by SedonaSQL can trigger a range join.

SQL Example

```sql
SELECT *
FROM polygondf, pointdf
WHERE ST_Contains(polygondf.polygonshape,pointdf.pointshape)
```

```sql
SELECT *
FROM polygondf, pointdf
WHERE ST_Intersects(polygondf.polygonshape,pointdf.pointshape)
```

```sql
SELECT *
FROM pointdf, polygondf
WHERE ST_Within(pointdf.pointshape, polygondf.polygonshape)
```

```sql
SELECT *
FROM pointdf, polygondf
WHERE ST_DWithin(pointdf.pointshape, polygondf.polygonshape, 10.0)
```

Spark SQL Physical plan:

```
== Physical Plan ==
RangeJoin polygonshape#20: geometry, pointshape#43: geometry, false
:- Project [st_polygonfromenvelope(cast(_c0#0 as decimal(24,20)), cast(_c1#1 as decimal(24,20)), cast(_c2#2 as decimal(24,20)), cast(_c3#3 as decimal(24,20)), mypolygonid) AS polygonshape#20]
:  +- *FileScan csv
+- Project [st_point(cast(_c0#31 as decimal(24,20)), cast(_c1#32 as decimal(24,20)), myPointId) AS pointshape#43]
   +- *FileScan csv

```

!!!note
	All join queries in SedonaSQL are inner joins

## Distance join

Introduction: Find geometries from A and geometries from B such that the distance of each geometry pair is less or equal than a certain distance. It supports the planar Euclidean distance calculators `ST_Distance`, `ST_HausdorffDistance`, `ST_FrechetDistance` and the meter-based geodesic distance calculators `ST_DistanceSpheroid` and `ST_DistanceSphere`.

Spark SQL Example for planar Euclidean distance:

*Only consider ==fully within a certain distance==*

```sql
SELECT *
FROM pointdf1, pointdf2
WHERE ST_Distance(pointdf1.pointshape1,pointdf2.pointshape2) < 2
```

```sql
SELECT *
FROM pointDf, polygonDF
WHERE ST_HausdorffDistance(pointDf.pointshape, polygonDf.polygonshape, 0.3) < 2
```

```sql
SELECT *
FROM pointDf, polygonDF
WHERE ST_FrechetDistance(pointDf.pointshape, polygonDf.polygonshape) < 2
```

*Consider ==intersects within a certain distance==*

```sql
SELECT *
FROM pointdf1, pointdf2
WHERE ST_Distance(pointdf1.pointshape1,pointdf2.pointshape2) <= 2
```

```sql
SELECT *
FROM pointDf, polygonDF
WHERE ST_HausdorffDistance(pointDf.pointshape, polygonDf.polygonshape) <= 2
```

```sql
SELECT *
FROM pointDf, polygonDF
WHERE ST_FrechetDistance(pointDf.pointshape, polygonDf.polygonshape) <= 2
```

Spark SQL Physical plan:

```
== Physical Plan ==
DistanceJoin pointshape1#12: geometry, pointshape2#33: geometry, 2.0, true
:- Project [st_point(cast(_c0#0 as decimal(24,20)), cast(_c1#1 as decimal(24,20)), myPointId) AS pointshape1#12]
:  +- *FileScan csv
+- Project [st_point(cast(_c0#21 as decimal(24,20)), cast(_c1#22 as decimal(24,20)), myPointId) AS pointshape2#33]
   +- *FileScan csv
```

!!!warning
	If you use planar euclidean distance functions like `ST_Distance`, `ST_HausdorffDistance` or `ST_FrechetDistance` as the predicate, Sedona doesn't control the distance's unit (degree or meter). It is same with the geometry. If your coordinates are in the longitude and latitude system, the unit of `distance` should be degree instead of meter or mile. To change the geometry's unit, please either transform the coordinate reference system to a meter-based system. See [ST_Transform](Spatial-Reference-System/ST_Transform.md). If you don't want to transform your data, please consider using `ST_DistanceSpheroid` or `ST_DistanceSphere`.

Spark SQL Example for meter-based geodesic distance `ST_DistanceSpheroid` (works for `ST_DistanceSphere` too):

*==Less than a certain distance==*

```sql
SELECT *
FROM pointdf1, pointdf2
WHERE ST_DistanceSpheroid(pointdf1.pointshape1,pointdf2.pointshape2) < 2
```

*==Less than or equal to a certain distance==*

```sql
SELECT *
FROM pointdf1, pointdf2
WHERE ST_DistanceSpheroid(pointdf1.pointshape1,pointdf2.pointshape2) <= 2
```

!!!warning
	If you use `ST_DistanceSpheroid` or `ST_DistanceSphere` as the predicate, the unit of the distance is meter. Currently, distance join with geodesic distance calculators work best for point data. For non-point data, it only considers their centroids.

## Spatial Left Join

Introduction: Perform a left join using the spatial performance of a range or distance join.
This allows to find geometries from A and B matching the join criteria while also keeping those entries from A that do not match any geometry in B.

Range and distance joins ==do not support== a LEFT JOIN as below:

```sql
SELECT a.*, b.* FROM a
LEFT JOIN b ON ST_INTERSECTS(a.geometry, b.geometry)
```

This will lead to a **BroadcastIndexJoin** which can become very inefficient with two large datasets.
Otherwise, the **BroadcastNestedLoopJoin** is triggered which is the slowest option.

In order to make use of Sedona's spatial join performance, it is possible to produce the result of a left join by combining an INNER JOIN with a LEFT JOIN.

1. With the inner join, we collect the ID from the left side and all the required columns from the right side (consider the result as **A'**)
2. In the second step, we combine the left side A with the result of the inner join **A'**.
   All the entries of A are kept as they are, while the entries of right side B are forwarded through **A'**.

```sql
WITH inner_join AS (
    SELECT
        dfA.a_id
        , dfB.b_id
    FROM dfA, dfB
    WHERE ST_INTERSECTS(dfA.geometry, dfB.geometry)
)

SELECT
    dfA.*,
    inner_join.b_id
FROM dfA
LEFT JOIN inner_join
   ON dfA.a_id = inner_join.a_id;
```

!!!note
	One can define this strategy as stored procedure or a DBT macro to simplify the repeated code.

## Broadcast index join

Introduction: Perform a range join or distance join but broadcast one of the sides of the join. This maintains the partitioning of the non-broadcast side and doesn't require a shuffle.

Sedona will create a spatial index on the broadcasted table.

Sedona uses broadcast join only if the correct side has a broadcast hint.
The supported join type - broadcast side combinations are:

* Inner - either side, preferring to broadcast left if both sides have the hint
* Left semi - broadcast right
* Left anti - broadcast right
* Left outer - broadcast right
* Right outer - broadcast left

```scala
pointDf.alias("pointDf").join(broadcast(polygonDf).alias("polygonDf"), expr("ST_Contains(polygonDf.polygonshape, pointDf.pointshape)"))
```

To specify a broadcast hint in SQL, use the following syntax:

```sql
SELECT /*+ BROADCAST(polygonDf) */
  pointDf.*,
  polygonDf.*
FROM pointDf
JOIN polygonDf
  ON ST_Contains(polygonDf.polygonshape, pointDf.pointshape);
```

Spark SQL Physical plan:

```
== Physical Plan ==
BroadcastIndexJoin pointshape#52: geometry, BuildRight, BuildRight, false ST_Contains(polygonshape#30, pointshape#52)
:- Project [st_point(cast(_c0#48 as decimal(24,20)), cast(_c1#49 as decimal(24,20))) AS pointshape#52]
:  +- FileScan csv
+- SpatialIndex polygonshape#30: geometry, QUADTREE, [id=#62]
   +- Project [st_polygonfromenvelope(cast(_c0#22 as decimal(24,20)), cast(_c1#23 as decimal(24,20)), cast(_c2#24 as decimal(24,20)), cast(_c3#25 as decimal(24,20))) AS polygonshape#30]
      +- FileScan csv
```

This also works for distance joins with `ST_Distance`, `ST_DistanceSpheroid`, `ST_DistanceSphere`, `ST_HausdorffDistance` or `ST_FrechetDistance`:

```scala
pointDf1.alias("pointDf1").join(broadcast(pointDf2).alias("pointDf2"), expr("ST_Distance(pointDf1.pointshape, pointDf2.pointshape) <= 2"))
```

Spark SQL Physical plan:

```
== Physical Plan ==
BroadcastIndexJoin pointshape#52: geometry, BuildRight, BuildLeft, true, 2.0 ST_Distance(pointshape#52, pointshape#415) <= 2.0
:- Project [st_point(cast(_c0#48 as decimal(24,20)), cast(_c1#49 as decimal(24,20))) AS pointshape#52]
:  +- FileScan csv
+- SpatialIndex pointshape#415: geometry, QUADTREE, [id=#1068]
   +- Project [st_point(cast(_c0#48 as decimal(24,20)), cast(_c1#49 as decimal(24,20))) AS pointshape#415]
      +- FileScan csv
```

Note: If the distance is an expression, it is only evaluated on the first argument to ST_Distance (`pointDf1` above).

## Automatic broadcast index join

When one table involved a spatial join query is smaller than a threshold, Sedona will automatically choose broadcast index join instead of Sedona optimized join. The current threshold is controlled by [sedona.join.autoBroadcastJoinThreshold](Parameter.md) and set to the same as `spark.sql.autoBroadcastJoinThreshold`.

## Raster join

The optimization for spatial join also works for raster predicates, such as `RS_Intersects`, `RS_Contains` and `RS_Within`.

Since `v2.0.0`, a join on a raster predicate checks the CRSs of its two columns before it compares a pair. The values of the two columns are all of one kind: every raster and geometry has a CRS, or none has, or every value is a raster in the same local CRS. A value without a CRS is not taken to be in WGS84, so it is not compared with a value that has one. Otherwise the join raises an error, whichever pairs would have matched. A join on `RS_DWithin` needs a CRS on every value, and not a local one. A raster has no CRS when `RS_CRS(raster)` is `'0'`, and a geometry has none when its SRID is 0.

The check reads no input once more. A partitioned join counts the values while it shuffles them into its partitions, and checks the two columns when both are shuffled. A broadcast join counts the values of its broadcast input while it builds the index, and checks each row of its other input as it reads it.

The check is part of the spatial join. A join that has an equality condition beside the raster predicate, such as `a.id = b.id AND RS_Intersects(a.rast, b.geom)`, is a join of Spark by the equality unless `sedona.join.optimizationmode` is `all` (see [Parameter](Parameter.md)). Spark has no spatial index of the two columns, so no pair is dropped by coordinates that do not belong together: the predicate is asked of each pair with equal keys, and it raises its own error for a pair it cannot compare.

SQL Example:

```sql
-- Raster-geometry join
SELECT df1.id, df2.id, RS_Value(df1.rast, df2.geom) FROM df1 JOIN df2 ON RS_Intersects(df1.rast, df2.geom)

-- Raster-raster join
SELECT df1.id, df2.id FROM df1 JOIN df2 ON RS_Intersects(df1.rast, df2.rast)
```

These queries could be planned as RangeJoin or BroadcastIndexJoin. Here is an example of the physical plan using RangeJoin:

```
== Physical Plan ==
*(1) Project [id#14, id#25]
+- RangeJoin rast#13: raster, geom#24: geometry, INTERSECTS,  **org.apache.spark.sql.sedona_sql.expressions.RS_Intersects**
   :- LocalTableScan [rast#13, id#14]
   +- LocalTableScan [geom#24, id#25]
```

### Raster distance join

`RS_DWithin(left, right, distance)` is recognised as a distance-join predicate. `distance` is always in **meters**: both sides are projected to WGS84 first, each side's envelope is expanded by `distance` meters using the Haversine polar-radius approximation (the same envelope expansion `ST_DistanceSphere` uses), and the resulting envelopes drive an R-tree filter. Surviving candidates are refined per-row by `RS_DWithin`, which delegates to the Geography `dWithin` to compute the minimum geodesic distance between the convex hulls via S2's `ClosestEdgeQuery` (overlap or touch returns 0). `BroadcastIndexJoinExec` is chosen when one side is small enough to broadcast, otherwise `DistanceJoinExec`.

Rasters whose planar WGS84 envelope already spans more than half the globe in longitude or grazes a pole — e.g. polar projections (EPSG:3996, EPSG:3413) and antimeridian-crossing UTM zones (EPSG:32601) — are given a global filter envelope instead. The R-tree filter is intentionally permissive for those rows so they pair with every counterpart, and the per-row S2 predicate produces the final answer. Mid-latitude rasters retain the tight Haversine bound and the partitioning speedup that comes with it.

```sql
-- Raster-geometry distance join (broadcastable), 1 km radius
SELECT /*+ BROADCAST(points) */ r.id, p.id
FROM rasters r
JOIN points p ON RS_DWithin(r.raster, p.geom, 1000)

-- Raster-raster distance join (partitioned spatial join), 5 km radius
SELECT a.id, b.id
FROM rasters a
JOIN rasters b ON RS_DWithin(a.raster, b.raster, 5000)
```

## Google S2 based approximate equi-join

If the performance of Sedona optimized join is not ideal, which is possibly caused by  complicated and overlapping geometries, you can resort to Sedona built-in Google S2-based approximate equi-join. This equi-join leverages Spark's internal equi-join algorithm and might be performant given that you can opt to skip the refinement step  by sacrificing query accuracy.

Please use the following steps:

### 1. Generate S2 ids for both tables

Use [ST_S2CellIDs](Spatial-Indexing/ST_S2CellIDs.md) to generate cell IDs. Each geometry may produce one or more IDs.

```sql
SELECT id, geom, name, explode(ST_S2CellIDs(geom, 15)) as cellId
FROM lefts
```

```sql
SELECT id, geom, name, explode(ST_S2CellIDs(geom, 15)) as cellId
FROM rights
```

### 2. Perform equi-join

Join the two tables by their S2 cellId

```sql
SELECT lcs.id as lcs_id, lcs.geom as lcs_geom, lcs.name as lcs_name, rcs.id as rcs_id, rcs.geom as rcs_geom, rcs.name as rcs_name
FROM lcs JOIN rcs ON lcs.cellId = rcs.cellId
```

### 3. Optional: Refine the result

Due to the nature of S2 Cellid, the equi-join results might have a few false-positives depending on the S2 level you choose. A smaller level indicates bigger cells, less exploded rows, but more false positives.

To ensure the correctness, you can use one of the [Spatial Predicates](Geometry-Functions.md#predicates) to filter out them. Use this query instead of the query in Step 2.

```sql
SELECT lcs.id as lcs_id, lcs.geom as lcs_geom, lcs.name as lcs_name, rcs.id as rcs_id, rcs.geom as rcs_geom, rcs.name as rcs_name
FROM lcs, rcs
WHERE lcs.cellId = rcs.cellId AND ST_Contains(lcs.geom, rcs.geom)
```

As you see, compared to the query in Step 2, we added one more filter, which is `ST_Contains`, to remove false positives. You can also use `ST_Intersects` and so on.

!!!tip
	You can skip this step if you don't need 100% accuracy and want faster query speed.

### 4. Optional: De-duplicate

Due to the explode function used when we generate S2 Cell Ids, the resulting DataFrame may have several duplicate <lcs_geom, rcs_geom> matches. You can remove them by performing a GroupBy query.

```sql
SELECT lcs_id, rcs_id, first(lcs_geom), first(lcs_name), first(rcs_geom), first(rcs_name)
FROM joinresult
GROUP BY (lcs_id, rcs_id)
```

The `first` function is to take the first value from a number of duplicate values.

If you don't have a unique id for each geometry, you can also group by geometry itself. See below:

```sql
SELECT lcs_geom, rcs_geom, first(lcs_name), first(rcs_name)
FROM joinresult
GROUP BY (lcs_geom, rcs_geom)
```

!!!note
	If you are doing point-in-polygon join, this is not a problem and you can safely discard this issue. This issue only happens when you do polygon-polygon, polygon-linestring, linestring-linestring join.

### S2 for distance join

This also works for distance join. You first need to use `ST_Buffer(geometry, distance)` to wrap one of your original geometry column. If your original geometry column contains points, this `ST_Buffer` will make them become circles with a radius of `distance`.

Since the coordinates are in the longitude and latitude system, so the unit of `distance` should be degree instead of meter or mile. You can get an approximation by performing `METER_DISTANCE/111000.0`, then filter out false-positives. Note that this might lead to inaccurate results if your data is close to the poles or antimeridian.

In a nutshell, run this query first on the left table before Step 1. Please replace `METER_DISTANCE` with a meter distance. In Step 1, generate S2 IDs based on the `buffered_geom` column. Then run Step 2, 3, 4 on the original `geom` column.

```sql
SELECT id, geom, ST_Buffer(geom, METER_DISTANCE/111000.0) as buffered_geom, name
FROM lefts
```

## Regular spatial predicate pushdown

Introduction: Given a join query and a predicate in the same WHERE clause, first executes the Predicate as a filter, then executes the join query.

SQL Example

```sql
SELECT *
FROM polygondf, pointdf
WHERE ST_Contains(polygondf.polygonshape,pointdf.pointshape)
AND ST_Contains(ST_PolygonFromEnvelope(1.0,101.0,501.0,601.0), polygondf.polygonshape)
```

Spark SQL Physical plan:

```
== Physical Plan ==
RangeJoin polygonshape#20: geometry, pointshape#43: geometry, false
:- Project [st_polygonfromenvelope(cast(_c0#0 as decimal(24,20)), cast(_c1#1 as decimal(24,20)), cast(_c2#2 as decimal(24,20)), cast(_c3#3 as decimal(24,20)), mypolygonid) AS polygonshape#20]
:  +- Filter  **org.apache.spark.sql.sedona_sql.expressions.ST_Contains$**
:     +- *FileScan csv
+- Project [st_point(cast(_c0#31 as decimal(24,20)), cast(_c1#32 as decimal(24,20)), myPointId) AS pointshape#43]
   +- *FileScan csv
```

## Push spatial predicates to GeoParquet

Sedona supports spatial predicate push-down for GeoParquet files. When spatial filters were applied to dataframes backed by GeoParquet files, Sedona will use the
[`bbox` properties in the metadata](https://github.com/opengeospatial/geoparquet/blob/v1.0.0-beta.1/format-specs/geoparquet.md#bbox)
to determine if all data in the file will be discarded by the spatial predicate. This optimization could reduce the number of files scanned
when the queried GeoParquet dataset was partitioned by spatial proximity.

Within a GeoParquet 2.0 file, Sedona also skips row groups. It reads the bounding box that the geospatial statistics of a row group have for the geometry column, and skips the row group by the test that it applies to the `bbox` of a file. A file of geometries that are sorted by spatial proximity is therefore read in part, also when it is the only file of the dataset. This applies on Spark 4.1 and later. A GeoParquet 1.1 file has no such statistics, and all row groups of a file that is not skipped are read. Sedona writes the statistics for GeoParquet 2.0 files, see [Write GeoParquet 2.0](../../tutorial/files/geoparquet-sedona-spark.md#write-geoparquet-20).

To maximize the performance of Sedona GeoParquet filter pushdown, we suggest that you sort the data by their geohash values (see [ST_GeoHash](Geometry-Output/ST_GeoHash.md)) and then save as a GeoParquet file. An example is as follows:

```
SELECT col1, col2, geom, ST_GeoHash(geom, 5) as geohash
FROM spatialDf
ORDER BY geohash
```

The following figure is the visualization of a GeoParquet dataset. `bbox`es of all GeoParquet files were plotted as blue rectangles and the query window was plotted as a red rectangle. Sedona will only scan 1 of the 6 files to
answer queries such as `SELECT * FROM geoparquet_dataset WHERE ST_Intersects(geom, <query window>)`, thus only part of the data covered by the light green rectangle needs to be scanned.

![Visualization of a GeoParquet dataset](../../image/geoparquet-pred-pushdown.png "Visualization of a GeoParquet dataset")

We can compare the metrics of querying the GeoParquet dataset with or without the spatial predicate and observe that querying with spatial predicate results in fewer number of rows scanned.

| Without spatial predicate                                                                       | With spatial predicate |
|-------------------------------------------------------------------------------------------------| ----------- |
| ![Scan geoparquet without spatial predicate](../../image/scan-parquet-without-spatial-pred.png) | ![Scan geoparquet with spatial predicate](../../image/scan-parquet-with-spatial-pred.png) |

Spatial predicate push-down to GeoParquet is enabled by default. Users can manually disable it by setting the Spark configuration `spark.sedona.geoparquet.spatialFilterPushDown` to `false`.

A file is always scanned when a column of the read has values of another SRID in the file than the schema of the read gives that column, whether the filter is on that column or not: the read of such a file fails as it does without the filter. This applies on Spark 4.2 and later, where the type of a column names its SRID.

### Filter by a distance

[ST_DWithin](Predicates/ST_DWithin.md) and a comparison of [ST_Distance](Measurement-Functions/ST_Distance.md) with a constant, by `<` or `<=`, skip files and row groups when the distance is one on the plane, in the units of the coordinates. A file or a row group is read when its bounding box is within that distance of the bounding box of the geometry of the query.

A distance in meters between two geometries skips no file and no row group. This is so for [ST_DistanceSphere](Measurement-Functions/ST_DistanceSphere.md), [ST_DistanceSpheroid](Measurement-Functions/ST_DistanceSpheroid.md) and `ST_DWithin` with `useSpheroid` set to `true`. They measure between the centroids of the two geometries, on a sphere or a spheroid and across the antimeridian. The bounding box of a file or a row group is one of a plane and does not bound that distance, so Sedona applies such a predicate to every row.

!!!tip
    To filter a GeoParquet dataset by a distance in meters, store the column as a geography column and filter it with `ST_DWithin`. This is the recommended way. The filter skips row groups by a bounding box on the sphere, see [Push geography predicates to GeoParquet](#push-geography-predicates-to-geoparquet), and it measures the shortest distance between the two geographies, not the distance between their centroids.

Write the geometry column of a dataset of longitudes and latitudes as a geography column once, to GeoParquet 2.0 files. This needs Spark 4.1 or later.

=== "Spark 4.2 and later"

    ```python
    (
        df.selectExpr("*", "ST_GeogFromWKB(ST_AsBinary(geom)) AS geog")
        .write.format("geoparquet")
        .option("geoparquet.version", "2.0.0")
        .save(path)
    )
    ```

=== "Spark 4.1"

    ```python
    (
        df.selectExpr("*", "ST_GeomToGeography(geom) AS geog")
        .write.format("geoparquet")
        .option("geoparquet.version", "2.0.0")
        .save(path)
    )
    ```

On Spark 4.2 and later a geography column is of Spark's native geography type, which names the SRID of the column. `ST_GeogFromWKB` with one argument is Spark's function there, and gives a geography of SRID 4326. [ST_GeomToGeography](geography/Geography-Constructors/ST_GeomToGeography.md) gives a geography of the SRID of its geometry, in a column whose type names no SRID, and a GeoParquet file does not take such a column.

Then filter the geography column:

```sql
SELECT *
FROM geoparquet_dataset
WHERE ST_DWithin(geog, ST_GeogFromWKT('POINT (-122.33 47.61)', 4326), 5000.0)
```

#### A dataset that is stored as geometries

A query can also read a geometry column as geographies, with [ST_GeomToGeography](geography/Geography-Constructors/ST_GeomToGeography.md), and Sedona skips files and row groups for it:

```sql
SELECT *
FROM geoparquet_dataset
WHERE ST_DWithin(ST_GeomToGeography(geom), ST_GeogFromWKT('POINT (-122.33 47.61)', 4326), 5000.0)
```

This is the way to filter a dataset by a distance in meters without writing it again, on every Spark version and for GeoParquet 1.x files as well. It keeps the rows that the same filter on a geography column keeps: the distance is the shortest one between the two geographies. The coordinates of the column have to be longitudes and latitudes.

Sedona reads the planar bounding box of the geometry column for this filter: the `bbox` of a file, and the box of a row group of a GeoParquet 2.0 file on Spark 4.1 and later. The edges of a geography leave the planar box of its vertices towards the poles, so Sedona makes the box larger by that before it compares it with the geography of the query. A geography column skips more, because its boxes are those of the geographies. A file or a row group is always read when its planar box spans half of all longitudes or more, as that of geometries on both sides of the antimeridian does, when the box reaches a pole, and when its bounds are no longitudes and latitudes.

[ST_Intersects](Predicates/ST_Intersects.md), [ST_Contains](Predicates/ST_Contains.md), [ST_Within](Predicates/ST_Within.md) and [ST_Equals](Predicates/ST_Equals.md) between `ST_GeomToGeography(geom)` and a geography of the query skip data in the same way.

On Spark 4.2 and later a geography has an SRID, and `ST_GeomToGeography` fails for a geometry whose SRID is not that of a geographic coordinate reference system, such as a geometry column that has no SRID. Set the SRID in the query, as in `ST_GeomToGeography(ST_SetSRID(geom, 4326))`. The filter is pushed down for that as well. It is pushed down only where every geometry is known to have one SRID that a geography takes. With another SRID, such as 3857, the query fails as it does without the filter, and for a column of more than one SRID every file is read.

## Push geography predicates to GeoParquet

A predicate between a geography column and a geography of the query skips row groups of GeoParquet 2.0 files. Sedona reads the bounding box that the geospatial statistics of a row group have for the column, and skips the row group when the geography of the query is outside of that box. The box is one on the sphere: it covers the edges of the geographies and not only their vertices, and it can cross the antimeridian.

```sql
SELECT *
FROM geoparquet_dataset
WHERE ST_DWithin(geog, ST_GeogFromWKT('POINT (-122.33 47.61)', 4326), 5000.0)
```

The predicates are these, with the column as either argument:

| Predicate | A row group is read when its box |
| --- | --- |
| [ST_Intersects](Predicates/ST_Intersects.md), [ST_Contains](Predicates/ST_Contains.md), [ST_Within](Predicates/ST_Within.md), [ST_Equals](Predicates/ST_Equals.md) | has a point in common with the box of the geography of the query |
| [ST_DWithin](Predicates/ST_DWithin.md) with a distance that is a constant | has a point in common with that box, made larger by the distance |

A row group is always read when it has no such box, which is the case for a file that was written without these statistics. So is every row group of a file in which a column of the read has values of another SRID than the schema of the read gives that column, whether the filter is on that column or not: the read of such a file fails as it does without the filter. Sedona writes them for GeoParquet 2.0 files, see [Write GeoParquet 2.0](../../tutorial/files/geoparquet-sedona-spark.md#write-geoparquet-20). Whole files are not skipped by their GeoParquet metadata, which has no bounding box for a geography column, so the footer of every file is read.

This needs Spark 4.1 or later, whose Parquet library has the `GEOGRAPHY` logical type and its statistics. It is enabled by default, and `spark.sedona.geoparquet.spatialFilterPushDown` set to `false` turns it off. Sort the data by location before writing it, as for a geometry column, so that the geographies of a row group are close to each other.

## Box2D filter pushdown

When a query filters on a `Box2D`-typed column (see [Box2D Functions](box2d/Box2D-Functions.md)) using [ST_Intersects](Predicates/ST_Intersects.md) or [ST_Contains](Predicates/ST_Contains.md) against a literal `Box2D`, Sedona translates the predicate into Parquet row-group inequalities on the column's underlying `xmin` / `ymin` / `xmax` / `ymax` leaves and pushes them down via `ParquetInputFormat.setFilterPredicate`. Parquet's row-group statistics machinery then skips row groups whose recorded min/max disprove the predicate — no file metadata scan is required.

The pushdown applies whenever both arguments resolve to Spark `Box2DUDT`. The simplest way to get a Box2D column is to materialise it with `ST_Box2D(geom)` before writing the dataset, or to use the SQL cast `CAST(geom AS box2d)`. Sedona's auto-generated `<geom>_bbox` covering column is written as a plain `struct<xmin, ymin, xmax, ymax>` — it satisfies the GeoParquet 1.1 covering-bbox contract but is not a `Box2D`, so the Box2D pushdown does not target it directly. Use it through [Push spatial predicates to GeoParquet](#push-spatial-predicates-to-geoparquet) (which prunes via the file-level bbox metadata), or write the column explicitly as `ST_Box2D(geom)` if you want row-group-level pruning.

SQL Example

```sql
SELECT *
FROM geoparquet_dataset
WHERE ST_Intersects(
    geom_bbox,
    ST_MakeBox2D(ST_Point(0.0, 0.0), ST_Point(10.0, 10.0)))
```

Predicate types and the per-row inequality system they translate to:

| Predicate (Box2D / Box2D)               | Pushed-down conjunction (per row)                                                                                                            |
| --------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| `ST_Intersects(box_col, lit)`           | `box.xmax >= lit.xmin AND box.xmin <= lit.xmax AND box.ymax >= lit.ymin AND box.ymin <= lit.ymax` (symmetric — reverse arg order is identical) |
| `ST_Contains(box_col, lit)`             | `box.xmin <= lit.xmin AND box.xmax >= lit.xmax AND box.ymin <= lit.ymin AND box.ymax >= lit.ymax`                                            |
| `ST_Contains(lit, box_col)`             | `box.xmin >= lit.xmin AND box.xmax <= lit.xmax AND box.ymin >= lit.ymin AND box.ymax <= lit.ymax`                                            |

Pushdown is enabled by default and is gated by two flags. The optimizer rule that attaches the Box2D spatial filter is controlled by `spark.sedona.geoparquet.spatialFilterPushDown` (Sedona's master spatial-pushdown toggle, default `true`); the actual injection into the Parquet read path is then additionally gated by Spark's `spark.sql.parquet.filterPushdown` (default `true`). Disabling either disables Box2D pushdown.

Inverted-bound literals (`xmin > xmax` / `ymin > ymax`) are not pushed down — the predicate falls back to per-row evaluation so callers see the expected `IllegalArgumentException` from the scalar contract.

## Box2D spatial join

`ST_Intersects` and `ST_Contains` between two `Box2D` columns route through the same physical operators as their `Geometry` counterparts (`ST_Intersects` / `ST_Covers`). The planner picks the bbox path when both children resolve to `Box2DUDT`. At the executor boundary each `Box2D` row is materialised into the implied rectangular polygon, after which the partitioner, R-tree index, and refine evaluator run unchanged. JTS short-circuits axis-aligned rectangle predicates via `RectangleIntersects` / `RectangleContains`, so the refine step pays only the four-double envelope comparison.

`ST_Contains` between two Box2D columns uses `SpatialPredicate.COVERS` semantics at the join layer — JTS `covers` matches the closed-interval contract (JTS `contains`, strict-interior, would reject edge-sharing pairs).

SQL Example — range join:

```sql
SELECT *
FROM left_boxes L, right_boxes R
WHERE ST_Intersects(L.box, R.box)
```

SQL Example — broadcast index join:

```sql
SELECT /*+ BROADCAST(R) */ *
FROM left_boxes L, right_boxes R
WHERE ST_Intersects(L.box, R.box)
```

Inverted-bound input on either side raises `IllegalArgumentException` from the join-side validation path, matching the scalar predicate contract.
