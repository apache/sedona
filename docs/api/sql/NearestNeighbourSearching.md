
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

Sedona supports nearest-neighbour searching on geospatial data by providing a geospatial k-Nearest Neighbors (kNN) join method. This method involves identifying the k-nearest neighbors for a given spatial point or region based on geographic proximity, typically using spatial coordinates and a suitable distance metric like Euclidean or great-circle distance.

## ST_KNN

Introduction: join operation to find the k-nearest neighbors of a point or region in a spatial dataset.

Format:

`ST_KNN(R: Table, S: Table, k: Integer)`

`ST_KNN(R: Table, S: Table, k: Integer, include_tie_breakers: Boolean)`

Where R is the queries side table and S is the object side table, K is the number of neighbors. include_tie_breakers is a boolean value that determines whether ties are returned, as described under [Ties](#ties).

Neighbors are ranked by their distance in the plane, in the units of the coordinates. This fits data in a projected coordinate reference system.

To rank neighbors by their distance on the sphere, in meters, use the Geography type. This is the way to join data in longitude and latitude. See [ST_KNN on Geography](#st_knn-on-geography), which also has an example for [geometry columns in longitude and latitude](#st_knn-geometry-as-geography).

!!!warning
    Before `v2.0.0`, the fourth argument of `ST_KNN` was `use_spheroid`. It is removed, and the fourth argument is now `include_tie_breakers`. A query that still passes `true` or `false` for `use_spheroid` runs without an error and has another meaning. See [Migrating to Sedona 2.0](../../setup/migration-2.0.md#st_knn-use_spheroid).

Queries side table contains geometries that are used to find the k-nearest neighbors in the object side table.

The distance between two geometries is the one that [ST_Distance](Measurement-Functions/ST_Distance.md) returns. For lines and polygons it is the shortest distance between the two, and it is zero when they intersect.

Empty geometries are skipped: an empty query geometry has no neighbors, and an empty object geometry is never returned as a neighbor.

**Note for Inner Join:**

- The `ST_KNN` join only supports left inner join.
- It returns only pairs where there is at least one matching neighbor within the k nearest neighbors.
- If a query point has no valid neighbor (e.g., because k is too large), it is excluded from the result.

### Ties

Several objects can be exactly as far from a query geometry as its k-th nearest neighbor. By default the join returns `k` neighbors and leaves the other tied objects out. When `include_tie_breakers` is `true`, the result includes all the tied objects, so a query geometry can have more than `k` neighbors. When it is `false`, the result has at most `k` neighbors.

Two objects are tied when they are equally far from the query geometry in the distance that ranks the neighbors: the distance in the plane for geometries, and the distance on the sphere for geographies. Different rows with the same geometry are different objects, and the result includes each of them.

SQL Example:

```sql
SELECT *
FROM queries JOIN objects
ON ST_KNN(queries.geom, objects.geom, 3, true)
```

`include_tie_breakers` must be a constant `true` or `false`. It is available since `v2.0.0`.

When `ST_KNN` is called without `include_tie_breakers`, the following sedona config decides. It is `false` unless set:

```
spark.sedona.join.knn.includeTieBreakers=true
```

### ST_KNN on Geography

Format:

`ST_KNN(R: Geography, S: Geography, k: Integer)`

`ST_KNN(R: Geography, S: Geography, k: Integer, include_tie_breakers: Boolean)`

Since: `v2.0.0`

`ST_KNN` also accepts [Geography](geography/Geography-Functions.md) columns. R is the queries side and S is the object side, as above. Each query row is joined with its `k` nearest object rows.

Neighbors are ranked by the distance that [ST_Distance](geography/Geography-Functions/ST_Distance.md) returns for two geographies: the shortest distance on the sphere between them, in meters. This has two consequences:

- Lines and polygons are not replaced by their centroids. The distance to a polygon is the distance to its nearest point, and it is zero when the query lies inside the polygon.
- Neighbors are found correctly across the antimeridian and around the poles.

Both arguments must be geographies. Geometry columns in longitude and latitude do not have to be stored again: convert them in the join condition with [ST_GeomToGeography](geography/Geography-Constructors/ST_GeomToGeography.md), as shown under [Geometry columns in longitude and latitude](#st_knn-geometry-as-geography). The same conversion joins a geography with a geometry.

A geography `ST_KNN` join runs as a broadcast join, so one side must fit in memory. Either side can be broadcast. Add a broadcast hint to the smaller side, or set `sedona.join.autoBroadcastJoinThreshold` high enough for Sedona to broadcast it automatically. If neither side is broadcast, query planning fails with an error. Only inner joins are supported.

The other rules on this page apply to geographies as well: NULL and empty geographies are skipped, [ties](#ties) are returned only when `include_tie_breakers` is `true` or, without that argument, when `spark.sedona.join.knn.includeTieBreakers` is `true`, and additional `ON` predicates that remain in the join condition after optimization are evaluated on the neighbors that `ST_KNN` selected.

SQL Example:

```sql
SELECT /*+ BROADCAST(a) */
    s.name AS station,
    a.name AS airport,
    ROUND(ST_Distance(s.geog, a.geog) / 1000) AS km
FROM stations AS s
JOIN airports AS a
ON ST_KNN(s.geog, a.geog, 1)
ORDER BY station
```

With these two tables:

```
stations                              airports
name          geog                    name    geog
Suva          POINT (178.44 -18.14)   Apia    POINT (-171.76 -13.83)
Longyearbyen  POINT (15.63 78.22)     Noumea  POINT (166.46 -22.27)
                                      Alert   POINT (-62.35 82.50)
                                      Tromso  POINT (18.96 69.65)
```

Output:

```
+------------+-------+------+
|station     |airport|km    |
+------------+-------+------+
|Longyearbyen|Tromso |958.0 |
|Suva        |Apia   |1152.0|
+------------+-------+------+
```

Apia is on the other side of the antimeridian from Suva. In longitude and latitude degrees it looks much farther away than Noumea, but on the sphere it is the nearer of the two.

#### Geometry columns in longitude and latitude { #st_knn-geometry-as-geography }

When the tables hold geometries in longitude and latitude, convert both sides to geographies in the join condition.

SQL Example:

```sql
SELECT /*+ BROADCAST(a) */
    s.name AS station,
    a.name AS airport
FROM stations AS s
JOIN airports AS a
ON ST_KNN(
    ST_GeomToGeography(ST_SetSRID(s.geom, 4326)),
    ST_GeomToGeography(ST_SetSRID(a.geom, 4326)),
    1)
ORDER BY station
```

With the stations and airports of the example above, stored as geometries in a column `geom`:

Output:

```
+------------+-------+
|station     |airport|
+------------+-------+
|Longyearbyen|Tromso |
|Suva        |Apia   |
+------------+-------+
```

`ST_KNN(s.geom, a.geom, 1)` on the same columns ranks the airports in the plane and returns Noumea for Suva: as plane coordinates, the longitudes 178.44 and -171.76 are 350 degrees apart.

The example takes the coordinates of `geom` to be WGS84 longitude and latitude. `ST_GeomToGeography` gives the geography the SRID of the geometry. On Spark 4.2 and later a geography must have the SRID of a geographic coordinate reference system, so the conversion fails for a geometry that has no SRID. [ST_SetSRID](Spatial-Reference-System/ST_SetSRID.md) sets the SRID and leaves the coordinates as they are. Leave it out when the geometries already have SRID 4326.

Geometries in another coordinate reference system must be transformed to WGS84 first with [ST_Transform](Spatial-Reference-System/ST_Transform.md), as in `ST_GeomToGeography(ST_Transform(geom, 'EPSG:4806', 'EPSG:4326'))`. This also holds for another system in longitude and latitude, which can have another datum or prime meridian: EPSG:4806 counts longitudes from Rome, 12.45 degrees east of Greenwich.

### Filter Pushdown Considerations:

When using ST_KNN with filters applied to the resulting DataFrame, some of these filters may be pushed down to the object side of the kNN join. This means the filters will be applied to the object side reader before the kNN join is executed. If you want the filters to be applied after the kNN join, ensure that you first materialize the kNN join results and then apply the filters.

For example, you can use the following approach:

Scala Example:

```
val knnResult = knnJoinDF.cache()
val filteredResult = knnResult.filter(condition)
```

SQL Example:

```
CREATE OR REPLACE TEMP VIEW knnResult AS
SELECT * FROM (
  -- Your KNN join SQL here
) AS knnView;
CACHE TABLE knnResult;
SELECT * FROM knnResult WHERE condition;
```

Additional `ON` predicates that remain in the kNN join condition are evaluated on the neighbors selected by `ST_KNN`. If a predicate rejects a selected pair, the join does not choose another neighbor to replace it, so it may return fewer than `k` neighbors for a query geometry. Spark may push predicates that reference only one input below the join, as described above.

Use only one `ST_KNN` predicate per join condition. When combining it with another spatial predicate, place `ST_KNN` before predicates such as `ST_Intersects` in the `ON` condition; otherwise, query planning may reject the join.

### Optimization Barrier

Use the `barrier` function to prevent filter pushdown and control predicate evaluation order in complex spatial joins. This function creates an optimization barrier by evaluating boolean expressions at runtime.

The `barrier` function takes a boolean expression as a string, followed by pairs of variable names and their values that will be substituted into the expression:

```sql
barrier(expression, var_name1, var_value1, var_name2, var_value2, ...)
```

The placement of filters relative to KNN joins changes the semantic meaning of the query:

- **Filter before KNN**: First filters the data, then finds K nearest neighbors from the filtered subset. This answers "What are the K nearest high-rated restaurants?"
- **Filter after KNN**: First finds K nearest neighbors from all data, then filters those results. This answers "Of the K nearest restaurants, which ones are high-rated?"

### Example

Find the 3 nearest high-rated restaurants to luxury hotels, ensuring the KNN join completes before filtering.

```sql
SELECT
    h.name AS hotel,
    r.name AS restaurant,
    r.rating
FROM hotels AS h
INNER JOIN restaurants AS r
ON ST_KNN(h.geometry, r.geometry, 3)
WHERE barrier('rating > 4.0 AND stars >= 4',
              'rating', r.rating,
              'stars', h.stars)
```

With the barrier function, this query first finds the 3 nearest restaurants to each hotel (regardless of rating), then filters to keep only those pairs where the restaurant has rating > 4.0 and the hotel has stars >= 4. Without the barrier, an optimizer might push the filters down, changing the query to first filter for high-rated restaurants and luxury hotels, then find the 3 nearest among those filtered sets.

### Handling SQL-Defined Tables in ST_KNN Joins:

When creating DataFrames from hard-coded SQL select statements in Sedona, and later using them in `ST_KNN` joins, Sedona may attempt to optimize the query in a way that bypasses the intended kNN join logic. Specifically, if you create DataFrames with hard-coded SQL, such as:

```scala
val df1 = sedona.sql("SELECT ST_Point(0.0, 0.0) as geom1")
val df2 = sedona.sql("SELECT ST_Point(0.0, 0.0) as geom2")

val df = df1.join(df2, expr("ST_KNN(geom1, geom2, 1)"))
```

Sedona may optimize the join to a form like this:

```sql
SELECT ST_KNN(ST_Point(0.0, 0.0), ST_Point(0.0, 0.0), 1)
```

As a result, the ST_KNN function is handled as a User-Defined Function (UDF) instead of a proper join operation, preventing Sedona from initiating the kNN join execution path. Unlike typical UDFs, the ST_KNN function operates on multiple rows across DataFrames, not just individual rows. When this occurs, the query fails with an UnsupportedOperationException, indicating that the KNN predicate is not supported.

Workaround:

To prevent Spark's optimization from bypassing the kNN join logic, the DataFrames created with hard-coded SQL select statements must be materialized before performing the join. By caching the DataFrames, you can instruct Spark to avoid this undesired optimization:

```scala
val df1 = sedona.sql("SELECT ST_Point(0.0, 0.0) as geom1").cache()
val df2 = sedona.sql("SELECT ST_Point(0.0, 0.0) as geom2").cache()

val df = df1.join(df2, expr("ST_KNN(geom1, geom2, 1)"))
```

Materializing the DataFrames with .cache() ensures that the correct kNN join path is followed in the Spark logical plan and prevents the optimization that would treat ST_KNN as a simple UDF.

### SQL Example

Suppose we have two tables `QUERIES` and `OBJECTS` with the following data:

QUERIES table:

```
ID  GEOMETRY            NAME
1   POINT(1 1)	        station1
2   POINT(10 10)	    station2
3   POINT(-0.5 -0.5)	station3
```

OBJECTS table:

```
ID  GEOMETRY            NAME
1	POINT(11 5)         bank1
2	POINT(12 1)         bank2
3	POINT(-1 -1)        bank3
4	POINT(-3 5)         bank4
5	POINT(9 8)          bank5
6	POINT(4 3)          bank6
7	POINT(-4 -5)        bank7
8	POINT(4 -2)         bank8
9	POINT(-3 1)         bank9
10	POINT(-7 3)         bank10
11	POINT(11 5)         bank11
12	POINT(12 1)         bank12
13	POINT(-1 -1)        bank13
14	POINT(-3 5)         bank14
15	POINT(9 8)          bank15
16	POINT(4 3)          bank16
17	POINT(-4 -5)        bank17
18	POINT(4 -2)         bank18
19	POINT(-3 1)         bank19
20	POINT(-7 3)         bank20
```

```sql
SELECT
    QUERIES.ID AS QUERY_ID,
    QUERIES.GEOMETRY AS QUERIES_GEOM,
    OBJECTS.GEOMETRY AS OBJECTS_GEOM
FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOMETRY, OBJECTS.GEOMETRY, 4)
```

Output:

```
+--------+-----------------+-------------+
|QUERY_ID|QUERIES_GEOM     |OBJECTS_GEOM |
+--------+-----------------+-------------+
|3       |POINT (-0.5 -0.5)|POINT (-1 -1)|
|3       |POINT (-0.5 -0.5)|POINT (-1 -1)|
|3       |POINT (-0.5 -0.5)|POINT (-3 1) |
|3       |POINT (-0.5 -0.5)|POINT (-3 1) |
|1       |POINT (1 1)      |POINT (-1 -1)|
|1       |POINT (1 1)      |POINT (-1 -1)|
|1       |POINT (1 1)      |POINT (4 3)  |
|1       |POINT (1 1)      |POINT (4 3)  |
|2       |POINT (10 10)    |POINT (9 8)  |
|2       |POINT (10 10)    |POINT (9 8)  |
|2       |POINT (10 10)    |POINT (11 5) |
|2       |POINT (10 10)    |POINT (11 5) |
+--------+-----------------+-------------+
```
