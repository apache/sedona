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

# ST_LocalOutlierFactor

Introduction: Computes the Local Outlier Factor (LOF) for each point in the input dataset.

Local Outlier Factor is an algorithm for determining the degree to which a single record is an inlier or outlier. It is
based on how close a record is to its `k` nearest neighbors vs how close those neighbors are to their `k` nearest
neighbors. Values substantially less than `1` imply that the record is an inlier, while values greater than `1` imply that
the record is an outlier.

The function takes a geometry or a geography column:

- Geometries are ranked and measured by their distance in the plane, in the units of the coordinates.
- Geographies are ranked and measured by their distance on the sphere, in meters. Each row is matched with its nearest rows by a broadcast `ST_KNN` join of the table with itself, so the whole table has to fit in memory.

The argument has to be a column. When the query computes the geometry or geography and uses it nowhere but in this function, Spark replaces the column with the expression that computes it, and the call raises an error. Select the column as well, or add it to a cached view as in the second example. To rank geometries in longitude and latitude on the sphere, add their geography as a column.

![ST_LocalOutlierFactor](../../../image/ST_LocalOutlierFactor/ST_LocalOutlierFactor.svg "ST_LocalOutlierFactor")

Format:

`ST_LocalOutlierFactor(geometry: Geometry, k: Int)`

`ST_LocalOutlierFactor(geography: Geography, k: Int)`

Return type: `Double`

Since: `v1.7.1`. Geographies since `v2.0.0`.

!!!warning
    Before `v2.0.0`, the function took a third argument, `useSphere`. It is removed, and a call with three arguments raises an error. See [Migrating to Sedona 2.0](../../../setup/migration-2.0.md#st_knn-use_spheroid).

SQL Example

```sql
SELECT ST_LocalOutlierFactor(geometry, 5)
```

Output:

```
1.0009256283408587
```

SQL Example on the sphere, for points in longitude and latitude. The table `places` has 12 points between 70 and 72 degrees north:

```sql
CACHE TABLE places_on_the_sphere AS
SELECT *, ST_GeomToGeography(ST_SetSRID(geometry, 4326)) AS geog FROM places;

SELECT ST_LocalOutlierFactor(geog, 4) FROM places_on_the_sphere
```

Output, for the row at `POINT (3.879 70.074)`:

```
1.302791139998933
```
