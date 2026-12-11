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

# ST_DBSCAN

Introduction: Performs a DBSCAN clustering across the entire dataframe.

Returns a struct containing the cluster ID and a boolean indicating if the record is a core point in the cluster.

- `epsilon` is the maximum distance between two points for them to be considered as part of the same cluster.
- `minPoints` is the minimum number of neighbors a single record must have to form a cluster.

The function takes a geometry or a geography column:

- Geometries are measured by their distance in the plane, in the units of the coordinates.
- Geographies are measured by their distance on the sphere, in meters. Each row is matched with its neighbors by a broadcast join of the table with itself, so the whole table has to fit in memory.

The spatial argument can be a column or an expression computed from input columns. To measure longitude and latitude coordinates on the sphere, convert the geometry to a geography, as in the second example.

![ST_DBSCAN](../../../image/ST_DBSCAN/ST_DBSCAN.svg "ST_DBSCAN")

Format:

`ST_DBSCAN(geom: Geometry, epsilon: Double, minPoints: Integer)`

`ST_DBSCAN(geog: Geography, epsilon: Double, minPoints: Integer)`

Return type: `Struct<isCore: Boolean, cluster: Long>`

Since: `v1.7.1`. Geographies since `v2.0.0`.

!!!warning
    Before `v2.0.0`, the function took a fourth argument, `useSpheroid`. It is removed, and a call with four arguments raises an error. See [Migrating to Sedona 2.0](../../../setup/migration-2.0.md#st_knn-use_spheroid).

SQL Example

```sql
SELECT ST_DBSCAN(geom, 1.0, 2)
```

Output:

```
{true, 85899345920}
```

SQL Example on the sphere. The table `places` has an `id` and points in longitude and latitude. Ids 1 to 4 lie on both sides of the antimeridian, 333.585 m apart in a row:

```sql
SELECT id, geog, ST_DBSCAN(geog, 500.0, 3) AS dbscan
FROM (SELECT id, ST_GeomToGeography(ST_SetSRID(geometry, 4326)) AS geog FROM places)
```

Output, for ids 1 to 4, which form one cluster:

```
1  POINT (179.995 0)   {false, 309237645312}
2  POINT (179.998 0)   {true, 309237645312}
3  POINT (-179.999 0)  {true, 309237645312}
4  POINT (-179.996 0)  {false, 309237645312}
```
