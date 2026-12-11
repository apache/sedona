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

# ST_BinaryDistanceBandColumn

Introduction: Introduction: Returns a `weights` column containing every record in a dataframe within a specified `threshold` distance.

The `weights` column is an array of structs containing the `attributes` from each neighbor and that neighbor's weight. Since this is a binary distance band function, weights of neighbors within the threshold will always be
`1.0`.

The function takes a geometry or a geography column:

- Geometries are measured by their distance in the plane, in the units of the coordinates.
- Geographies are measured by their distance on the sphere, in meters. Each row is matched with its neighbors by a broadcast join of the table with itself, so the whole table has to fit in memory.

The spatial argument has to be a column, and `attributes` has to include it. The column can be computed by a subquery. To measure longitude and latitude coordinates on the sphere, convert the geometry to a geography, as in the second example.

Format:

`ST_BinaryDistanceBandColumn(geometry: Geometry, threshold: Double, includeZeroDistanceNeighbors: boolean, includeSelf: boolean, attributes: Struct)`

`ST_BinaryDistanceBandColumn(geography: Geography, threshold: Double, includeZeroDistanceNeighbors: boolean, includeSelf: boolean, attributes: Struct)`

Return type: `Array<Struct<neighbor: Integer, value: Double>>`

Since: `v1.7.1`. Geographies since `v2.0.0`.

!!!warning
    Before `v2.0.0`, the function took a fifth argument, `useSpheroid`, before `attributes`. It is removed, and a call with six arguments raises an error. See [Migrating to Sedona 2.0](../../../setup/migration-2.0.md#st_knn-use_spheroid).

SQL Example

```sql
ST_BinaryDistanceBandColumn(geometry, 1.0, true, true, struct(id, geometry))
```

Output:

```sql
{% raw %}
[{{15, POINT (3 1.9)}, 1.0}, {{16, POINT (3 2)}, 1.0}, {{17, POINT (3 2.1)}, 1.0}, {{18, POINT (3 2.2)}, 1.0}]
{% endraw %}
```

SQL Example on the sphere. The table `places` has an `id` and points in longitude and latitude. Ids 1 to 4 lie on both sides of the antimeridian, 333.585 m apart in a row:

```sql
SELECT id, geog, ST_BinaryDistanceBandColumn(geog, 500.0, true, false, struct(id, geog)) AS weights
FROM (SELECT id, ST_GeomToGeography(ST_SetSRID(geometry, 4326)) AS geog FROM places)
```

Output, for the row with id 2:

```sql
{% raw %}
[{{1, POINT (179.995 0)}, 1.0}, {{3, POINT (-179.999 0)}, 1.0}]
{% endraw %}
```
