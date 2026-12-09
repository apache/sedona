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

# ST_StraightSkeleton

Introduction: Computes the straight skeleton of a polygonal geometry. The straight skeleton is a method of representing a polygon by a topological skeleton, formed by a continuous shrinking process where each edge moves inward in parallel at a uniform speed.

This function uses the weighted straight skeleton algorithm based on Felkel's approach.

This function may have significant performance limitations when processing polygons with a very large number of vertices. For very large polygons (e.g., 10,000+ vertices), applying vertex reduction or simplification is essential to achieve practical computation times.

Outlines traced from raster pixels, or pieces cut by `ST_SubDivide`, often contain many short, near-collinear edges. These trigger degenerate events in the skeleton algorithm: the call still returns a result, but the skeleton can be degraded around such edges. Simplifying the input first, for example with `ST_SimplifyPreserveTopology`, avoids this and also reduces computation time.

Format:

`ST_StraightSkeleton(geom: Geometry)`

`ST_StraightSkeleton(geom: Geometry, maxVertices: Integer)`

Optional parameters:

`maxVertices` : Maximum number of vertices kept in each ring (the exterior ring and each hole) before the skeleton is computed. A ring with more vertices is simplified by repeatedly merging its shortest edge until it has `maxVertices` vertices (at least 3). The default, `0`, disables the simplification.

Return type: `Geometry`

Since: `v1.8.0`

SQL Example:

```sql
SELECT ST_StraightSkeleton(
  ST_GeomFromWKT('POLYGON ((45 0, 55 0, 55 40, 70 40, 70 50, 30 50, 30 40, 45 40, 45 0))')
)
```

Output:

```
MULTILINESTRING ((50 5, 50 45), (50 45, 35 45), (50 45, 65 45), (35 45, 30 45), (35 45, 40 40), (65 45, 70 45), (65 45, 60 40), (50 5, 45 5), (50 5, 55 5))
```

![ST_StraightSkeleton](../../../image/ST_StraightSkeleton/ST_StraightSkeleton.svg)

SQL Example (Simple Square):

```sql
SELECT ST_StraightSkeleton(
  ST_GeomFromWKT('POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))')
)
```

Output:

```
MULTILINESTRING ((5 5, 0 5), (5 5, 5 0), (5 5, 10 5), (5 5, 5 10))
```
