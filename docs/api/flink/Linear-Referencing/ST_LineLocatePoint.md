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

# ST_LineLocatePoint

Introduction: Returns a double between 0 and 1, representing the location of the closest point on the LineString as a fraction of its total length.
The first argument must be a LINESTRING, and the second argument is a POINT geometry.

![ST_LineLocatePoint](../../../image/ST_LineLocatePoint/ST_LineLocatePoint.svg "ST_LineLocatePoint")

Format: `ST_LineLocatePoint(linestring: Geometry, point: Geometry)`

Return type: `Double`

Since: `v1.5.1`

!!!warning
    The inputs must have the same SRID. Different SRIDs raise an error, also when one of them has no SRID (SRID 0). Sedona 2.0.0 and earlier accepted them. Give the inputs the same SRID first, with `ST_SetSRID` or `ST_Transform`.

SQL Example:

```sql
SELECT ST_LineLocatePoint(ST_GeomFromWKT('LINESTRING(0 0, 1 1, 2 2)'), ST_GeomFromWKT('POINT(0 2)'))
```

Output:

```
0.5
```
