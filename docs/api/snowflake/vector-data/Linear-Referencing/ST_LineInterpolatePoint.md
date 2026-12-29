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

# ST_LineInterpolatePoint

Introduction: Returns a point interpolated along a line. The first argument is a `LINESTRING` or `MULTILINESTRING`. The second is a fraction of the total length between 0 and 1. Empty members contribute no length. An entirely empty line returns `POINT EMPTY`.

![ST_LineInterpolatePoint](../../../../image/ST_LineInterpolatePoint/ST_LineInterpolatePoint.svg "ST_LineInterpolatePoint")

Format: `ST_LineInterpolatePoint (geom: geometry, fraction: Double)`

Return type: `Geometry`

SQL example:

```sql
SELECT ST_LineInterpolatePoint(ST_GeomFromWKT('LINESTRING(25 50, 100 125, 150 190)'), 0.2) as Interpolated
```

Output:

```
+-----------------------------------------+
|Interpolated                             |
+-----------------------------------------+
|POINT (51.5974135047432 76.5974135047432)|
+-----------------------------------------+
```
