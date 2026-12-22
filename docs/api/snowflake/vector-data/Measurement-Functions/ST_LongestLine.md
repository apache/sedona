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

# ST_LongestLine

Introduction: Returns the LineString geometry representing the maximum distance between any two points from the input geometries. If either geometry is empty, the function returns null.

![ST_LongestLine](../../../../image/ST_LongestLine/ST_LongestLine.svg "ST_LongestLine")

Format: `ST_LongestLine(geom1: Geometry, geom2: Geometry)`

Return type: `Geometry`

!!!warning
    The inputs must have the same SRID. Different SRIDs raise an error, also when one of them has no SRID (SRID 0). Sedona 2.0.0 and earlier accepted them. Give the inputs the same SRID first, with `ST_SetSRID` or `ST_Transform`.

SQL Example:

```sql
SELECT ST_LongestLine(
        ST_GeomFromText("POLYGON ((30 10, 40 40, 20 40, 10 20, 30 10))"),
        ST_GeomFromText("POLYGON ((10 20, 30 30, 40 20, 30 10, 10 20))")
)
```

Output:

```
LINESTRING (40 40, 10 20)
```

Output:

```
+------------------------------------------------------------------------------------------------+
|Substring                                                                                       |
+------------------------------------------------------------------------------------------------+
|LINESTRING (69.28469348539744 94.28469348539744, 100 125, 111.70035626068274 140.21046313888758)|
+------------------------------------------------------------------------------------------------+
```
