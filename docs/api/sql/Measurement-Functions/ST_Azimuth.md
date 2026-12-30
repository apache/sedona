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

# ST_Azimuth

Introduction: Returns Azimuth for two given points in radians. Returns null if the two points are identical or if either input is empty.

![ST_Azimuth](../../../image/ST_Azimuth/ST_Azimuth.svg "ST_Azimuth")

Format: `ST_Azimuth(pointA: Point, pointB: Point)`

Return type: `Double`

Since: `v1.0.0`

SQL Example

```sql
SELECT ST_Azimuth(ST_POINT(0.0, 25.0), ST_POINT(0.0, 0.0))
```

Output:

```
3.141592653589793
```
