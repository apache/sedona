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

# ST_Within

Introduction: Return true if A is fully contained by B. A GeometryCollection is treated as the union of its members.

![ST_Within returning true](../../../image/ST_Within/ST_Within_true.svg "ST_Within returning true")
![ST_Within returning false](../../../image/ST_Within/ST_Within_false.svg "ST_Within returning false")

Format: `ST_Within (A: Geometry, B: Geometry)`

Return type: `Boolean`

Since: `v1.0.0`

SQL Example

```sql
SELECT ST_Within(ST_GeomFromWKT('POLYGON((0 0,3 0,3 3,0 3,0 0))'), ST_GeomFromWKT('POLYGON((1 1,2 1,2 2,1 2,1 1))'))
```

Output:

```
false
```
