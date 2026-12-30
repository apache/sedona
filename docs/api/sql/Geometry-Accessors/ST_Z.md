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

# ST_Z

Returns the Z coordinate of a point. Returns `NULL` for a null or empty input, a geometry
other than a point, or a point without Z. An explicitly stored `NaN` remains `NaN`.

![ST_Z](../../../image/ST_Z/ST_Z.svg "ST_Z")

Format: `ST_Z(pointA: Point)`

Return type: `Double`

Since: `v1.2.0`

SQL Example

```sql
SELECT ST_Z(ST_POINT(0.0 25.0 11.0))
```

Output:

```
11.0
```
