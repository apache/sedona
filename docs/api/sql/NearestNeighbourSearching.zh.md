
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

Sedona 通过提供地理空间 k 近邻（kNN）连接方法来支持对地理空间数据进行最近邻搜索。该方法基于地理临近性识别给定空间点或区域的 k 个最近邻，通常使用空间坐标以及合适的距离度量（如欧氏距离或大圆距离）。

## ST_KNN

简介：用于在空间数据集中查找一个点或区域的 k 个最近邻的连接操作。

格式：

`ST_KNN(R: Table, S: Table, k: Integer)`

`ST_KNN(R: Table, S: Table, k: Integer, include_tie_breakers: Boolean)`

其中 R 是查询侧表，S 是对象侧表，K 是邻居数量。include_tie_breakers 是一个布尔值，决定是否返回并列的结果，详见[并列](#ties)。

邻居按平面距离排序，单位与坐标的单位相同。这适用于投影坐标参考系中的数据。

如果要按球面上以米为单位的距离排序，请使用 Geography 类型。经纬度数据应当用这种方式连接。详见 [Geography 上的 ST_KNN](#st_knn-on-geography)，其中也给出了[经纬度 geometry 列](#st_knn-geometry-as-geography)的示例。

!!!warning
    在 `v2.0.0` 之前，`ST_KNN` 的第四个参数是 `use_spheroid`。该参数已被移除，现在第四个参数是 `include_tie_breakers`。仍然为 `use_spheroid` 传入 `true` 或 `false` 的查询不会报错，但含义已经不同。详见 [迁移到 Sedona 2.0](../../setup/migration-2.0.md#st_knn-use_spheroid)。

查询侧表包含用于在对象侧表中查找 k 近邻的几何对象。

两个几何对象之间的距离就是 [ST_Distance](Measurement-Functions/ST_Distance.md) 返回的距离。对于线和面，它是两者之间的最短距离；两者相交时为零。

**关于内连接的说明：**

- `ST_KNN` 连接仅支持 left inner join。
- 它只返回那些至少存在一个在 k 近邻范围内的匹配邻居的对。
- 如果某个查询点没有有效邻居（例如 k 设得太大），它会被从结果中排除。

### 并列 { #ties }

可能有多个对象与查询几何对象的距离恰好等于它到第 k 个最近邻的距离。默认情况下，连接返回 `k` 个邻居，不包含其余并列的对象。当 `include_tie_breakers` 为 `true` 时，结果包含所有并列的对象，因此一个查询几何对象的邻居可能多于 `k` 个。当它为 `false` 时，结果最多包含 `k` 个邻居。

两个对象并列，是指按照用于对邻居排序的距离，它们到查询几何对象的距离相等：geometry 使用平面距离，geography 使用球面距离。几何相同的不同行是不同的对象，结果会包含其中的每一行。

SQL 示例：

```sql
SELECT *
FROM queries JOIN objects
ON ST_KNN(queries.geom, objects.geom, 3, true)
```

`include_tie_breakers` 必须是常量 `true` 或 `false`。该参数自 `v2.0.0` 起可用。

调用 `ST_KNN` 时如果没有给出 `include_tie_breakers`，则由下面的 sedona 配置决定。该配置在未设置时为 `false`：

```
spark.sedona.join.knn.includeTieBreakers=true
```

### Geography 上的 ST_KNN { #st_knn-on-geography }

格式：

`ST_KNN(R: Geography, S: Geography, k: Integer)`

`ST_KNN(R: Geography, S: Geography, k: Integer, include_tie_breakers: Boolean)`

起始版本：`v2.0.0`

`ST_KNN` 也接受 [Geography](geography/Geography-Functions.md) 列。与上文相同，R 是查询侧，S 是对象侧。每一条查询行会与距离它最近的 `k` 条对象行连接。

邻居按 [ST_Distance](geography/Geography-Functions/ST_Distance.md) 对两个 geography 返回的距离排序，即两者在球面上的最短距离，单位为米。由此带来两点不同：

- 线和面不会被替换为质心。到一个面的距离是到该面上最近点的距离；当查询对象位于面内时，距离为零。
- 跨越反子午线（±180° 经线）以及极点附近的邻居都能被正确找到。

两个参数都必须是 geography。经纬度 geometry 列不需要另存一份：在连接条件中用 [ST_GeomToGeography](geography/Geography-Constructors/ST_GeomToGeography.md) 转换即可，见[经纬度 geometry 列](#st_knn-geometry-as-geography)。把 geography 与 geometry 连接时也用同样的转换。

Geography 上的 `ST_KNN` 连接以广播连接的方式执行，因此其中一侧必须能放入内存。两侧都可以被广播。请给较小的一侧加上广播提示，或者把 `sedona.join.autoBroadcastJoinThreshold` 设置得足够大，让 Sedona 自动广播它。如果两侧都没有被广播，查询规划会报错。仅支持内连接。

本页的其他规则同样适用于 geography：NULL 和空的 geography 会被跳过；只有当 `include_tie_breakers` 为 `true`，或者没有给出该参数且 `spark.sedona.join.knn.includeTieBreakers` 为 `true` 时，才返回[并列](#ties)的结果；`ON` 中经优化后仍保留在连接条件里的其他谓词作用于 `ST_KNN` 已选出的邻居。

SQL 示例：

```sql
SELECT /*+ BROADCAST(a) */
    s.name AS station,
    a.name AS airport,
    ROUND(ST_Distance(s.geog, a.geog) / 1000) AS km
FROM stations AS s
JOIN airports AS a
ON ST_KNN(s.geog, a.geog, 1)
ORDER BY station
```

使用下面两张表：

```
stations                              airports
name          geog                    name    geog
Suva          POINT (178.44 -18.14)   Apia    POINT (-171.76 -13.83)
Longyearbyen  POINT (15.63 78.22)     Noumea  POINT (166.46 -22.27)
                                      Alert   POINT (-62.35 82.50)
                                      Tromso  POINT (18.96 69.65)
```

输出：

```
+------------+-------+------+
|station     |airport|km    |
+------------+-------+------+
|Longyearbyen|Tromso |958.0 |
|Suva        |Apia   |1152.0|
+------------+-------+------+
```

Apia 与 Suva 分别位于反子午线的两侧。按经纬度的度数看，它比 Noumea 远得多；但在球面上，它才是两者中较近的一个。

#### 经纬度 geometry 列 { #st_knn-geometry-as-geography }

如果两张表存放的是经纬度 geometry，请在连接条件中把两侧都转换为 geography。

SQL 示例：

```sql
SELECT /*+ BROADCAST(a) */
    s.name AS station,
    a.name AS airport
FROM stations AS s
JOIN airports AS a
ON ST_KNN(
    ST_GeomToGeography(ST_SetSRID(s.geom, 4326)),
    ST_GeomToGeography(ST_SetSRID(a.geom, 4326)),
    1)
ORDER BY station
```

仍使用上例中的 stations 和 airports，只是它们以 geometry 的形式存放在 `geom` 列中：

输出：

```
+------------+-------+
|station     |airport|
+------------+-------+
|Longyearbyen|Tromso |
|Suva        |Apia   |
+------------+-------+
```

对同样的两列使用 `ST_KNN(s.geom, a.geom, 1)` 时，机场按平面距离排序，Suva 得到的是 Noumea：作为平面坐标，经度 178.44 与 -171.76 相差 350 度。

该示例假定 `geom` 的坐标是 WGS84 经纬度。`ST_GeomToGeography` 得到的 geography 沿用 geometry 的 SRID。在 Spark 4.2 及以上版本中，geography 必须带有地理坐标参考系的 SRID，因此对没有 SRID 的 geometry 进行转换会失败。[ST_SetSRID](Spatial-Reference-System/ST_SetSRID.md) 只设置 SRID，不改变坐标。如果 geometry 的 SRID 已经是 4326，可以省略它。

其他坐标参考系中的 geometry 必须先用 [ST_Transform](Spatial-Reference-System/ST_Transform.md) 转换到 WGS84，例如 `ST_GeomToGeography(ST_Transform(geom, 'EPSG:4806', 'EPSG:4326'))`。其他以经纬度表示的坐标参考系同样如此，因为它们的基准面或本初子午线可能不同：EPSG:4806 的经度从罗马起算，罗马位于格林尼治以东 12.45 度。

### 谓词下推注意事项：

在 ST_KNN 之后对结果 DataFrame 施加的过滤条件，部分可能会被下推到 kNN 连接的对象侧。这意味着这些过滤会在 kNN 连接执行之前应用到对象侧的读取阶段。如果你希望过滤在 kNN 连接之后再生效，请先将 kNN 连接的结果物化，然后再应用过滤条件。

例如，可以使用以下方式：

Scala 示例：

```
val knnResult = knnJoinDF.cache()
val filteredResult = knnResult.filter(condition)
```

SQL 示例：

```
CREATE OR REPLACE TEMP VIEW knnResult AS
SELECT * FROM (
  -- Your KNN join SQL here
) AS knnView;
CACHE TABLE knnResult;
SELECT * FROM knnResult WHERE condition;
```

### 优化屏障

使用 `barrier` 函数可以阻止谓词下推，并在复杂的空间连接中控制谓词的求值顺序。该函数通过在运行时对布尔表达式求值来创建一个优化屏障。

`barrier` 函数接收一个作为字符串的布尔表达式，之后是若干对变量名及其取值，这些取值会在该表达式中被替换：

```sql
barrier(expression, var_name1, var_value1, var_name2, var_value2, ...)
```

过滤条件相对于 KNN 连接的放置位置会改变查询的语义：

- **在 KNN 之前过滤**：先对数据进行过滤，再在过滤后的子集上查找 K 个最近邻。回答的是“评分高的餐厅中，最近的 K 家是哪几家？”
- **在 KNN 之后过滤**：先在全部数据中查找 K 个最近邻，再对结果进行过滤。回答的是“最近的 K 家餐厅中，哪几家是高评分的？”

### 示例

查找距离每家豪华酒店最近的 3 家高评分餐厅，并确保 KNN 连接先完成，再进行过滤。

```sql
SELECT
    h.name AS hotel,
    r.name AS restaurant,
    r.rating
FROM hotels AS h
INNER JOIN restaurants AS r
ON ST_KNN(h.geometry, r.geometry, 3)
WHERE barrier('rating > 4.0 AND stars >= 4',
              'rating', r.rating,
              'stars', h.stars)
```

借助 barrier 函数，这条查询会先为每家酒店找到 3 家最近的餐厅（不考虑评分），随后再过滤，仅保留餐厅评分大于 4.0 且酒店星级不低于 4 的配对。如果不使用 barrier，优化器可能会将过滤下推，将查询改写为先过滤出高评分餐厅与豪华酒店，再在这些过滤后的子集中找最近的 3 个。

### 在 ST_KNN 连接中处理 SQL 定义的表：

在 Sedona 中，如果使用硬编码的 SQL select 语句创建 DataFrame，并随后在 `ST_KNN` 连接中使用它们，Sedona 可能会以绕过 kNN 连接逻辑的方式来优化查询。具体地说，如果你像下面这样用硬编码 SQL 创建 DataFrame：

```scala
val df1 = sedona.sql("SELECT ST_Point(0.0, 0.0) as geom1")
val df2 = sedona.sql("SELECT ST_Point(0.0, 0.0) as geom2")

val df = df1.join(df2, expr("ST_KNN(geom1, geom2, 1)"))
```

Sedona 可能会把这次连接优化为类似下面的形式：

```sql
SELECT ST_KNN(ST_Point(0.0, 0.0), ST_Point(0.0, 0.0), 1)
```

结果是，ST_KNN 函数被当作用户自定义函数（UDF）处理，而非一个连接操作，从而阻止 Sedona 走 kNN 连接的执行路径。与典型的 UDF 不同，ST_KNN 函数会跨 DataFrame 作用在多行上，而不是仅作用在单行上。当出现这种情况时，查询会以 UnsupportedOperationException 失败，提示不支持该 KNN 谓词。

解决方法：

为防止 Spark 的优化绕过 kNN 连接逻辑，必须先将由硬编码 SQL select 创建的 DataFrame 物化，再执行连接。可以通过缓存 DataFrame 告诉 Spark 不要进行这种不希望的优化：

```scala
val df1 = sedona.sql("SELECT ST_Point(0.0, 0.0) as geom1").cache()
val df2 = sedona.sql("SELECT ST_Point(0.0, 0.0) as geom2").cache()

val df = df1.join(df2, expr("ST_KNN(geom1, geom2, 1)"))
```

通过 `.cache()` 物化 DataFrame 后，Spark 逻辑计划中会走正确的 kNN 连接路径，避免将 ST_KNN 当成普通 UDF 处理的优化。

### SQL 示例

假设我们有两张表 `QUERIES` 与 `OBJECTS`，数据如下：

QUERIES 表：

```
ID  GEOMETRY            NAME
1   POINT(1 1)	        station1
2   POINT(10 10)	    station2
3   POINT(-0.5 -0.5)	station3
```

OBJECTS 表：

```
ID  GEOMETRY            NAME
1	POINT(11 5)         bank1
2	POINT(12 1)         bank2
3	POINT(-1 -1)        bank3
4	POINT(-3 5)         bank4
5	POINT(9 8)          bank5
6	POINT(4 3)          bank6
7	POINT(-4 -5)        bank7
8	POINT(4 -2)         bank8
9	POINT(-3 1)         bank9
10	POINT(-7 3)         bank10
11	POINT(11 5)         bank11
12	POINT(12 1)         bank12
13	POINT(-1 -1)        bank13
14	POINT(-3 5)         bank14
15	POINT(9 8)          bank15
16	POINT(4 3)          bank16
17	POINT(-4 -5)        bank17
18	POINT(4 -2)         bank18
19	POINT(-3 1)         bank19
20	POINT(-7 3)         bank20
```

```sql
SELECT
    QUERIES.ID AS QUERY_ID,
    QUERIES.GEOMETRY AS QUERIES_GEOM,
    OBJECTS.GEOMETRY AS OBJECTS_GEOM
FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOMETRY, OBJECTS.GEOMETRY, 4)
```

输出：

```
+--------+-----------------+-------------+
|QUERY_ID|QUERIES_GEOM     |OBJECTS_GEOM |
+--------+-----------------+-------------+
|3       |POINT (-0.5 -0.5)|POINT (-1 -1)|
|3       |POINT (-0.5 -0.5)|POINT (-1 -1)|
|3       |POINT (-0.5 -0.5)|POINT (-3 1) |
|3       |POINT (-0.5 -0.5)|POINT (-3 1) |
|1       |POINT (1 1)      |POINT (-1 -1)|
|1       |POINT (1 1)      |POINT (-1 -1)|
|1       |POINT (1 1)      |POINT (4 3)  |
|1       |POINT (1 1)      |POINT (4 3)  |
|2       |POINT (10 10)    |POINT (9 8)  |
|2       |POINT (10 10)    |POINT (9 8)  |
|2       |POINT (10 10)    |POINT (11 5) |
|2       |POINT (10 10)    |POINT (11 5) |
+--------+-----------------+-------------+
```
