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

## 地图代数（Map Algebra）

地图代数是一种使用数学表达式来执行栅格计算的方法。表达式可以是简单的算术运算，也可以是多种运算的复杂组合。该表达式可以作用在单个栅格波段，也可以作用在多个栅格波段上。表达式的结果是一个新的栅格。

在 Sedona 中，地图代数通过[栅格 UDF](Raster-UDF.md) 来编写：它是一个 Python 函数，以 NumPy 数组的形式接收栅格的像素，并返回一个位于同一网格上的新栅格。UDF 可以接收一个或多个栅格，像素数据可以直接交给 NumPy、SciPy、scikit-learn 与 rasterio 处理。

!!!note
    基于脚本的 `RS_MapAlgebra` 函数已被移除。如何将脚本改写为栅格 UDF，请参阅
    [迁移指南](../../setup/migration-2.0.md#rs_mapalgebra-removed)。

!!!tip
    要在 Jupyter notebook 中直观地查看地图代数运算的结果，可以使用 `SedonaUtils.display_image(df)`。它会自动识别栅格列并以图像形式渲染。详情请参阅 [Raster Output 文档](Raster-Functions.md#raster-output)。

本页的示例使用以下导入：

```python
import numpy as np
from pyspark.sql.functions import col, udf

from sedona.spark.sql.types import RasterType
```

### NDVI

归一化植被指数（NDVI, Normalized Difference Vegetation Index）是一种简单的图形化指标，可用于分析遥感测量数据（通常但并非必然来自太空平台），评估目标区域是否含有活的绿色植被。NDVI 已成为判断给定区域是否含有活绿色植被的事实标准。NDVI 的计算公式如下：

```
NDVI = (NIR - Red) / (NIR + Red)
```

其中 NIR 表示近红外波段，Red 表示红光波段。

假设我们有若干个 4 波段的栅格，分别对应红、绿、蓝、近红外四个波段。我们希望为每个栅格计算 NDVI。可以使用栅格 UDF 来实现：

```python
@udf(returnType=RasterType())
def ndvi(raster):
    a = raster.as_numpy().astype(np.float64)  # (波段, 高, 宽)
    red, nir = a[0], a[3]
    return raster.with_bands((nir - red) / (nir + red), nodata=float("nan"))


df.select(ndvi(col("rast")).alias("ndvi"))
```

`as_numpy()` 以形状为 (波段, 高, 宽) 的数组返回栅格的像素，因此 `a[0]` 与 `a[3]` 分别是红光波段和近红外波段。NumPy 会一次性对所有像素计算该表达式。`with_bands()` 把新的像素值放到输入栅格的网格上，`nodata=float("nan")` 表示结果没有 NODATA 值。如果不传 `nodata=`，结果会继承输入栅格中相同位置波段的 NODATA 值，在这里就是红光波段的 NODATA 值。

该 UDF 的结果是一个单波段栅格。由于数组的类型是 `float64`，该波段的类型为 double。

### AWEI

自动水体提取指数（AWEI, Automated Water Extraction Index）是一种光谱指数，可用于从遥感影像中提取水体。AWEI 的计算公式如下：

```
AWEI = 4 * (Green - SWIR2) - (0.25 * NIR + 2.75 * SWIR1)
```

AWEI 可以用同样的方式实现：

```python
# 假设栅格包含全部 13 个 Sentinel-2 波段
@udf(returnType=RasterType())
def awei(raster):
    a = raster.as_numpy().astype(np.float64)
    green, nir, swir2, swir1 = a[2], a[7], a[11], a[12]
    index = 4 * (green - swir2) - (0.25 * nir + 2.75 * swir1)
    return raster.with_bands(index, nodata=float("nan"))


df.select(awei(col("rast")).alias("awei"))
```

### 多个栅格与 NODATA

UDF 可以接收多个栅格列，例如用一个场景减去另一个场景，参见[双栅格](Raster-UDF.md#two-rasters)。上面的示例读取的是原始像素值，返回的栅格没有 NODATA 值。如果栅格带有 NODATA，请用 `as_numpy_masked()` 读取，并用 `with_bands(..., nodata=)` 声明结果的 NODATA 值，该节给出了具体写法。

### 基于数组的函数

!!!warning
    [Map Algebra Operators](Raster-Functions.md#map-algebra-operators) 中基于波段数组的地图代数函数（如 `RS_Add` 和 `RS_NormalizedDifference`）自 `v2.0.0` 起弃用，并将在未来版本中移除。请改用[栅格 UDF](Raster-UDF.md)。
    Sedona 仍支持 `RS_BandAsArray` 和 `RS_AddBandFromArray` 这两个转换函数。

要保留原有的 SQL 返回类型，请在定义 UDF 时为 `RS_Mean` 指定 `DOUBLE`，为 `RS_CountValue` 指定 `INT`，为 `RS_Mode` 和 `RS_FetchRegion` 指定 `ARRAY<DOUBLE>`。
数组结果应以一维浮点数列表返回。只有在输出栅格沿用原网格时，才使用 `with_bands()`。

也可以使用基于数组的地图代数函数实现相同的 NDVI 计算：

```sql
SELECT RS_Divide(
        RS_Subtract(RS_BandAsArray(rast, 1), RS_BandAsArray(rast, 4)),
        RS_Add(RS_BandAsArray(rast, 1), RS_BandAsArray(rast, 4))) as ndvi FROM raster_table
```

`RS_BandAsArray` 函数会将输入栅格中指定的波段提取为一个 double 数组，而 `RS_Add`、`RS_Subtract` 与 `RS_Divide` 函数则在数组上执行算术运算。使用基于数组的地图代数函数的代码相对更冗长。不过，还有一个 `RS_NormalizedDifference` 函数可以更简洁地计算 NDVI：

```sql
SELECT RS_NormalizedDifference(RS_BandAsArray(rast, 1), RS_BandAsArray(rast, 4)) as ndvi FROM raster_table
```

以上两个 NDVI 查询都返回 double 数组。可以使用 `RS_AddBandFromArray` 将该数组作为新的波段添加到栅格中。

也可以使用基于数组的地图代数函数实现同样的 AWEI 计算，代码看起来更冗长：

```sql
SELECT RS_Subtract(
    RS_Add(RS_MultiplyFactor(band_nir, 0.25), RS_MultiplyFactor(band_swir1, 2.75)),
    RS_MultiplyFactor(RS_Subtract(band_swir2, band_green), 4)) as awei
FROM (
SELECT RS_BandAsArray(rast, 3) AS band_green,
       RS_BandAsArray(rast, 12) AS band_swir2,
       RS_BandAsArray(rast, 13) AS band_swir1,
       RS_BandAsArray(rast, 8) AS band_nir
FROM raster_table) t
```

### 延伸阅读

* [栅格 UDF](Raster-UDF.md) —— 读取像素、NODATA、双栅格 UDF、rasterio 以及各项限制
* [Raster operators](Raster-Functions.md#raster-operators)
