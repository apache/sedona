# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Generate the POI fixtures without external data.

Run with pyshp 3.1.6. Only regeneration requires pyshp. Tests read the checked-in
files. The smaller documentation layer uses the first 32 points of the test grid.
"""

import csv
from pathlib import Path

import shapefile

TEST = Path(__file__).resolve().parent
RESOURCES = TEST / "resources"
DOCS = TEST.parents[3] / "docs" / "usecases" / "data"
WGS84 = (
    'GEOGCS["GCS_WGS_1984",DATUM["D_WGS_1984",SPHEROID["WGS_1984",'
    '6378137,298.257223563]],PRIMEM["Greenwich",0],UNIT["Degree",'
    "0.017453292519943295]]"
)


def points():
    # Keep the previous row count and the PointRDD deduplication expectation.
    unique, repeats = 12_796, 77
    categories = ("park", "school", "cafe", "library")
    for i in range(unique + repeats):
        # Repeated locations still have distinct IDs, so deduplication must use geometry.
        n = i % unique
        y, x = divmod(n, 8)
        kind = n % len(categories)
        name = f"Site {n + 1}"
        if n == 2:
            name = "Café Central"
        elif n == 200:
            name = "Garden\nPavilion"
        elif n % 7 == 6:
            name = ""
        yield (
            f"P{i + 1:09d}",
            1001 + kind,
            categories[kind],
            name,
            15 + x * 0.002,
            52 + y * 0.002,
        )


def write_layer(directory, rows):
    directory.mkdir(exist_ok=True)
    path = directory / "synthetic_pois"
    with shapefile.Writer(str(path), shapeType=shapefile.POINT) as layer:
        layer.field("poi_id", "C", 10)
        layer.field("code", "N", 4)
        layer.field("fclass", "C", 12)
        layer.field("name", "C", 40)
        for poi_id, code, category, name, x, y in rows:
            layer.point(x, y)
            layer.record(poi_id, code, category, name)
    # Fix the DBF last-update date so reruns are byte-for-byte reproducible.
    with path.with_suffix(".dbf").open("r+b") as dbf:
        dbf.seek(1)
        dbf.write(bytes((2000 - 1900, 1, 1)))
    path.with_suffix(".cpg").write_bytes(b"UTF-8\n")
    path.with_suffix(".prj").write_bytes(WGS84.encode("ascii") + b"\n")


if __name__ == "__main__":
    rows = list(points())
    write_layer(RESOURCES / "shapefiles" / "synthetic_pois", rows)
    write_layer(DOCS, rows[:32])
    with (RESOURCES / "points.csv").open("w", encoding="utf-8", newline="") as out:
        writer = csv.writer(out, delimiter="\t", lineterminator="\n")
        for poi_id, code, category, name, x, y in rows:
            # PointRDD reads one WKT record per line. Only the DBF can contain newlines.
            writer.writerow(
                (
                    poi_id,
                    code,
                    category,
                    name.replace("\n", " "),
                    f"POINT ({x:.3f} {y:.3f})",
                )
            )
