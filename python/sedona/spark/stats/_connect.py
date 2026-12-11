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

"""Calls of the stats functions on Spark Connect.

A Spark Connect client cannot call the JVM. The stats functions send their arguments to the server in a
``sedona_stats`` hint instead. Sedona's SQL extensions on the server turn the hint into a plan that runs the
same Scala function as on Spark Classic.
"""

import json
import sys
import uuid
from typing import Any, Dict, Optional

from pyspark.sql import DataFrame

HINT_NAME = "sedona_stats"
PROBE_COLUMN = "sedona_stats_probe"
# Start of the name of the marker column of a call, see call_stats.
MARKER_PREFIX = "sedona_stats_hint_resolved"

_SERVER_ERROR = (
    "Sedona statistics on Spark Connect need the Spark Connect server to run the Sedona jar of this "
    "release with spark.sql.extensions=org.apache.sedona.sql.SedonaSqlExtensions and "
    "spark.sql.optimizer.disableHints=false. The server ignored the sedona_stats hint."
)


def is_connect(dataframe: DataFrame) -> bool:
    """Whether ``dataframe`` belongs to a Spark Connect session.

    A process that is not in Spark Connect mode can still create a Spark Connect session, so this looks at the
    DataFrame rather than at the mode of the process. A Spark Connect DataFrame exists only once its module is
    imported, so the check imports nothing.
    """
    module = sys.modules.get("pyspark.sql.connect.dataframe")
    return module is not None and isinstance(dataframe, module.DataFrame)


def encode_payload(
    function: str, args: Dict[str, Any], marker: Optional[str] = None
) -> str:
    """Encodes a call, and the name of its marker column if given, as hexadecimal UTF-8 JSON bytes.

    Spark 3.5 Connect reads a string hint parameter as a column name and splits it at dots, so the
    payload only holds hexadecimal digits.
    """
    call = {"function": function, "args": args}
    if marker is not None:
        call["marker"] = marker
    return json.dumps(call).encode("utf-8").hex()


def check_server(spark) -> None:
    """Raises an error unless the server resolves the ``sedona_stats`` hint.

    A server without Sedona's SQL extensions ignores the hint, which would return the input unchanged.
    """
    probe = spark.range(0).hint(HINT_NAME, encode_payload("probe", {}))
    if probe.columns != [PROBE_COLUMN]:
        raise RuntimeError(_SERVER_ERROR)


def call_stats(dataframe: DataFrame, function: str, args: Dict[str, Any]) -> DataFrame:
    """Calls a stats function on the rows of ``dataframe`` on a Spark Connect server.

    The server adds a marker column to the result of the call, which is true in every row. Keeping the rows where
    it is true and then dropping it makes the query fail if the server drops the hint, for example because
    ``spark.sql.optimizer.disableHints`` was set after the call, instead of returning the input. The drop also
    gives a DataFrame that asks the server for its schema, whereas a hinted DataFrame keeps the schema that its
    input cached.

    Each call names its marker column with a suffix of its own: the server analyzes a call on the result of
    another call in one pass, and there a filter on a shared name would find the marker column of the other call.
    """
    check_server(dataframe.sparkSession)
    marker = f"{MARKER_PREFIX}_{uuid.uuid4().hex}"
    return (
        dataframe.hint(HINT_NAME, encode_payload(function, args, marker))
        .filter(marker)
        .drop(marker)
    )
