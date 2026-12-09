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
from typing import Any, Dict

from pyspark.sql import DataFrame

try:
    from pyspark.sql.utils import is_remote
except ImportError:
    # pyspark.sql.connect requires pandas and pyarrow, which are not Sedona
    # dependencies; fall back to the non-Connect path when they are absent.
    def is_remote():
        return False


HINT_NAME = "sedona_stats"
PROBE_COLUMN = "sedona_stats_probe"

_SERVER_ERROR = (
    "Sedona statistics on Spark Connect need the Spark Connect server to run the Sedona jar of this "
    "release with spark.sql.extensions=org.apache.sedona.sql.SedonaSqlExtensions and "
    "spark.sql.optimizer.disableHints=false. The server ignored the sedona_stats hint."
)


def encode_payload(function: str, args: Dict[str, Any]) -> str:
    """Encodes a call as the hexadecimal UTF-8 bytes of a JSON object.

    Spark 3.5 Connect reads a string hint parameter as a column name and splits it at dots, so the
    payload only holds hexadecimal digits.
    """
    return json.dumps({"function": function, "args": args}).encode("utf-8").hex()


def check_server(spark) -> None:
    """Raises an error unless the server resolves the ``sedona_stats`` hint.

    A server without Sedona's SQL extensions ignores the hint, which would return the input unchanged.
    """
    probe = spark.range(0).hint(HINT_NAME, encode_payload("probe", {}))
    if probe.columns != [PROBE_COLUMN]:
        raise RuntimeError(_SERVER_ERROR)


def call_stats(dataframe: DataFrame, function: str, args: Dict[str, Any]) -> DataFrame:
    """Calls a stats function on the rows of ``dataframe`` on a Spark Connect server."""
    check_server(dataframe.sparkSession)
    return dataframe.hint(HINT_NAME, encode_payload(function, args))
