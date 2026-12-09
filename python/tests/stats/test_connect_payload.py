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

import json

import pytest

from sedona.spark.stats._connect import (
    HINT_NAME,
    PROBE_COLUMN,
    check_server,
    encode_payload,
)


class _FakeFrame:
    def __init__(self, columns):
        self.columns = columns
        self.hints = []

    def hint(self, name, *parameters):
        self.hints.append((name, parameters))
        return self


class _FakeSession:
    """Answers the probe the way a server that resolves or drops the hint does."""

    def __init__(self, columns):
        self.frame = _FakeFrame(columns)

    def range(self, n):
        assert n == 0
        return self.frame


def test_encode_payload_is_lowercase_hex_json():
    args = {"geometry": "a.b`c", "minPts": 2, "geometry2": None}
    payload = encode_payload("dbscan", args)
    assert set(payload) <= set("0123456789abcdef")
    assert json.loads(bytes.fromhex(payload).decode("utf-8")) == {
        "function": "dbscan",
        "args": args,
    }


def test_check_server_raises_when_hint_ignored():
    session = _FakeSession(["id"])
    with pytest.raises(RuntimeError, match="The server ignored the sedona_stats hint"):
        check_server(session)
    assert session.frame.hints == [(HINT_NAME, (encode_payload("probe", {}),))]


def test_check_server_accepts_probe_column():
    check_server(_FakeSession([PROBE_COLUMN]))
