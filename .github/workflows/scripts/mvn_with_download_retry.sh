#!/usr/bin/env bash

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

# Runs Maven with the given arguments, and runs it again when it failed
# because the download of an artifact broke off. A repository can end a
# download early (repo.osgeo.org does at times, with "Premature end of
# Content-Length delimited message body"). Maven does not retry such a
# download, but the next run of Maven downloads the artifact again.
# Any other failure ends the script with the exit code of Maven.

set -u -o pipefail

attempts=3
log=$(mktemp)
trap 'rm -f "${log}"' EXIT

for ((attempt = 1; attempt <= attempts; attempt++)); do
  mvn "$@" 2>&1 | tee "${log}"
  status=${PIPESTATUS[0]}
  if [[ ${status} -eq 0 ]]; then
    exit 0
  fi
  if [[ ${attempt} -eq ${attempts} ]] || ! grep -q -E '\[ERROR\].*Could not transfer artifact' "${log}"; then
    exit "${status}"
  fi
  echo "Maven could not download an artifact. Running it again (attempt $((attempt + 1)) of ${attempts})."
done
