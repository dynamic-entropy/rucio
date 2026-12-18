#!/bin/bash
# Copyright European Organization for Nuclear Research (CERN) since 2012
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Create the dev schema, base VO, and root account on an empty database.
# A restarted stack keeps the volume and leaves the catalogue alone.
# RSEs, the demo account, and the scope are created by bootstrap.py.

set -euo pipefail

echo "Waiting for PostgreSQL"
ready=0
for _ in $(seq 1 30); do
    if python3 -c 'from rucio.db.sqla.session import get_engine; get_engine().connect().close()'; then
        ready=1
        break
    fi
    sleep 2
done
if [ "$ready" -ne 1 ]; then
    echo "PostgreSQL did not accept a connection" >&2
    exit 1
fi

code=0
python3 - <<'PY' || code=$?
import sys

from sqlalchemy import inspect

from rucio.db.sqla.session import get_engine

engine = get_engine()
ready = inspect(engine).has_table("accounts", schema="dev")
print("database already initialised" if ready else "database empty")
sys.exit(0 if ready else 10)
PY

if [ "$code" -eq 0 ]; then
    exit 0
fi
if [ "$code" -ne 10 ]; then
    exit "$code"
fi

echo "Building the Rucio schema"
exec python3 /rucio_source/tools/reset_database.py
