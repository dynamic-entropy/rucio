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

# Wait until the server and rta admin init are up, then create the catalogue.

set -euo pipefail

cd "$(dirname "$0")"
unset COMPOSE_FILE

echo "Waiting for the Rucio server"
ready=0
for _ in $(seq 1 60); do
    if docker compose exec -T rucio curl -ksf -o /dev/null https://localhost/ping; then
        ready=1
        break
    fi
    sleep 5
done
if [ "$ready" -ne 1 ]; then
    echo "Rucio did not answer https://localhost/ping. Check: docker compose logs rucio" >&2
    exit 1
fi

echo "Waiting for rta admin init"
ready=0
for _ in $(seq 1 60); do
    cid=$(docker compose ps -aq rta-init | head -n 1 || true)
    if [ -n "$cid" ]; then
        status=$(docker inspect -f '{{.State.Status}}' "$cid")
        code=$(docker inspect -f '{{.State.ExitCode}}' "$cid")
        if [ "$status" = "exited" ] && [ "$code" = "0" ]; then
            ready=1
            break
        fi
        if [ "$status" = "exited" ] && [ "$code" != "0" ]; then
            echo "rta-init exited ${code}. Logs:" >&2
            docker compose logs rta-init >&2
            exit 1
        fi
    fi
    sleep 5
done
if [ "$ready" -ne 1 ]; then
    echo "rta-init did not finish. Check: docker compose logs rta-init" >&2
    exit 1
fi

echo "Waiting for the token issuer"
ready=0
for _ in $(seq 1 60); do
    if docker compose exec -T rucio curl -ksf -o /dev/null https://indigoiam/.well-known/openid-configuration; then
        ready=1
        break
    fi
    sleep 5
done
if [ "$ready" -ne 1 ]; then
    echo "indigoiam did not publish its discovery document. Check: docker compose logs indigoiam-login-service" >&2
    exit 1
fi

docker compose exec -T rucio python3 /rucio_source/etc/docker/demo-rta/bootstrap.py
