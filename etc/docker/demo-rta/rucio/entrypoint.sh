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

# Shared setup for the demo Rucio server, database init, and daemons.
# The branch tree is imported via PYTHONPATH so the published rucio-dev
# image picks up transfertool/rta.py. nats-py is not in that image; it is
# installed once into the shared /opt/rucio-extra volume.

set -euo pipefail

if [ -z "${RUCIO_HOME:-}" ]; then
    RUCIO_HOME=/opt/rucio
fi

mkdir -p "$RUCIO_HOME/etc" /var/log/rucio /opt/rucio-extra

if [ -f /tmp/usercert.pem ]; then
    cp /tmp/usercert.pem "$RUCIO_HOME/etc/usercert.pem"
fi
if [ -f /tmp/userkey.pem ]; then
    cp /tmp/userkey.pem "$RUCIO_HOME/etc/userkey.pem"
    chmod 0400 "$RUCIO_HOME/etc/userkey.pem"
fi

if [ ! -f /usr/bin/python ] && [ -f /usr/bin/python3 ]; then
    ln -sf /usr/bin/python3 /usr/bin/python
fi

if command -v update-ca-trust >/dev/null 2>&1; then
    update-ca-trust
fi

if ! pgrep -x memcached >/dev/null 2>&1; then
    memcached -u root -d -m 64 -p 11211
fi

export PYTHONPATH="/rucio_source/lib:/opt/rucio-extra${PYTHONPATH:+:$PYTHONPATH}"
export PATH="/rucio_source/bin:${PATH}"

# mod_wsgi does not always keep PYTHONPATH. A .pth line that starts with
# "import" runs at startup and puts this branch ahead of the image's rucio.
site_packages=$(python3 -c 'import site; print(site.getsitepackages()[0])')
printf '%s\n' 'import sys; sys.path.insert(0, "/opt/rucio-extra"); sys.path.insert(0, "/rucio_source/lib")' > "${site_packages}/rta_demo_path.pth"

if ! python3 -c "import nats" >/dev/null 2>&1; then
    echo "Installing nats-py into /opt/rucio-extra"
    flock /opt/rucio-extra/install.lock bash -c '
        python3 -c "import nats" >/dev/null 2>&1 && exit 0
        pip install --disable-pip-version-check --no-cache-dir --target /opt/rucio-extra "nats-py[nkeys]==2.17.0"
    '
    python3 -c "import nats"
fi

if [ -f "$RUCIO_HOME/etc/usercert.pem" ] && [ -f "$RUCIO_HOME/etc/userkey.pem" ]; then
    export X509_USER_CERT="$RUCIO_HOME/etc/usercert.pem"
    export X509_USER_KEY="$RUCIO_HOME/etc/userkey.pem"
    # The dev image ships voms-proxy-init, not grid-proxy-init. A proxy with
    # no VOMS AC is enough for the XRootD GSI upload used by this demo.
    # /tmp/x509up_u<uid> is the path gfal uses when X509_USER_PROXY is unset,
    # which is the case for `docker compose exec`. /tmp/x509up is the path in
    # rucio.cfg.
    if command -v voms-proxy-init >/dev/null 2>&1; then
        proxy="/tmp/x509up_u$(id -u)"
        voms-proxy-init \
            --cert "$X509_USER_CERT" \
            --key "$X509_USER_KEY" \
            --out "$proxy" \
            --hours 96 \
            --rfc \
            || echo "warning: voms-proxy-init failed; root-protocol uploads may fail"
        if [ -f "$proxy" ]; then
            chmod 0600 "$proxy"
            cp "$proxy" /tmp/x509up
            chmod 0600 /tmp/x509up
            export X509_USER_PROXY="$proxy"
        fi
    fi
fi

exec "$@"
