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

# Mark the dev XRootD RSEs as rta hops: rta_enabled, oidc_support, and a davs
# protocol on the same port the container already serves HTTP TPC on.
# Root stays priority 0, so FTS keeps using it. davs is priority 1, which is
# what RTATransfertool selects (it accepts only davs).

echo "Enabling rta on the dev XRootD RSEs"

python3 - <<'PY'
from rucio.client.rseclient import RSEClient

# hostname, port match etc/docker/dev/docker-compose.yml (XRDPORT).
RSEs = (
    ("XRD1", "xrd1", 1094),
    ("XRD2", "xrd2", 1095),
    ("XRD3", "xrd3", 1096),
    ("XRD4", "xrd4", 1097),
    ("XRD5", "xrd5", 1098),
)
DOMAINS = {
    "wan": {
        "read": 1,
        "write": 1,
        "delete": 1,
        "third_party_copy_read": 1,
        "third_party_copy_write": 1,
    },
    "lan": {"read": 1, "write": 1, "delete": 1},
}

client = RSEClient()


def enabled(value):
    return value is True or value == "True"


for name, host, port in RSEs:
    protocols = client.get_protocols(name)
    if not any(item.get("scheme") == "davs" and item.get("hostname") == host and item.get("port") == port for item in protocols):
        client.add_protocol(name, {
            "scheme": "davs",
            "hostname": host,
            "port": port,
            "prefix": "//rucio",
            "impl": "rucio.rse.protocols.gfal.Default",
            "domains": DOMAINS,
        })
        print(f"added davs {host}:{port} on {name}")
    else:
        print(f"davs already present on {name}")

    attrs = client.list_rse_attributes(name)
    for key in ("rta_enabled", "oidc_support"):
        if enabled(attrs.get(key)):
            continue
        if key in attrs:
            client.delete_rse_attribute(name, key)
        client.add_rse_attribute(name, key, True)
        print(f"set {name} {key}=True")
PY
