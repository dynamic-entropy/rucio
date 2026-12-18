#!/usr/bin/env python3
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

"""Create the demo account, scope, and the two rta RSEs.

Run inside the Rucio container after the server answers /ping. Safe to repeat.
"""

from __future__ import annotations

from typing import Any

from rucio.client.accountclient import AccountClient
from rucio.client.rseclient import RSEClient
from rucio.client.scopeclient import ScopeClient
from rucio.common.exception import (
    AccountNotFound,
    Duplicate,
    RSENotFound,
    RSEProtocolNotSupported,
)

# Same root identity tools/reset_database.py inserts from [bootstrap].
_ROOT = {
    "account": "root",
    "auth_type": "userpass",
    "creds": {"username": "ddmlab", "password": "secret"},
    "ca_cert": "/opt/rucio/etc/rucio_ca.pem",
}

# hostname and port are the XRootD services in docker-compose.yml.
_RSES = (
    ("XRD1", "xrd1", 1094),
    ("XRD2", "xrd2", 1095),
)
_PREFIX = "//rucio"
_IMPL = "rucio.rse.protocols.gfal.Default"
_FREE_BYTES = 1024 ** 4
_QUOTA_BYTES = 1024 ** 4


def _domains(priority: int) -> dict[str, dict[str, int]]:
    """Protocol priorities. Lower is preferred, so root at 0 wins an upload."""
    wan = {
        "read": priority,
        "write": priority,
        "delete": priority,
        "third_party_copy_read": priority,
        "third_party_copy_write": priority,
    }
    lan = {"read": priority, "write": priority, "delete": priority}
    return {"wan": wan, "lan": lan}


def _ignore_duplicate(action: Any) -> None:
    """Run action and ignore an object that is already there."""
    try:
        action()
    except Duplicate:
        return


def _protocols(rses: RSEClient, name: str) -> list[dict[str, Any]]:
    """Return the RSE protocol list. An RSE with none is an empty list."""
    try:
        found = rses.get_protocols(name)
    except RSEProtocolNotSupported:
        return []
    if isinstance(found, dict):
        return [found]
    return list(found)


def _has_protocol(protocols: list[dict[str, Any]], scheme: str, host: str, port: int) -> bool:
    """True when this scheme is already registered on host:port."""
    for item in protocols:
        if item.get("scheme") == scheme and item.get("hostname") == host and item.get("port") == port:
            return True
    return False


def _ensure_account(accounts: AccountClient, scopes: ScopeClient) -> None:
    """Create account demo, its userpass identity, and scope demo."""
    try:
        accounts.get_account("demo")
        print("account demo already exists")
    except AccountNotFound:
        accounts.add_account("demo", "USER", "demo@example.org")
        print("created account demo")

    _ignore_duplicate(
        lambda: accounts.add_identity(
            account="demo",
            identity="demo",
            authtype="userpass",
            email="demo@example.org",
            password="demo",  # noqa: S106 -- local demo credential, same idea as the dev root password
            default=True,
        )
    )
    # Replica registration on XRD* is limited to root and admin accounts.
    # Account attributes are strings. Presence of the key is what permission checks.
    _ignore_duplicate(lambda: accounts.add_account_attribute("demo", "admin", "True"))
    _ignore_duplicate(lambda: scopes.add_scope("demo", "demo"))
    print("scope demo is owned by account demo")


def _ensure_rse(rses: RSEClient, name: str, host: str, port: int) -> None:
    """Create one disk RSE with root (upload) and davs (rta) on the same port."""
    try:
        rses.get_rse(name)
        print(f"RSE {name} already exists")
    except RSENotFound:
        rses.add_rse(
            name,
            deterministic=True,
            volatile=False,
            staging_area=False,
            rse_type="DISK",
            city="Geneva",
            region_code="CH",
            country_name="Switzerland",
            continent="EU",
            time_zone="Europe/Zurich",
            availability_read=True,
            availability_write=True,
            availability_delete=True,
        )
        print(f"created RSE {name}")

    protocols = _protocols(rses, name)
    for scheme, priority in (("root", 0), ("davs", 1)):
        if _has_protocol(protocols, scheme, host, port):
            print(f"{scheme} already present on {name}")
            continue
        rses.add_protocol(name, {
            "scheme": scheme,
            "hostname": host,
            "port": port,
            "prefix": _PREFIX,
            "impl": _IMPL,
            "domains": _domains(priority),
        })
        print(f"added {scheme} {host}:{port} on {name}")

    attrs = rses.list_rse_attributes(name)
    for key in ("rta_enabled", "oidc_support"):
        current = attrs.get(key)
        if current is True:
            continue
        if key in attrs:
            rses.delete_rse_attribute(name, key)
        rses.add_rse_attribute(name, key, True)
        print(f"set {name} {key}=True")

    rses.set_rse_usage(name, "demo", 0, _FREE_BYTES)
    print(f"recorded {name} usage")


def _ensure_quota(accounts: AccountClient) -> None:
    """Give root and demo a local quota on both RSEs so an upload is accepted."""
    for account in ("root", "demo"):
        for name, _host, _port in _RSES:
            _ignore_duplicate(lambda account=account, name=name: accounts.set_account_limit(account, name, _QUOTA_BYTES, "local"))
            print(f"quota {account} on {name}")


def _ensure_distances(rses: RSEClient) -> None:
    """Give the two RSEs a distance in both directions so a rule can be routed."""
    for source, destination in (("XRD1", "XRD2"), ("XRD2", "XRD1")):
        try:
            rses.add_distance(source, destination, 1)
            print(f"distance {source} -> {destination} = 1")
        except Duplicate:
            print(f"distance {source} -> {destination} already exists")


def main() -> None:
    """Create the demo catalogue objects. Exits 0 when they are all present."""
    accounts = AccountClient(**_ROOT)
    scopes = ScopeClient(**_ROOT)
    rses = RSEClient(**_ROOT)
    _ensure_account(accounts, scopes)
    for name, host, port in _RSES:
        _ensure_rse(rses, name, host, port)
    _ensure_quota(accounts)
    _ensure_distances(rses)
    print("demo catalogue is ready")


if __name__ == "__main__":
    main()
