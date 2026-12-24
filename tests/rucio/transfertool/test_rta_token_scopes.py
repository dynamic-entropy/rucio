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

"""Unit tests for RSE audience and token-scope helpers used by RTA."""

from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

from rucio.common.types import InternalScope
from rucio.core.rse import (
    determine_audience_for_rse,
    determine_scope_for_rse,
    get_modify_scope_for_tokens,
    get_read_scope_for_tokens,
)

if TYPE_CHECKING:
    import pytest


_RSE = "11111111111141118111111111111111"
_PROTOCOLS = {
    "protocols": [
        {"scheme": "davs", "hostname": "se1.example", "prefix": "/atlas"},
        {"scheme": "root", "hostname": "se1.example", "prefix": "/atlas"},
    ]
}


def _patch_rse(
    monkeypatch: pytest.MonkeyPatch,
    *,
    wlcg: bool = False,
    base_path: str | None = None,
) -> None:
    """Serve one davs protocol and the two attributes the helpers read."""

    def attribute(rse_id: str, key: str, use_cache: bool = True) -> Any:
        del rse_id, use_cache
        if key == "use_wlcg_audience":
            return True if wlcg else None
        if key == "oidc_base_path":
            return base_path
        return None

    monkeypatch.setattr("rucio.core.rse.get_rse_attribute", attribute)
    monkeypatch.setattr("rucio.core.rse.get_rse_protocols", lambda rse_id: _PROTOCOLS)


def test_audience_stays_the_davs_hostname(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without use_wlcg_audience the claim is the davs hostname."""
    _patch_rse(monkeypatch)
    assert determine_audience_for_rse(_RSE) == "se1.example"


def test_audience_uses_wlcg_when_configured(monkeypatch: pytest.MonkeyPatch) -> None:
    """use_wlcg_audience replaces the hostname with the WLCG audience."""
    _patch_rse(monkeypatch, wlcg=True)
    assert determine_audience_for_rse(_RSE) == "https://wlcg.cern.ch/jwt/v1/any"


def test_scope_stays_on_the_rse_prefix(monkeypatch: pytest.MonkeyPatch) -> None:
    """Omitting file_path keeps the upstream prefix scopes."""
    _patch_rse(monkeypatch)
    claim = determine_scope_for_rse(_RSE, scopes=["storage.read"], extra_scopes=["offline_access"])
    assert claim == "offline_access storage.read:/atlas"


def test_scope_uses_the_file_path(monkeypatch: pytest.MonkeyPatch) -> None:
    """A file path replaces the RSE prefix on each storage scope."""
    _patch_rse(monkeypatch)
    claim = determine_scope_for_rse(
        _RSE,
        scopes=["storage.modify", "storage.read"],
        extra_scopes=["offline_access"],
        file_path="/store/mc/RunII/dataset/",
    )
    assert claim == "offline_access storage.modify:/store/mc/RunII/dataset/ storage.read:/store/mc/RunII/dataset/"


def test_scope_strips_the_oidc_base_path(monkeypatch: pytest.MonkeyPatch) -> None:
    """oidc_base_path is removed from a file path the same way it is removed from a prefix."""
    _patch_rse(monkeypatch, base_path="/mnt")
    claim = determine_scope_for_rse(
        _RSE,
        scopes=["storage.read"],
        extra_scopes=["offline_access"],
        file_path="/mnt/store",
    )
    assert claim == "offline_access storage.read:/store"


def test_read_scope_stops_at_store() -> None:
    """The read helper returns the URL path through the last store component."""
    url = "davs://cms.example:8443/store/mc/RunII/dataset/file.root"
    assert get_read_scope_for_tokens(url, None, None) == "/store"


def test_read_scope_is_absent_without_store() -> None:
    """A URL with no store component cannot produce a CMS read path."""
    assert get_read_scope_for_tokens("davs://se1.example/atlas/path/file.1", None, None) is None


def test_modify_scope_for_cms_and_user() -> None:
    """cms keeps the dataset directory. user. and group. drop one more component."""
    url = "davs://cms.example:8443/store/mc/RunII/dataset/file.root"
    cms = SimpleNamespace(scope=InternalScope("cms"))
    user = SimpleNamespace(scope=InternalScope("user.jdoe"))
    group = SimpleNamespace(scope=InternalScope("group.phys"))
    other = SimpleNamespace(scope=InternalScope("mc23"))
    assert get_modify_scope_for_tokens(url, cms, lambda *args: None) == "/store/mc/RunII/"
    assert get_modify_scope_for_tokens(url, user, lambda *args: None) == "/store/mc/"
    assert get_modify_scope_for_tokens(url, group, lambda *args: None) == "/store/mc/"
    assert get_modify_scope_for_tokens(url, other, lambda *args: None) == "/store/mc/RunII/dataset/file.root"
    assert get_modify_scope_for_tokens(url, None, lambda *args: None) == "/store/mc/RunII/dataset/file.root"
