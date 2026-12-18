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

"""Mocked-bus checks for RTATransfertool.

RAH-18 put the full matrix in ``tests/rucio/transfertool/test_rta.py``
(priority bands, every ineligible hop, checksum padding, the jobs_max_age
boundary). This module is the path named for the conveyor work. It checks
the same five behaviours against a fake bus: job building, lane mapping,
``bulk_query`` aging, cancel via the KV bucket, and rejection of a hop rta
must not take. Nothing here connects to NATS.
"""

from __future__ import annotations

import os
import tempfile

os.environ.setdefault("RUCIO_CLIENT_MODE", "1")
if "RUCIO_CONFIG" not in os.environ:
    _handle = tempfile.NamedTemporaryFile(mode="w", prefix="rucio-rta-", suffix=".cfg", delete=False)
    _handle.write("[common]\nmulti_vo = False\n\n[client]\n")
    _handle.close()
    os.environ["RUCIO_CONFIG"] = _handle.name

import datetime
from unittest.mock import MagicMock

import pytest

from rucio.common.exception import TransferToolTimeout, TransferToolWrongAnswer
from rucio.transfertool.rta import RTATransfertool, lane_for
from rucio.transfertool.rta_bus import RTABusError, RTATimeoutError, validate_cancel, validate_job
from tests.rucio.transfertool.test_rta import (
    _REQUEST_ID,
    _ago,
    _config,
    _hop,
    _patch_tokens,
    _requests,
    _rse,
)

_SECOND = "cccccccccccccccccccccccccccccccc"


def test_submit_builds_one_schema_valid_job(monkeypatch: pytest.MonkeyPatch) -> None:
    """One file becomes one TransferJob. The PFNs are copied and the id is the Msg-Id."""
    scopes = _patch_tokens(monkeypatch)
    monkeypatch.setattr("rucio.transfertool.rta._scitags_ids", lambda logger=None: (1, {"Production Input": 2}))
    bus = MagicMock()
    tool = RTATransfertool(external_host="rta://prod", bus=bus)
    transfer_id = tool.submit([_hop(priority=3, retry_count=1)], {})

    assert transfer_id == _REQUEST_ID
    subject, payload, msg_id = bus.publish_job.call_args.args[:3]
    assert subject == "rta.v1.jobs.normal.def.DST_DISK"
    assert msg_id == _REQUEST_ID
    document = validate_job(payload)
    assert document["transfer_id"] == _REQUEST_ID
    assert document["sources"][0]["url"].startswith("davs://")
    assert document["destination"]["url"].startswith("davs://")
    assert document["lane"] == "normal"
    assert scopes[0][1] == ["storage.read"]
    assert scopes[1][1] == ["storage.modify", "storage.read"]


def test_lane_mapping() -> None:
    """4 and above are high, 3 is normal, 2 and below are low. Activity JSON wins."""
    assert lane_for(5, "Production Input", None) == "high"
    assert lane_for(4, "Production Input", None) == "high"
    assert lane_for(3, "Production Input", None) == "normal"
    assert lane_for(None, "Production Input", None) == "normal"
    assert lane_for(2, "Production Input", None) == "low"
    assert lane_for(1, "Express", '{"Express": "high"}') == "high"
    assert lane_for(5, "User Subscriptions", '{"User Subscriptions": "low"}') == "low"
    assert lane_for(1, "Express", "not-json") == "low"
    assert lane_for(1, "Express", '{"Express": "high"}') == "high"


def test_activity_lane_is_published(monkeypatch: pytest.MonkeyPatch) -> None:
    """The activity override is the lane in the NATS subject."""
    _patch_tokens(monkeypatch)
    bus = MagicMock()
    tool = RTATransfertool(external_host="rta://prod", bus=bus, lane_by_activity='{"Express": "high"}')
    tool.submit([_hop(activity="Express", priority=1)], {})
    assert bus.publish_job.call_args.args[0] == "rta.v1.jobs.high.def.DST_DISK"


@pytest.mark.parametrize(
    ("submitted_at", "expected_missing"),
    [
        (datetime.timedelta(hours=1), False),
        (datetime.timedelta(days=2), True),
    ],
)
def test_bulk_query_ages_a_missing_state(monkeypatch: pytest.MonkeyPatch, submitted_at: datetime.timedelta, expected_missing: bool) -> None:
    """Younger than jobs_max_age stays submitted. Older than that is lost (None)."""
    monkeypatch.setattr(
        "rucio.transfertool.rta.RTAConfig.from_config",
        lambda: _config(),
    )
    # _config() does not set jobs_max_age; the class default is one day.
    bus = MagicMock()
    bus.kv_get_state.return_value = None
    tool = RTATransfertool(external_host="rta://prod", bus=bus)
    moment = datetime.datetime.now(datetime.timezone.utc) - submitted_at
    result = tool.bulk_query(_requests(moment.replace(tzinfo=None)))
    if expected_missing:
        assert result["transfer-1"] is None
    else:
        assert result["transfer-1"] == {}


def test_stored_state_is_not_lost_when_old() -> None:
    """A present rta_state record stays submitted even past the one-day window."""
    bus = MagicMock()
    bus.kv_get_state.return_value = (
        b'{"agent_id":"rta-1","lane":"low","state":"queued","attempt":0,"updated_at":"2026-11-27T09:00:00Z"}'
    )
    tool = RTATransfertool(external_host="rta://prod", bus=bus)
    assert tool.bulk_query(_requests(_ago(days=3)))["transfer-1"] == {}


def test_cancel_writes_a_kv_tombstone() -> None:
    """cancel puts one schema-valid Cancel per id. The key is the transfer id."""
    bus = MagicMock()
    tool = RTATransfertool(external_host="rta://prod", bus=bus)
    tool.cancel([_REQUEST_ID, _SECOND])
    assert [call.args[0] for call in bus.put_cancel.call_args_list] == [_REQUEST_ID, _SECOND]
    for call in bus.put_cancel.call_args_list:
        document = validate_cancel(call.args[1])
        assert document["v"] == 1
        assert document["transfer_id"] == document["request_id"] == call.args[0]


def test_cancel_timeout_and_rejection() -> None:
    """A stuck KV write is a timeout. A rejected write is a wrong answer."""
    slow = MagicMock()
    slow.put_cancel.side_effect = RTATimeoutError("slow")
    with pytest.raises(TransferToolTimeout):
        RTATransfertool(external_host="rta://prod", bus=slow).cancel([_REQUEST_ID])

    rejected = MagicMock()
    rejected.put_cancel.side_effect = RTABusError("rejected")
    with pytest.raises(TransferToolWrongAnswer):
        RTATransfertool(external_host="rta://prod", bus=rejected).cancel([_REQUEST_ID])


@pytest.mark.parametrize(
    "hop",
    [
        "tape",
        "https",
        "no_rta",
        "no_oidc",
        "dotted_rse",
    ],
)
def test_ineligible_path_is_rejected(monkeypatch: pytest.MonkeyPatch, hop: str) -> None:
    """Tape, non-davs, missing flags, and a subject-unsafe name return [] so fts3 can take the hop."""
    monkeypatch.setattr("rucio.transfertool.rta.RTAConfig.from_config", lambda: _config())
    if hop == "tape":
        built = _hop(src=_rse("TAPE", "44444444444444448444444444444444", tape=True))
    elif hop == "https":
        built = _hop(src_scheme="https")
    elif hop == "no_rta":
        built = _hop(src=_rse("SRC_DISK", "11111111111141118111111111111111", rta=False))
    elif hop == "no_oidc":
        built = _hop(dst=_rse("DST_DISK", "22222222222242228222222222222222", oidc=False))
    else:
        built = _hop(dst=_rse("DST.DISK", "22222222222242228222222222222222"))
    assigned, builder = RTATransfertool.submission_builder_for_path([built])
    assert assigned == []
    assert builder is None


def test_multihop_keeps_only_the_first_hop(monkeypatch: pytest.MonkeyPatch) -> None:
    """A later hop is not submitted with the first one."""
    monkeypatch.setattr("rucio.transfertool.rta.RTAConfig.from_config", lambda: _config())
    first = _hop()
    second = _hop(
        src=_rse("MID", "33333333333343338333333333333333"),
        dst=_rse("END", "66666666666646668666666666666666"),
        request_id="dddddddddddddddddddddddddddddddd",
    )
    assigned, builder = RTATransfertool.submission_builder_for_path([first, second])
    assert assigned == [first]
    assert builder is not None
