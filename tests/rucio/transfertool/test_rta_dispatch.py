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

"""Dispatch of cancel and priority updates by external host.

Rule deletion calls ``cancel_transfers`` with ``{external_host: {external_id}}``.
An ``rta://`` host must put a Cancel into ``rta_cancel``. An FTS host must
keep using ``FTS3Transfertool`` and must not touch the RTA bus.
"""

import logging
from unittest.mock import MagicMock

from rucio.core.transfer import cancel_transfers, update_transfer_priority
from rucio.transfertool.rta_bus import validate_cancel

_REQUEST_ID = "b4d2e8f0a1c2436590ab12cd34ef5678"
_FTS_HOST = "https://fts.example:8446"


def test_cancel_transfers_for_rta_puts_a_cancel_into_rta_cancel(monkeypatch) -> None:
    """Rule deletion of an rta:// request writes one rta_cancel tombstone."""
    bus = MagicMock()
    bus.put_cancel.return_value = 1
    monkeypatch.setattr("rucio.transfertool.rta.get_rta_bus", lambda: bus)

    def reject_fts(*args, **kwargs):
        raise AssertionError("FTS3Transfertool must not be built for an rta:// host")

    monkeypatch.setattr("rucio.core.transfer.FTS3Transfertool", reject_fts)

    # The same shape request.cancel_request_did returns to delete_rule.
    cancel_transfers({"rta://prod": {_REQUEST_ID}})

    transfer_id, payload = bus.put_cancel.call_args.args[:2]
    assert transfer_id == _REQUEST_ID
    document = validate_cancel(payload)
    assert document["transfer_id"] == _REQUEST_ID
    assert document["request_id"] == _REQUEST_ID
    assert document["v"] == 1
    assert bus.put_cancel.call_count == 1


def test_cancel_transfers_for_fts_stays_on_fts(monkeypatch, caplog) -> None:
    """An HTTPS FTS host is cancelled on FTS3 and never opens the RTA bus."""
    fts = MagicMock()
    constructed: dict[str, str] = {}

    def factory(external_host: str):
        constructed["host"] = external_host
        return fts

    monkeypatch.setattr("rucio.core.transfer.FTS3Transfertool", factory)
    monkeypatch.setattr("rucio.core.transfer.RTATransfertool", MagicMock(side_effect=AssertionError("rta")))
    monkeypatch.setattr("rucio.transfertool.rta.get_rta_bus", MagicMock(side_effect=AssertionError("bus")))

    with caplog.at_level(logging.DEBUG):
        cancel_transfers({_FTS_HOST: {"job-1"}})

    assert constructed["host"] == _FTS_HOST
    fts.cancel.assert_called_once_with(transfer_ids=["job-1"])
    assert "Cancelled FTS3 transfer job-1 on" in caplog.text


def test_cancel_transfers_for_fts_still_swallows_errors(monkeypatch, caplog) -> None:
    """A failed FTS cancel is logged and does not escape cancel_transfers."""
    fts = MagicMock()
    fts.cancel.side_effect = Exception("fts refused")
    monkeypatch.setattr("rucio.core.transfer.FTS3Transfertool", lambda external_host: fts)

    with caplog.at_level(logging.WARNING):
        cancel_transfers({_FTS_HOST: {"job-1"}})

    assert "Could not cancel FTS3 transfer job-1" in caplog.text
    assert "fts refused" in caplog.text


def test_update_transfer_priority_for_rta_does_not_read_http_message(monkeypatch) -> None:
    """RTA update_priority returns None. The dispatcher must not index it."""
    bus = MagicMock()
    monkeypatch.setattr("rucio.transfertool.rta.get_rta_bus", lambda: bus)
    monkeypatch.setattr("rucio.core.transfer.FTS3Transfertool", MagicMock(side_effect=AssertionError("fts")))

    update_transfer_priority({"rta://prod": {_REQUEST_ID: 4}})

    bus.publish_job.assert_not_called()
    bus.put_cancel.assert_not_called()
    bus.kv_get_state.assert_not_called()


def test_update_transfer_priority_for_fts_still_logs_http_message(monkeypatch, caplog) -> None:
    """The FTS priority path still logs the FTS http_message."""
    fts = MagicMock()
    fts.update_priority.return_value = {"http_message": "priority updated"}
    constructed: dict[str, str] = {}

    def factory(external_host: str):
        constructed["host"] = external_host
        return fts

    monkeypatch.setattr("rucio.core.transfer.FTS3Transfertool", factory)
    monkeypatch.setattr("rucio.core.transfer.RTATransfertool", MagicMock(side_effect=AssertionError("rta")))

    with caplog.at_level(logging.DEBUG):
        update_transfer_priority({_FTS_HOST: {"job-9": 3}})

    assert constructed["host"] == _FTS_HOST
    fts.update_priority.assert_called_once_with(transfer_id="job-9", priority=3)
    assert "priority updated" in caplog.text
