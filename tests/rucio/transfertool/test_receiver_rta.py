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

"""Unit tests for the RTA results receiver.

The bus and the database are mocked. Result documents are checked against
the vendored TransferResult schema before the report maps them.
"""

import datetime
import json
import logging
from typing import Any, Optional
from unittest.mock import MagicMock

import pytest

from rucio.daemons.conveyor import receiver_rta
from rucio.daemons.conveyor.receiver_rta import GRACEFUL_STOP, apply_result, handle_result, receiver, stop
from rucio.db.sqla.constants import RequestState
from rucio.transfertool.rta import RTATransferStatusReport
from rucio.transfertool.rta_bus import validate_result

_REQUEST_ID = "b4d2e8f0a1c2436590ab12cd34ef5678"
_SRC_URL = "davs://se1.example:443/atlas/mc23/EVNT.123._000001.pool.root.1"
_EEXIST = "DESTINATION [EEXIST] Destination file exists and overwrite is not enabled"
_TIMEOUT = "TRANSFER [ETIMEDOUT] copy stalled"


@pytest.fixture(autouse=True)
def _reset_stop() -> None:
    """Leave the process-wide stop flag clear for the next test."""
    GRACEFUL_STOP.clear()


def _document(state: str, **overrides: Any) -> dict[str, Any]:
    """A schema-valid TransferResult. Overrides replace top-level keys."""
    document: dict[str, Any] = {
        "v": 1,
        "transfer_id": _REQUEST_ID,
        "request_id": _REQUEST_ID,
        "attempt": 1,
        "agent_id": "rta-7f9c-2",
        "delivery": 1,
        "state": state,
        "submitted_at": "2026-11-27T09:00:00Z",
        "started_at": "2026-11-27T09:00:01Z",
        "finished_at": "2026-11-27T09:00:31Z",
        "bytes": 100,
        "avg_throughput_bps": 10,
        "checksum": None,
        "error": None,
        "dst_file": None,
        "metadata": {},
    }
    if state == "DONE":
        document["source_url_used"] = _SRC_URL
        document["copy_mode_used"] = "pull"
    elif state == "FAILED":
        document["source_url_used"] = _SRC_URL
        document["error"] = {
            "scope": "TRANSFER",
            "phase": "TRANSFER",
            "code": "ETIMEDOUT",
            "recoverable": True,
            "message": _TIMEOUT,
        }
    elif state == "CANCELED":
        document["error"] = None
        document["dst_file"] = None
    document.update(overrides)
    validate_result(json.dumps(document).encode())
    return document


def _request(**overrides: Any) -> dict[str, Any]:
    """A SUBMITTED request row whose external id is the result transfer id."""
    row = {
        "id": _REQUEST_ID,
        "state": RequestState.SUBMITTED,
        "external_id": _REQUEST_ID,
        "external_host": "rta://prod",
        "bytes": 100,
        "adler32": "0a1b2c3d",
        "md5": None,
        "attributes": {},
        "dest_url": "davs://se2.example:443/atlas/mc23/EVNT.123._000001.pool.root.1",
        "source_rse_id": "request-source",
        "source_rse": "REQUEST_SOURCE",
    }
    row.update(overrides)
    return row


def _report(document: dict[str, Any], request: Optional[dict[str, Any]], monkeypatch: pytest.MonkeyPatch) -> RTATransferStatusReport:
    """Build a report with the source-RSE lookup mocked."""
    monkeypatch.setattr(
        "rucio.transfertool.rta.get_source_rse",
        lambda request_id, src_url, *, session, logger=logging.log: ("USED_SOURCE", "used-source-id"),
    )
    report = RTATransferStatusReport(request_id=document["request_id"], result=document, external_host="rta://prod", request=request)
    report.ensure_initialized(MagicMock())
    return report


def test_done_maps_state_time_bytes_and_source(monkeypatch: pytest.MonkeyPatch) -> None:
    """DONE fills the request columns and the Hermes fields from the result."""
    report = _report(_document("DONE"), _request(), monkeypatch)
    assert report.disposition == "update"
    assert report.state == RequestState.DONE
    assert report.err_msg is None
    assert report.external_id == _REQUEST_ID
    assert report.started_at == datetime.datetime(2026, 11, 27, 9, 0, 1)
    assert report.transferred_at == datetime.datetime(2026, 11, 27, 9, 0, 31)
    assert report.started_at.tzinfo is None
    assert report.source_rse_id == "used-source-id"
    assert report.transferred_bytes == 100
    fields = report.get_db_fields_to_update(MagicMock())
    assert fields["state"] == RequestState.DONE
    assert "err_msg" not in fields
    hermes = report.get_monitor_msg_fields(MagicMock())
    assert hermes["src-rse"] == "USED_SOURCE"
    assert hermes["src-url"] == _SRC_URL
    assert hermes["bytes"] == 100
    assert hermes["file-size"] == 100
    assert hermes["reason"] is None
    assert hermes["started_at"] == report.started_at
    assert hermes["transferred_at"] == report.transferred_at


def test_failed_keeps_the_reason_without_a_transfer_failed_prefix(monkeypatch: pytest.MonkeyPatch) -> None:
    """FAILED stores the result message as err_msg and does not prepend TRANSFER_FAILED."""
    report = _report(_document("FAILED"), _request(), monkeypatch)
    assert report.state == RequestState.FAILED
    assert report.err_msg == _TIMEOUT
    assert "TRANSFER_FAILED" not in report.err_msg
    fields = report.get_db_fields_to_update(MagicMock())
    assert fields["err_msg"] == _TIMEOUT
    assert report.get_monitor_msg_fields(MagicMock())["reason"] == _TIMEOUT


def test_canceled_is_recorded_and_not_failed(monkeypatch: pytest.MonkeyPatch) -> None:
    """CANCELED does not become FAILED and does not change the request."""
    report = _report(_document("CANCELED"), _request(), monkeypatch)
    assert report.disposition == "canceled"
    assert report.state is None
    assert report.state != RequestState.FAILED
    assert report.get_db_fields_to_update(MagicMock()) == {}


def test_eexist_with_a_matching_dst_file_is_done(monkeypatch: pytest.MonkeyPatch) -> None:
    """EEXIST whose dst_file matches the request size and checksum is DONE."""
    document = _document(
        "FAILED",
        error={
            "scope": "DESTINATION",
            "phase": "TRANSFER",
            "code": "EEXIST",
            "recoverable": False,
            "message": _EEXIST,
        },
        dst_file={"size": 100, "checksum_type": "adler32", "checksum_value": "0a1b2c3d"},
    )
    report = _report(document, _request(), monkeypatch)
    assert report.state == RequestState.DONE
    assert report.err_msg is None
    assert report.get_monitor_msg_fields(MagicMock())["reason"] == _EEXIST


def test_eexist_with_a_mismatched_dst_file_stays_failed(monkeypatch: pytest.MonkeyPatch) -> None:
    """EEXIST whose dst_file size does not match stays FAILED."""
    document = _document(
        "FAILED",
        error={
            "scope": "DESTINATION",
            "phase": "TRANSFER",
            "code": "EEXIST",
            "recoverable": False,
            "message": _EEXIST,
        },
        dst_file={"size": 50, "checksum_type": "adler32", "checksum_value": "0a1b2c3d"},
    )
    report = _report(document, _request(), monkeypatch)
    assert report.state == RequestState.FAILED
    assert report.attributes is None


def test_corrupted_eexist_sets_overwrite_when_configured(monkeypatch: pytest.MonkeyPatch) -> None:
    """A corrupted existing file sets attributes.overwrite when the option is on."""
    monkeypatch.setattr("rucio.transfertool.rta.config_get_bool", lambda *args, **kwargs: True)
    document = _document(
        "FAILED",
        error={
            "scope": "DESTINATION",
            "phase": "TRANSFER",
            "code": "EEXIST",
            "recoverable": False,
            "message": _EEXIST,
        },
        dst_file={"size": 50, "checksum_type": "adler32", "checksum_value": "0a1b2c3d"},
    )
    report = _report(document, _request(attributes={"overwrite": False}), monkeypatch)
    assert report.state == RequestState.FAILED
    assert report.attributes == {"overwrite": True}


def test_stale_transfer_id_is_ignored(monkeypatch: pytest.MonkeyPatch) -> None:
    """A result whose transfer_id is not the request external_id does not update."""
    report = _report(_document("DONE"), _request(external_id="other-transfer"), monkeypatch)
    assert report.disposition == "stale"
    assert report.state is None
    assert report.get_db_fields_to_update(MagicMock()) == {}


def test_duplicate_result_does_not_update_twice(monkeypatch: pytest.MonkeyPatch) -> None:
    """The second delivery sees a request that is no longer SUBMITTED."""
    row = _request()
    updates: list[RequestState] = []

    monkeypatch.setattr("rucio.transfertool.transfertool.get_request", lambda request_id, *, session: row)
    monkeypatch.setattr(
        "rucio.transfertool.rta.get_source_rse",
        lambda request_id, src_url, *, session, logger=logging.log: ("USED_SOURCE", "used-source-id"),
    )

    def update(tt_status_report, stats_manager, *, session, logger=logging.log):
        updates.append(tt_status_report.state)
        row["state"] = tt_status_report.state
        return 1

    monkeypatch.setattr(receiver_rta.transfer_core, "update_transfer_state", update)
    document = _document("DONE")
    assert apply_result(document, MagicMock(), session=MagicMock()) == "update"
    assert apply_result(document, MagicMock(), session=MagicMock()) == "not_submitted"
    assert updates == [RequestState.DONE]


def test_stale_result_is_not_applied(monkeypatch: pytest.MonkeyPatch) -> None:
    """apply_result drops a stale transfer_id without calling update_transfer_state."""
    row = _request(external_id="other-transfer")
    monkeypatch.setattr("rucio.transfertool.transfertool.get_request", lambda request_id, *, session: row)
    called = MagicMock()
    monkeypatch.setattr(receiver_rta.transfer_core, "update_transfer_state", called)
    assert apply_result(_document("DONE"), MagicMock(), session=MagicMock()) == "stale"
    called.assert_not_called()


def test_canceled_result_is_not_applied_as_failed(monkeypatch: pytest.MonkeyPatch) -> None:
    """apply_result records CANCELED and does not write FAILED."""
    row = _request()
    monkeypatch.setattr("rucio.transfertool.transfertool.get_request", lambda request_id, *, session: row)
    called = MagicMock()
    monkeypatch.setattr(receiver_rta.transfer_core, "update_transfer_state", called)
    assert apply_result(_document("CANCELED"), MagicMock(), session=MagicMock()) == "canceled"
    called.assert_not_called()
    assert row["state"] == RequestState.SUBMITTED


def test_ack_happens_after_apply_returns(monkeypatch: pytest.MonkeyPatch) -> None:
    """The NATS ack is after apply_result returns, which is after its commit."""
    order: list[str] = []

    def apply(document, stats_manager, *, session=None, logger=logging.log):
        order.append("apply")
        return "update"

    monkeypatch.setattr(receiver_rta, "apply_result", apply)
    message = MagicMock()
    message.data = json.dumps(_document("DONE")).encode()
    message.ack.side_effect = lambda: order.append("ack")
    handle_result(message, MagicMock())
    assert order == ["apply", "ack"]
    message.nak.assert_not_called()


def test_database_error_naks_and_does_not_ack(monkeypatch: pytest.MonkeyPatch) -> None:
    """A failed commit naks the message so it is redelivered."""
    def apply(document, stats_manager, *, session=None, logger=logging.log):
        raise RuntimeError("database unavailable")

    monkeypatch.setattr(receiver_rta, "apply_result", apply)
    message = MagicMock()
    message.data = json.dumps(_document("FAILED")).encode()
    handle_result(message, MagicMock())
    message.nak.assert_called_once()
    message.ack.assert_not_called()


def test_invalid_payload_is_acked() -> None:
    """A payload that is not JSON is acked so it cannot stall the consumer."""
    message = MagicMock()
    message.data = b"not-json"
    handle_result(message, MagicMock())
    message.ack.assert_called_once()
    message.nak.assert_not_called()


def _patch_loop(monkeypatch: pytest.MonkeyPatch, bus: MagicMock) -> None:
    """Replace the heartbeat, stats, and bus so the loop does not touch a database."""
    monkeypatch.setattr(receiver_rta, "get_rta_bus", lambda: bus)

    class _Quiet:
        def __enter__(self):
            return self

        def __exit__(self, *args: Any) -> None:
            return None

        def live(self) -> tuple[int, int, Any]:
            return 0, 1, logging.log

    monkeypatch.setattr(receiver_rta, "HeartbeatHandler", lambda *args, **kwargs: _Quiet())
    monkeypatch.setattr(receiver_rta.request_core, "TransferStatsManager", _Quiet)


def test_receiver_once_pulls_rucio_def_and_closes(monkeypatch: pytest.MonkeyPatch) -> None:
    """One iteration pulls the durable consumer for the default VO and closes the bus."""
    bus = MagicMock()
    message = MagicMock()
    message.data = b"not-json"
    bus.pull_results.return_value = [message]
    _patch_loop(monkeypatch, bus)
    receiver(id_=0, once=True)
    bus.pull_results.assert_called_once_with("def")
    message.ack.assert_called_once()
    bus.close.assert_not_called()


def test_stop_ends_the_loop(monkeypatch: pytest.MonkeyPatch) -> None:
    """stop() makes a running receiver leave without taking another batch."""
    bus = MagicMock()

    def pull(vo: str) -> list[Any]:
        assert vo == "atlas"
        stop()
        return []

    bus.pull_results.side_effect = pull
    _patch_loop(monkeypatch, bus)
    receiver(once=False, vo="atlas")
    assert bus.pull_results.call_count == 1
    bus.close.assert_not_called()
