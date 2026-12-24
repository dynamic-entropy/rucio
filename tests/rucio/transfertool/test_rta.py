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

"""Unit tests for RTATransfertool.

The NATS bus is mocked. Job bytes are checked against the vendored v1 schema.
"""

import configparser
import datetime
import json
import logging
from pathlib import Path
from typing import Any, Optional
from unittest.mock import MagicMock

import pytest

from rucio.common.constants import RseAttr
from rucio.common.exception import RucioException, TransferToolWrongAnswer
from rucio.common.types import InternalAccount, InternalScope
from rucio.core.request import DirectTransfer, RequestSource, RequestWithSources, TransferDestination
from rucio.core.rse import RseData
from rucio.db.sqla.constants import RequestType, RSEType
from rucio.transfertool.rta import RTATransfertool, lane_for
from rucio.transfertool.rta_bus import RTABusError, RTAConfig, job_message_id, validate_cancel, validate_job
from rucio.transfertool.transfertool import TransferToolBuilder

_SCHEMA = Path(__file__).resolve().parents[3] / "lib" / "rucio" / "transfertool" / "rta_schemas" / "v1"
_REQUEST_ID = "b4d2e8f0a1c2436590ab12cd34ef5678"
_SRC_URL = "davs://se1.example:8443/atlas/path/file.1"
_SRC_URL_2 = "davs://se1b.example/atlas/path/file.1?copy_mode=push"
_DST_URL = "davs://se2.example/atlas/path/file.1"


def _rse(
    name: str,
    rse_id: str,
    *,
    rta: bool = True,
    oidc: bool = True,
    tape: bool = False,
    staging: bool = False,
) -> RseData:
    """An RSE with the attributes submission eligibility reads."""
    attributes: dict[str, Any] = {}
    if rta:
        attributes[RseAttr.RTA_ENABLED] = True
    if oidc:
        attributes[RseAttr.OIDC_SUPPORT] = True
    if staging:
        attributes[RseAttr.STAGING_REQUIRED] = True
    info = {"rse_type": RSEType.TAPE if tape else RSEType.DISK}
    return RseData(id_=rse_id, name=name, attributes=attributes, info=info)  # type: ignore[arg-type]


def _hop(
    *,
    src: Optional[RseData] = None,
    dst: Optional[RseData] = None,
    src_scheme: str = "davs",
    dst_scheme: str = "davs",
    src_url: str = _SRC_URL,
    dst_url: str = _DST_URL,
    extra_sources: Optional[list[tuple[RseData, str, str]]] = None,
    activity: str = "Production Input",
    priority: int = 3,
    retry_count: int = 2,
    request_id: str = _REQUEST_ID,
    adler32: str = "AbC",
    md5: str = "A" * 32,
    strict_copy: bool = False,
    vo: str = "def",
    did_scope: str = "mc23",
) -> DirectTransfer:
    """One hop whose source_url and dest_url are the given strings, unchanged."""
    src = src or _rse("SRC_DISK", "11111111111141118111111111111111")
    dst = dst or _rse("DST_DISK", "22222222222242228222222222222222")
    account = InternalAccount("root")
    rws = RequestWithSources(
        id_=request_id,
        request_type=RequestType.TRANSFER,
        rule_id=None,
        scope=InternalScope(did_scope, vo=vo),
        name="EVNT.123._000001.pool.root.1",
        md5=md5,
        adler32=adler32,
        byte_count=1234567890,
        activity=activity,
        attributes={"strict_copy": True} if strict_copy else {},
        previous_attempt_id=None,
        dest_rse=dst,
        account=account,
        retry_count=retry_count,
        priority=priority,
        transfertool="rta",
    )
    sources = [RequestSource(rse=src, scheme=src_scheme, url=src_url)]
    urls = {sources[0]: src_url}
    for extra_rse, extra_scheme, extra_url in extra_sources or []:
        extra = RequestSource(rse=extra_rse, scheme=extra_scheme, url=extra_url)
        sources.append(extra)
        urls[extra] = extra_url
    destination = TransferDestination(rse=dst, scheme=dst_scheme)

    class _Direct(DirectTransfer):
        @property
        def src(self) -> RequestSource:
            return self.sources[0]

        @property
        def dst(self) -> TransferDestination:
            return destination

        @property
        def dest_url(self) -> str:
            return dst_url

        def source_url(self, source: RequestSource) -> str:
            return urls[source]

        def dest_protocol(self):  # type: ignore[no-untyped-def]
            raise NotImplementedError

        def source_protocol(self, source: RequestSource):  # type: ignore[no-untyped-def]
            raise NotImplementedError

    return _Direct(sources, rws)


def _config(lane_by_activity: Optional[str] = None) -> RTAConfig:
    """In-memory [rta] settings. Nothing connects to NATS."""
    return RTAConfig(
        nats_servers=["nats://127.0.0.1:4222"],
        cluster_name="prod",
        lane_by_activity=lane_by_activity,
    )


def _patch_tokens(
    monkeypatch: pytest.MonkeyPatch,
    *,
    fail_rse: Optional[str] = None,
    wlcg: bool = False,
) -> list[tuple[str, list[str], list[str], Optional[str]]]:
    """Replace audience, scope, and minting. Record the scopes that were requested."""
    requested: list[tuple[str, list[str], list[str], Optional[str]]] = []

    def audience(rse_id: str) -> str:
        return "aud-" + rse_id[:8]

    def scope(
        rse_id: str,
        scopes: list[str],
        extra_scopes: Optional[list[str]] = None,
        file_path: Optional[str] = None,
    ) -> str:
        requested.append((rse_id, list(scopes), list(extra_scopes or []), file_path))
        return "storage.read"

    def mint(audience: str, scope: str, use_cache: bool = True) -> Optional[str]:
        if fail_rse is not None and audience.endswith(fail_rse[:8]):
            return None
        return "tok-" + audience

    def attribute(rse_id: str, key: str, use_cache: bool = True) -> Optional[bool]:
        del rse_id, use_cache
        if key == "use_wlcg_audience":
            return True if wlcg else None
        return None

    monkeypatch.setattr("rucio.transfertool.rta.determine_audience_for_rse", audience)
    monkeypatch.setattr("rucio.transfertool.rta.determine_scope_for_rse", scope)
    monkeypatch.setattr("rucio.transfertool.rta.request_token", mint)
    monkeypatch.setattr("rucio.transfertool.rta.get_rse_attribute", attribute)
    return requested


@pytest.mark.parametrize(
    ("priority", "activity", "lane_by_activity", "expected"),
    [
        (5, "Production Input", None, "high"),
        (4, "Production Input", None, "high"),
        (3, "Production Input", None, "normal"),
        (2, "Production Input", None, "low"),
        (1, "Production Input", None, "low"),
        (0, "Production Input", None, "low"),
        (6, "Production Input", None, "high"),
        (None, "Production Input", None, "normal"),
        (1, "Express", '{"Express": "high"}', "high"),
        (5, "User Subscriptions", '{"User Subscriptions": "low"}', "low"),
        (5, "Other", '{"Express": "low"}', "high"),
        (1, "Other", '{"Express": "high"}', "low"),
        (3, "Express", '{"Express": "urgent"}', "normal"),
        (1, "Express", "not-json", "low"),
    ],
)
def test_lane_for_priority_and_activity(
    priority: Optional[int],
    activity: str,
    lane_by_activity: Optional[str],
    expected: str,
) -> None:
    """Priority bands are 4-5 high, 3 normal, and 0-2 low. Activity JSON overrides them."""
    assert lane_for(priority, activity, lane_by_activity, logger=logging.log) == expected


@pytest.mark.parametrize(
    "mutate",
    [
        "no_rta",
        "no_oidc",
        "https",
        "tape_dest",
        "tape_source",
        "staging_source",
        "one_source_not_davs",
        "no_rta_dest",
        "no_oidc_dest",
        "https_dest",
    ],
)
def test_ineligible_path_returns_empty(monkeypatch: pytest.MonkeyPatch, mutate: str) -> None:
    """A hop that is not davs, token-capable, and disk returns [] so fts3 can take it."""
    monkeypatch.setattr("rucio.transfertool.rta.RTAConfig.from_config", lambda: _config())
    src = _rse(
        "SRC_DISK",
        "11111111111141118111111111111111",
        rta=mutate != "no_rta",
        oidc=mutate != "no_oidc",
        tape=mutate == "tape_source",
        staging=mutate == "staging_source",
    )
    dst = _rse(
        "DST_DISK",
        "22222222222242228222222222222222",
        rta=mutate != "no_rta_dest",
        oidc=mutate != "no_oidc_dest",
        tape=mutate == "tape_dest",
    )
    extra = None
    src_scheme = "https" if mutate == "https" else "davs"
    dst_scheme = "https" if mutate == "https_dest" else "davs"
    if mutate == "one_source_not_davs":
        extra = [(_rse("SRC_OTHER", "33333333333343338333333333333333"), "https", "https://other.example/file.1")]
    hop = _hop(src=src, dst=dst, src_scheme=src_scheme, dst_scheme=dst_scheme, extra_sources=extra)
    assigned, builder = RTATransfertool.submission_builder_for_path([hop])
    assert assigned == []
    assert builder is None


def test_single_hop_builds_rta_host(monkeypatch: pytest.MonkeyPatch) -> None:
    """An eligible davs hop is submitted to rta://<cluster>."""
    monkeypatch.setattr("rucio.transfertool.rta.RTAConfig.from_config", lambda: _config())
    hop = _hop()
    assigned, builder = RTATransfertool.submission_builder_for_path([hop])
    assert assigned == [hop]
    assert isinstance(builder, TransferToolBuilder)
    assert dict(builder.fixed_kwargs)["external_host"] == "rta://prod"
    assert RTATransfertool.can_perform_transfer(hop.src.rse, hop.dst.rse)
    assert not RTATransfertool.can_perform_transfer(
        _rse("TAPE", "44444444444444448444444444444444", tape=True),
        hop.dst.rse,
    )


def test_multihop_submits_only_the_first_eligible_hop(monkeypatch: pytest.MonkeyPatch) -> None:
    """A multi-hop path contributes only its first hop. A later hop is not submitted with it."""
    monkeypatch.setattr("rucio.transfertool.rta.RTAConfig.from_config", lambda: _config())
    first = _hop()
    second = _hop(
        src=_rse("MID_DISK", "33333333333343338333333333333333"),
        dst=_rse("TAPE", "44444444444444448444444444444444", tape=True),
        request_id="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    )
    assigned, builder = RTATransfertool.submission_builder_for_path([first, second])
    assert assigned == [first]
    assert builder is not None

    blocked = _hop(
        src=_rse("TAPE", "44444444444444448444444444444444", tape=True),
        dst=_rse("DST_DISK", "22222222222242228222222222222222"),
    )
    later = _hop()
    assigned, builder = RTATransfertool.submission_builder_for_path([blocked, later])
    assert assigned == []
    assert builder is None


def test_group_into_submit_jobs_is_one_file_per_job() -> None:
    """Each file is its own job. Two paths do not share a submission."""
    tool = RTATransfertool(external_host="rta://prod", bus=MagicMock())
    first = _hop()
    second = _hop(request_id="cccccccccccccccccccccccccccccccc")
    jobs = tool.group_into_submit_jobs([[first], [second]])
    assert len(jobs) == 2
    assert jobs[0]["transfers"] == [first]
    assert jobs[1]["transfers"] == [second]


def test_submit_job_validates_and_keeps_pfns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The published TransferJob matches schema v1 and copies the submitted PFNs byte for byte."""
    scopes = _patch_tokens(monkeypatch)
    monkeypatch.setattr("rucio.transfertool.rta._scitags_ids", lambda logger=logging.log: (6, {"Production Input": 3}))
    bus = MagicMock()
    tool = RTATransfertool(external_host="rta://prod", bus=bus, lane_by_activity=None)
    extra = [(_rse("SRC_B", "55555555555545558555555555555555"), "davs", _SRC_URL_2)]
    hop = _hop(extra_sources=extra, priority=3, retry_count=2)
    transfer_id = tool.submit([hop], {})

    assert transfer_id == _REQUEST_ID
    bus.publish_job.assert_called_once()
    subject, payload, msg_id = bus.publish_job.call_args.args[:3]
    assert subject == "rta.v1.jobs.normal.def.DST_DISK"
    assert msg_id == job_message_id(_REQUEST_ID)
    assert msg_id == _REQUEST_ID
    document = validate_job(payload)
    assert document["sources"][0]["url"] == _SRC_URL
    assert document["sources"][1]["url"] == _SRC_URL_2
    assert document["destination"]["url"] == _DST_URL
    checksums = document["file"]["checksums"]
    assert checksums["adler32"] == "00000abc"
    assert checksums["md5"] == "a" * 32
    assert document["options"]["checksum_algo"] == "adler32"
    assert document["options"]["checksum_mode"] == "both"
    assert document["options"]["scitag"] == (6 << 6 | 3)
    assert document["lane"] == "normal"
    assert document["attempt"] == 2
    source_scopes = [call for call in scopes if call[0].startswith("1111")]
    dest_scopes = [call for call in scopes if call[0].startswith("2222")]
    assert source_scopes[0][1] == ["storage.read"]
    assert source_scopes[0][2] == ["offline_access"]
    assert source_scopes[0][3] is None
    assert dest_scopes[0][1] == ["storage.modify", "storage.read"]
    assert dest_scopes[0][2] == ["offline_access"]
    assert dest_scopes[0][3] is None


def test_activity_lane_is_on_the_subject(monkeypatch: pytest.MonkeyPatch) -> None:
    """lane_by_activity overrides a low priority when the job is published."""
    _patch_tokens(monkeypatch)
    bus = MagicMock()
    tool = RTATransfertool(
        external_host="rta://prod",
        bus=bus,
        lane_by_activity='{"Express": "high"}',
    )
    hop = _hop(activity="Express", priority=1)
    tool.submit([hop], {})
    subject = bus.publish_job.call_args.args[0]
    assert subject == "rta.v1.jobs.high.def.DST_DISK"


def test_unsafe_subject_falls_back_and_does_not_mint(monkeypatch: pytest.MonkeyPatch) -> None:
    """A dotted VO or RSE name is not an RTA hop, and submit does not mint tokens for it."""
    monkeypatch.setattr("rucio.transfertool.rta.RTAConfig.from_config", lambda: _config())
    for hop in (
        _hop(dst=_rse("DST.DISK", "22222222222242228222222222222222")),
        _hop(src=_rse("SRC.DISK", "11111111111141118111111111111111")),
        _hop(vo="atlas.prod"),
    ):
        assigned, builder = RTATransfertool.submission_builder_for_path([hop])
        assert assigned == []
        assert builder is None

    scopes = _patch_tokens(monkeypatch)
    bus = MagicMock()
    tool = RTATransfertool(external_host="rta://prod", bus=bus)
    with pytest.raises(TransferToolWrongAnswer):
        tool.submit([_hop(dst=_rse("DST.DISK", "22222222222242228222222222222222"))], {})
    bus.publish_job.assert_not_called()
    assert scopes == []


_CMS_SRC = "davs://cms-src.example:8443/store/mc/RunII/dataset/file.root"
_CMS_DST = "davs://cms-dst.example:8443/store/mc/RunII/dataset/file.root"


def test_submit_uses_cms_path_scopes_when_wlcg_audience(monkeypatch: pytest.MonkeyPatch) -> None:
    """CMS RSEs mint read and modify tokens against the file path, not the RSE prefix."""
    scopes = _patch_tokens(monkeypatch, wlcg=True)
    bus = MagicMock()
    tool = RTATransfertool(external_host="rta://prod", bus=bus)
    hop = _hop(src_url=_CMS_SRC, dst_url=_CMS_DST, did_scope="cms")
    tool.submit([hop], {})
    source_scopes = [call for call in scopes if call[0].startswith("1111")]
    dest_scopes = [call for call in scopes if call[0].startswith("2222")]
    assert source_scopes[0][1] == ["storage.read"]
    assert source_scopes[0][3] == "/store"
    assert dest_scopes[0][1] == ["storage.modify", "storage.read"]
    assert dest_scopes[0][3] == "/store/mc/RunII/"


def test_submit_falls_back_when_cms_path_cannot_be_derived(monkeypatch: pytest.MonkeyPatch) -> None:
    """A WLCG RSE whose URL has no store component keeps the RSE-level scopes."""
    scopes = _patch_tokens(monkeypatch, wlcg=True)
    bus = MagicMock()
    tool = RTATransfertool(external_host="rta://prod", bus=bus)
    tool.submit([_hop()], {})
    assert all(call[3] is None for call in scopes)


def test_submit_falls_back_when_path_helpers_are_absent(monkeypatch: pytest.MonkeyPatch) -> None:
    """Missing CMS helpers leave the upstream RSE-level scope call unchanged."""
    scopes = _patch_tokens(monkeypatch, wlcg=True)
    monkeypatch.delattr("rucio.core.rse.get_read_scope_for_tokens")
    monkeypatch.delattr("rucio.core.rse.get_modify_scope_for_tokens")
    bus = MagicMock()
    tool = RTATransfertool(external_host="rta://prod", bus=bus)
    hop = _hop(src_url=_CMS_SRC, dst_url=_CMS_DST, did_scope="cms")
    tool.submit([hop], {})
    assert all(call[3] is None for call in scopes)


def test_token_mint_failure_surfaces(monkeypatch: pytest.MonkeyPatch) -> None:
    """A missing token is raised and nothing is published."""
    _patch_tokens(monkeypatch, fail_rse="22222222222242228222222222222222")
    bus = MagicMock()
    tool = RTATransfertool(external_host="rta://prod", bus=bus)
    with pytest.raises(RucioException, match="DST_DISK"):
        tool.submit([_hop()], {})
    bus.publish_job.assert_not_called()


def _ago(**delta: float) -> datetime.datetime:
    """Naive UTC timestamp, matching the requests table, this far before now."""
    moment = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(**delta)
    return moment.replace(tzinfo=None)


def _requests(submitted_at: Any) -> dict[str, dict[str, Any]]:
    """One poller group: external id to request id to the request row."""
    return {"transfer-1": {"req-1": {"state": "S", "submitted_at": submitted_at}}}


def _tool_with_window(monkeypatch: pytest.MonkeyPatch, jobs_max_age: Optional[int]) -> tuple[RTATransfertool, MagicMock]:
    """A tool whose bus returns no rta_state record, and a fixed jobs_max_age.

    ``jobs_max_age`` None makes ``from_config`` raise, which must not mark the job lost.
    """
    if jobs_max_age is None:
        def fail() -> RTAConfig:
            raise RTABusError("configuration has no [rta] section")

        monkeypatch.setattr("rucio.transfertool.rta.RTAConfig.from_config", fail)
    else:
        parser = configparser.ConfigParser()
        parser.read_dict({
            "rta": {
                "nats_servers": "nats://127.0.0.1:4222",
                "jobs_max_age": str(jobs_max_age),
            }
        })
        monkeypatch.setattr(
            "rucio.transfertool.rta.RTAConfig.from_config",
            lambda: RTAConfig.from_parser(parser),
        )
    bus = MagicMock()
    bus.kv_get_state.return_value = None
    return RTATransfertool(external_host="rta://prod", bus=bus), bus


def test_bulk_query_reads_state(monkeypatch: pytest.MonkeyPatch) -> None:
    """A stored non-terminal value is an empty report, which the poller leaves submitted."""
    bus = MagicMock()

    def read(transfer_id: str, timeout: Optional[float] = None) -> Optional[bytes]:
        if transfer_id == "missing":
            return None
        return b'{"agent_id":"rta-1","lane":"normal","state":"active","attempt":1,"updated_at":"2026-11-27T09:00:00Z"}'

    bus.kv_get_state.side_effect = read
    tool = RTATransfertool(external_host="rta://prod", bus=bus)
    result = tool.bulk_query({"missing": {"req": {}}, "present": {"req": {}}})
    assert result["missing"] == {}
    assert result["present"] == {}


def test_missing_rta_state_stays_submitted() -> None:
    """A missing rta_state key with no submitted_at is not LOST.

    The poller treats {} as still SUBMITTED. The age cannot be read, so the
    job is not marked lost.
    """
    bus = MagicMock()
    bus.kv_get_state.return_value = None
    tool = RTATransfertool(external_host="rta://prod", bus=bus)
    result = tool.bulk_query({"queued": {"req-1": {"state": "S"}}})
    assert result["queued"] == {}
    assert result["queued"] is not None


def test_missing_state_younger_than_max_age_stays_submitted(monkeypatch: pytest.MonkeyPatch) -> None:
    """A missing rta_state record younger than the default one-day window stays submitted."""
    tool, _bus = _tool_with_window(monkeypatch, 86400)
    result = tool.bulk_query(_requests(_ago(hours=23)))
    assert result["transfer-1"] == {}


def test_missing_state_older_than_max_age_is_lost(monkeypatch: pytest.MonkeyPatch) -> None:
    """A missing rta_state record older than jobs_max_age is None, which the poller marks LOST."""
    tool, _bus = _tool_with_window(monkeypatch, 86400)
    result = tool.bulk_query(_requests(_ago(days=1, minutes=5)))
    assert result["transfer-1"] is None


@pytest.mark.parametrize("configured", [None, 3600])
def test_missing_state_boundary_follows_jobs_max_age(monkeypatch: pytest.MonkeyPatch, configured: Optional[int]) -> None:
    """Exactly jobs_max_age stays submitted. One second older is lost.

    An omitted ``[rta] jobs_max_age`` is the one-day default (86400s). A set
    value replaces it. JetStream keeps a message until its age exceeds MaxAge,
    so a job sitting on the boundary is still queued. The clock is fixed so
    the comparison does not move while the test runs.
    """
    parser = configparser.ConfigParser()
    section = {"nats_servers": "nats://127.0.0.1:4222"}
    if configured is not None:
        section["jobs_max_age"] = str(configured)
    parser.read_dict({"rta": section})
    config = RTAConfig.from_parser(parser)
    window = 86400 if configured is None else configured
    assert config.jobs_max_age == window
    monkeypatch.setattr("rucio.transfertool.rta.RTAConfig.from_config", lambda: config)

    fixed = datetime.datetime(2026, 6, 2, 12, 0, tzinfo=datetime.timezone.utc)

    class _Clock(datetime.datetime):
        """datetime.datetime whose now() is ``fixed``. Instances stay this class."""

        @classmethod
        def now(cls, tz: Optional[datetime.tzinfo] = None) -> "_Clock":
            moment = fixed if tz is not None else fixed.replace(tzinfo=None)
            return cls(
                moment.year,
                moment.month,
                moment.day,
                moment.hour,
                moment.minute,
                moment.second,
                moment.microsecond,
                tzinfo=moment.tzinfo,
            )

    # _as_utc uses isinstance against this module's datetime class. Submitted
    # values have to be that class, or the age is treated as unknown.
    monkeypatch.setattr("rucio.transfertool.rta.datetime.datetime", _Clock)
    bus = MagicMock()
    bus.kv_get_state.return_value = None
    tool = RTATransfertool(external_host="rta://prod", bus=bus)
    exactly = (_Clock.now(datetime.timezone.utc) - datetime.timedelta(seconds=window)).replace(tzinfo=None)
    one_second_over = exactly - datetime.timedelta(seconds=1)
    assert tool.bulk_query(_requests(exactly))["transfer-1"] == {}
    assert tool.bulk_query(_requests(one_second_over))["transfer-1"] is None


def test_stored_state_ignores_submission_age() -> None:
    """A present record stays an empty report even when submitted_at is older than the window."""
    bus = MagicMock()
    bus.kv_get_state.return_value = (
        b'{"agent_id":"rta-1","lane":"normal","state":"active","attempt":1,"updated_at":"2026-11-27T09:00:00Z"}'
    )
    tool = RTATransfertool(external_host="rta://prod", bus=bus)
    result = tool.bulk_query(_requests(_ago(days=3)))
    assert result["transfer-1"] == {}
    assert result["transfer-1"] is not None


def test_missing_state_respects_configured_jobs_max_age(monkeypatch: pytest.MonkeyPatch) -> None:
    """[rta] jobs_max_age replaces the one-day default."""
    tool, _bus = _tool_with_window(monkeypatch, 3600)
    assert tool.bulk_query(_requests(_ago(minutes=30)))["transfer-1"] == {}
    assert tool.bulk_query(_requests(_ago(hours=2)))["transfer-1"] is None


def test_unknown_submission_age_is_not_lost(monkeypatch: pytest.MonkeyPatch) -> None:
    """updated_at, created_at, and a non-datetime submitted_at do not mark the job lost.

    The poller touches updated_at on every SUBMITTED poll, so that column stays
    young for a job whose message is already gone. A sibling request with no
    submitted_at makes the whole transfer's age unknown.
    """
    tool, _bus = _tool_with_window(monkeypatch, 86400)
    old = _ago(days=3)
    young = _ago(hours=1)
    missing_submission = tool.bulk_query({
        "transfer-1": {"req-1": {"state": "S", "updated_at": old, "created_at": old}},
    })
    assert missing_submission["transfer-1"] == {}
    not_a_datetime = tool.bulk_query(_requests("2026-01-01T00:00:00Z"))
    assert not_a_datetime["transfer-1"] == {}
    sibling = tool.bulk_query({
        "transfer-1": {
            "old": {"submitted_at": old},
            "unknown": {"submitted_at": None, "updated_at": old},
        }
    })
    assert sibling["transfer-1"] == {}
    still_queued = tool.bulk_query({
        "transfer-1": {
            "old": {"submitted_at": old},
            "young": {"submitted_at": young},
        }
    })
    assert still_queued["transfer-1"] == {}


def test_unreadable_jobs_max_age_does_not_mark_lost(monkeypatch: pytest.MonkeyPatch) -> None:
    """A configuration that cannot be read leaves an old missing record submitted."""
    tool, _bus = _tool_with_window(monkeypatch, None)
    result = tool.bulk_query(_requests(_ago(days=3)))
    assert result["transfer-1"] == {}


def test_read_errors_ignore_submission_age(monkeypatch: pytest.MonkeyPatch) -> None:
    """A failed or malformed read stays an exception when the job is older than the window."""
    monkeypatch.setattr(
        "rucio.transfertool.rta.RTAConfig.from_config",
        lambda: RTAConfig(nats_servers=["nats://127.0.0.1:4222"], jobs_max_age=86400),
    )
    bus = MagicMock()

    def read(transfer_id: str, timeout: Optional[float] = None) -> Optional[bytes]:
        del timeout
        if transfer_id == "down":
            raise RTABusError("kv down")
        if transfer_id == "bad-json":
            return b"["
        if transfer_id == "not-object":
            return b"1"
        return None

    bus.kv_get_state.side_effect = read
    tool = RTATransfertool(external_host="rta://prod", bus=bus)
    old = {"req-1": {"submitted_at": _ago(days=3)}}
    result = tool.bulk_query({"down": old, "bad-json": old, "not-object": old, "missing": old})
    assert isinstance(result["down"], RTABusError)
    assert isinstance(result["bad-json"], json.JSONDecodeError)
    assert isinstance(result["not-object"], RTABusError)
    assert result["missing"] is None


def test_cancel_puts_a_valid_tombstone() -> None:
    """cancel writes a schema-valid Cancel into rta_cancel."""
    bus = MagicMock()
    bus.put_cancel.return_value = 3
    tool = RTATransfertool(external_host="rta://prod", bus=bus)
    tool.cancel([_REQUEST_ID])
    transfer_id, payload = bus.put_cancel.call_args.args[:2]
    assert transfer_id == _REQUEST_ID
    document = validate_cancel(payload)
    assert document["transfer_id"] == _REQUEST_ID
    assert document["request_id"] == _REQUEST_ID
    assert document["v"] == 1


def test_update_priority_only_logs(caplog: pytest.LogCaptureFixture) -> None:
    """A queued job is not moved between lanes."""
    bus = MagicMock()
    tool = RTATransfertool(external_host="rta://prod", bus=bus, logger=logging.getLogger("rta-test").log)
    with caplog.at_level(logging.INFO, logger="rta-test"):
        tool.update_priority(_REQUEST_ID, 5)
    bus.publish_job.assert_not_called()
    bus.put_cancel.assert_not_called()
    bus.kv_get_state.assert_not_called()
    assert "lane" in caplog.text
    assert _REQUEST_ID in caplog.text


def test_schema_says_msg_id_is_transfer_id() -> None:
    """The vendored job description matches Nats-Msg-Id = transfer_id."""
    job = json.loads((_SCHEMA / "transfer_job.json").read_text(encoding="utf-8"))
    result = json.loads((_SCHEMA / "transfer_result.json").read_text(encoding="utf-8"))
    assert "Nats-Msg-Id equal to transfer_id." in job["description"]
    assert "transfer_id:attempt" not in job["description"]
    transfer_id = job["properties"]["transfer_id"]["description"]
    assert "NATS Msg-Id" in transfer_id
    assert "transfer_id:attempt" not in transfer_id
    assert "transfer_id + ':' + state" in result["description"]
    message = result["$defs"]["transferError"]["properties"]["message"]["description"]
    assert "Destination file exists and overwrite is not enabled" in message


def test_rta_is_registered() -> None:
    """The class is reachable by external name and the RSE attribute exists."""
    from rucio.core.transfer import TRANSFERTOOL_CLASSES_BY_NAME

    assert RseAttr.RTA_ENABLED == "rta_enabled"
    assert TRANSFERTOOL_CLASSES_BY_NAME["rta"] is RTATransfertool
    assert RTATransfertool.external_name == "rta"


def test_empty_path_is_not_an_rta_hop(monkeypatch: pytest.MonkeyPatch) -> None:
    """No hops means there is nothing for rta to submit."""
    monkeypatch.setattr("rucio.transfertool.rta.RTAConfig.from_config", lambda: _config())
    assigned, builder = RTATransfertool.submission_builder_for_path([])
    assert assigned == []
    assert builder is None


def test_not_yet_owned_state_stays_submitted() -> None:
    """A stored rta_state object is not lost, including one that is not yet active.

    The agent writes the key once it claims the job. Until then the key is
    absent and the age check applies. A present object, whatever its state
    string, stays an empty report so the poller leaves the request SUBMITTED.
    """
    bus = MagicMock()
    bus.kv_get_state.return_value = (
        b'{"agent_id":"","lane":"normal","state":"queued","attempt":0,"updated_at":"2026-11-27T09:00:00Z"}'
    )
    tool = RTATransfertool(external_host="rta://prod", bus=bus)
    result = tool.bulk_query(_requests(_ago(days=3)))
    assert result["transfer-1"] == {}
    assert result["transfer-1"] is not None


def test_cancel_writes_one_tombstone_per_id() -> None:
    """Each external id is its own rta_cancel key."""
    bus = MagicMock()
    second = "cccccccccccccccccccccccccccccccc"
    tool = RTATransfertool(external_host="rta://prod", bus=bus)
    tool.cancel([_REQUEST_ID, second])
    assert [call.args[0] for call in bus.put_cancel.call_args_list] == [_REQUEST_ID, second]
    for call in bus.put_cancel.call_args_list:
        document = validate_cancel(call.args[1])
        assert document["transfer_id"] == document["request_id"] == call.args[0]


def test_cancel_timeout_is_transfer_tool_timeout() -> None:
    """A KV write that does not finish is TransferToolTimeout."""
    from rucio.common.exception import TransferToolTimeout
    from rucio.transfertool.rta_bus import RTATimeoutError

    bus = MagicMock()
    bus.put_cancel.side_effect = RTATimeoutError("slow")
    tool = RTATransfertool(external_host="rta://prod", bus=bus)
    with pytest.raises(TransferToolTimeout):
        tool.cancel([_REQUEST_ID])


def test_cancel_bus_error_is_wrong_answer() -> None:
    """A rejected tombstone is TransferToolWrongAnswer and nothing else is written."""
    bus = MagicMock()
    bus.put_cancel.side_effect = RTABusError("rejected")
    tool = RTATransfertool(external_host="rta://prod", bus=bus)
    with pytest.raises(TransferToolWrongAnswer):
        tool.cancel([_REQUEST_ID, "cccccccccccccccccccccccccccccccc"])
    assert bus.put_cancel.call_count == 1
