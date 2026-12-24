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

"""RTA transfer tool.

Submits one WebDAV third-party copy per file. Eligibility is a single davs
hop between two disk RSEs that both have ``rta_enabled`` and ``oidc_support``.
Anything else returns an empty path so the conveyor can hand the transfer to
fts3.

The published TransferJob is validated by :func:`rucio.transfertool.rta_bus.validate_job`.
Source and destination URLs are the PFNs ``DirectTransfer`` already generated:
the finisher matches ``source_url_used`` with ``==``, so those strings are not
rewritten. Checksums are lowercase hex, adler32 padded to 8 characters and md5
to 32. ``Nats-Msg-Id`` is ``transfer_id``.

The exact EEXIST sentence (``Destination file exists and overwrite is not
enabled``) lives in the vendored result schema. This module does not reword it.

:class:`RTATransferStatusReport` reads a TransferResult for the conveyor
receiver. ``CANCELED`` is recorded and acked there. It is not stored as
``FAILED``, because a failed request is retried.
"""

from __future__ import annotations

import datetime
import json
import logging
import re
import threading
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any
from urllib.parse import urlparse

from rucio.common.config import config_get_bool
from rucio.common.constants import RseAttr
from rucio.common.exception import RucioException, TransferToolTimeout, TransferToolWrongAnswer
from rucio.core import rse as rse_core
from rucio.core.oidc import request_token
from rucio.core.request import get_source_rse
from rucio.core.rse import determine_audience_for_rse, determine_scope_for_rse, get_rse_attribute
from rucio.db.sqla.constants import RequestState
from rucio.transfertool.fts3 import (
    FTS_FILE_EXISTS_ERROR_MSG,
    FTS_FILE_EXISTS_ERROR_MSG_LEGACY,
    Fts3TransferStatusReport,
    _pick_fts_checksum,
    _scitags_ids,
    build_job_params,
)
from rucio.transfertool.rta_bus import (
    RTABus,
    RTABusError,
    RTAConfig,
    RTASchemaError,
    RTATimeoutError,
    job_message_id,
    job_subject,
)
from rucio.transfertool.transfertool import TransferStatusReport, Transfertool, TransferToolBuilder

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Sequence

    from sqlalchemy.orm import Session

    from rucio.common.types import LoggerFunction
    from rucio.core.request import DirectTransfer
    from rucio.core.rse import RseData

_CHECKSUM_WIDTH = {
    "adler32": 8,
    "crc32": 8,
    "md5": 32,
    "sha256": 64,
}
_HEX = re.compile(r"^[0-9a-f]+$")
_LANES = ("high", "normal", "low")
_CHECKSUM_MODES = ("none", "source", "target", "both")
_DEFAULT_EXPIRES = datetime.timedelta(hours=12)
_CANCEL_REASON = "request cancelled"
# requests.err_msg is String(4000). The result schema already caps the message.
_ERR_MSG_LIMIT = 4000

_BUS_LOCK = threading.Lock()
_BUS: RTABus | None = None
_WLCG_AUDIENCE_ATTR = "use_wlcg_audience"


def path_scope_for_rta_token(
    rse_id: str,
    scopes: list[str],
    file_url: str | None,
    rws: Any,
    logger: "LoggerFunction" = logging.log,
) -> str | None:
    """
    Return a CMS file path for token scopes, or None to keep the RSE prefix.

    Path scopes are used only when the RSE has ``use_wlcg_audience`` and the
    CMS helpers can derive a path from ``file_url``. Any other case returns
    None so the caller requests the upstream RSE-level scopes.

    :param rse_id: RSE whose attributes decide the token shape.
    :param scopes: Storage scopes. ``storage.modify`` selects the write helper.
    :param file_url: Source or destination PFN.
    :param rws: Request metadata passed to the write helper.
    :param logger: Logger passed to the write helper.
    :returns: A path beginning with ``/``, or None.
    """
    if not file_url:
        return None
    try:
        wlcg = get_rse_attribute(rse_id, _WLCG_AUDIENCE_ATTR)
    except Exception:
        logger(logging.DEBUG, "RTA could not read %s for RSE %s", _WLCG_AUDIENCE_ATTR, rse_id, exc_info=True)
        return None
    if not wlcg:
        return None
    # CMS helpers key off a ``store`` path component. Any other URL keeps
    # the upstream RSE-level scopes.
    if "store" not in urlparse(file_url).path.split("/"):
        return None
    read_helper = getattr(rse_core, "get_read_scope_for_tokens", None)
    modify_helper = getattr(rse_core, "get_modify_scope_for_tokens", None)
    if not callable(read_helper) or not callable(modify_helper):
        return None
    try:
        if "storage.modify" in scopes:
            file_path = modify_helper(file_url, rws, logger)
        else:
            file_path = read_helper(file_url, rws, logger)
    except Exception:
        logger(logging.WARNING, "RTA path scope helper failed for RSE %s", rse_id, exc_info=True)
        return None
    if not isinstance(file_path, str) or not file_path.startswith("/"):
        return None
    return file_path


def scope_claim_for_rta_token(
    rse_id: str,
    scopes: list[str],
    extra_scopes: list[str],
    file_url: str | None = None,
    rws: Any = None,
    logger: "LoggerFunction" = logging.log,
) -> str:
    """
    Build the token scope claim for one RTA endpoint.

    :returns: The claim from :func:`determine_scope_for_rse`.
    """
    file_path = path_scope_for_rta_token(rse_id, scopes, file_url, rws, logger=logger)
    if file_path is None:
        return determine_scope_for_rse(rse_id, scopes=scopes, extra_scopes=extra_scopes)
    return determine_scope_for_rse(rse_id, scopes=scopes, extra_scopes=extra_scopes, file_path=file_path)


def lane_for(
    priority: int | None,
    activity: str,
    lane_by_activity: str | None = None,
    logger: "LoggerFunction" = logging.log,
) -> str:
    """
    Choose ``high``, ``normal``, or ``low``.

    The priority bands match the Rucio scale used for FTS: 4 and above are
    ``high``, 3 is ``normal``, and 2 and below are ``low``. A missing priority
    is 3. ``lane_by_activity`` is a JSON object of activity name to lane and
    overrides the band. An unusable map is ignored.

    :param priority: Request priority. Higher is more urgent.
    :param activity: Request activity, for example ``Production Input``.
    :param lane_by_activity: ``[rta] lane_by_activity`` value, or None.
    :param logger: Logger used when the map cannot be read.
    :returns: The lane placed in the job subject.
    """
    override = _activity_lane(activity, lane_by_activity, logger)
    if override is not None:
        return override
    return _lane_for_priority(priority)


def _lane_for_priority(priority: int | None) -> str:
    """Map a Rucio priority onto a lane. Missing and non-integers use normal."""
    if isinstance(priority, bool) or not isinstance(priority, int):
        return "normal"
    if priority >= 4:
        return "high"
    if priority <= 2:
        return "low"
    return "normal"


def _activity_lane(activity: str, raw: str | None, logger: "LoggerFunction") -> str | None:
    """Return the configured lane for ``activity``, or None when it does not apply."""
    if not raw:
        return None
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        logger(logging.WARNING, "RTA lane_by_activity is not JSON and will be ignored")
        return None
    if not isinstance(parsed, dict):
        logger(logging.WARNING, "RTA lane_by_activity must be a JSON object")
        return None
    lane = parsed.get(activity)
    if lane in _LANES:
        return str(lane)
    if lane is not None:
        logger(logging.WARNING, "RTA lane_by_activity has an unknown lane for %s", activity)
    return None


def _normalize_checksum(name: str, value: str) -> str | None:
    """
    Return lowercase hex of the schema width, or None.

    Shorter hex is zero-padded on the left so an adler32 of ``abc`` becomes
    ``00000abc``. Values that are not hex, or that are already wider than the
    schema, are dropped.
    """
    width = _CHECKSUM_WIDTH.get(name)
    if width is None:
        return None
    text = value.strip().lower()
    if _HEX.fullmatch(text) is None or len(text) > width:
        return None
    return text.zfill(width)


def _stamp(moment: datetime.datetime) -> str:
    """Format an instant as RFC 3339 UTC with a ``Z`` suffix and no fraction."""
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=datetime.timezone.utc)
    return moment.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _as_utc(value: Any) -> datetime.datetime | None:
    """Return ``value`` as an aware UTC datetime, or None when it is not a datetime.

    The requests table stores naive UTC. A naive value is treated as UTC.
    """
    if not isinstance(value, datetime.datetime):
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=datetime.timezone.utc)
    return value.astimezone(datetime.timezone.utc)


def _submission_time(requests: Mapping[str, Any]) -> datetime.datetime | None:
    """Return the latest ``submitted_at`` in ``requests``, or None when the age is unknown.

    The poller passes ``{request_id: request}`` from the requests table.
    ``submitted_at`` is written when the conveyor moves the request to
    SUBMITTING and again when ``submit`` returns, so it is the time the job
    was published. ``updated_at`` is not that time: ``touch_transfer`` rewrites
    it on every poll of a SUBMITTED request, and the poller does that after
    each ``bulk_query``. ``created_at`` is when the request was queued, which
    can be long before the job was published.

    Every request in the group has to carry a datetime. One missing or
    unusable value makes the age unknown, and the latest value is the age
    when they all parse, so a younger sibling is not marked lost with an
    older one.
    """
    if not requests:
        return None
    latest: datetime.datetime | None = None
    for request in requests.values():
        if not isinstance(request, Mapping):
            return None
        moment = _as_utc(request.get("submitted_at"))
        if moment is None:
            return None
        if latest is None or moment > latest:
            latest = moment
    return latest


def _job_priority(priority: int | None) -> int:
    """Return a non-negative integer priority for the job document."""
    if isinstance(priority, bool) or not isinstance(priority, int):
        return 3
    if priority < 0:
        return 0
    return priority


def get_rta_bus() -> RTABus:
    """
    Return the process-wide bus, connecting on first use.

    :returns: A started :class:`RTABus`.
    :raises RTABusError: ``[rta]`` configuration is missing or invalid.
    :raises RTATimeoutError: The connection did not complete in time.
    """
    global _BUS
    with _BUS_LOCK:
        if _BUS is None:
            config = RTAConfig.from_config()
            bus = RTABus(config)
            bus.start()
            _BUS = bus
        return _BUS


class RTATransfertool(Transfertool):
    """
    Submit HTTPS/WebDAV third-party copies to RTA over NATS.

    ``external_host`` is ``rta://<cluster_name>``. One submit call publishes
    one TransferJob and returns its ``transfer_id``, which Rucio stores as
    ``external_id``. That id is the request id. Each retry is a new request
    id, so a repeated submit of the same request is deduplicated by
    ``Nats-Msg-Id``.
    """

    external_name = "rta"
    supported_schemes = {"davs"}
    required_rse_attrs = (RseAttr.RTA_ENABLED, RseAttr.OIDC_SUPPORT)

    def __init__(
        self,
        external_host: str,
        logger: "LoggerFunction" = logging.log,
        lane_by_activity: str | None = None,
        bus: RTABus | None = None,
    ) -> None:
        """
        :param external_host: ``rta://<cluster_name>``.
        :param logger: Logger passed through from the conveyor.
        :param lane_by_activity: JSON activity map from ``[rta]``. None uses priority only.
        :param bus: Open bus. None connects via :func:`get_rta_bus` on first use.
        """
        super().__init__(external_host, logger)
        self._lane_by_activity = lane_by_activity
        self._bus = bus

    @classmethod
    def can_perform_transfer(cls, source_rse: "RseData", dest_rse: "RseData") -> bool:
        """True when both RSEs are non-tape and have RTA and OIDC enabled."""
        return cls._rse_eligible(source_rse) and cls._rse_eligible(dest_rse)

    @classmethod
    def _rse_eligible(cls, rse: "RseData") -> bool:
        """True when the RSE is a non-tape RSE with RTA and OIDC enabled."""
        try:
            attributes = rse.attributes
            tape = rse.is_tape()
        except ValueError:
            return False
        if tape:
            return False
        if attributes.get(RseAttr.RTA_ENABLED) is not True:
            return False
        if attributes.get(RseAttr.OIDC_SUPPORT) is not True:
            return False
        return True

    @classmethod
    def _hop_eligible(cls, hop: "DirectTransfer") -> bool:
        """True when every endpoint of the hop is davs and :meth:`_rse_eligible`."""
        if not hop.sources:
            return False
        for source in hop.sources:
            if source.scheme != "davs" or not cls._rse_eligible(source.rse):
                return False
        if hop.dst.scheme != "davs" or not cls._rse_eligible(hop.dst.rse):
            return False
        return True

    @classmethod
    def _subject_tokens_ok(cls, hop: "DirectTransfer") -> bool:
        """
        True when the VO and every RSE name can sit in a NATS subject.

        ``job_subject`` rejects anything outside ``^[A-Za-z0-9_-]+$``. A dotted
        VO or RSE name must not be accepted here: the conveyor would keep
        retrying this tool, and ``publish_job`` would reject the subject after
        the tokens had already been minted.
        """
        scope = hop.rws.scope
        vo = scope.vo if scope is not None and scope.vo else "def"
        names = [hop.dst.rse.name, *(source.rse.name for source in hop.sources)]
        try:
            for name in names:
                job_subject("normal", vo, name)
        except RTABusError:
            return False
        return True

    @classmethod
    def submission_builder_for_path(
        cls,
        transfer_path: "list[DirectTransfer]",
        logger: "LoggerFunction" = logging.log,
    ) -> "tuple[list[DirectTransfer], TransferToolBuilder | None]":
        """
        Accept the first hop when it is an eligible davs disk-to-disk copy.

        Later hops are left for the conveyor. An ineligible first hop returns
        ``([], None)`` so the next configured transfertool, usually fts3, can
        take the path.

        :param transfer_path: Candidate hops, source to destination.
        :param logger: Logger passed through from the conveyor.
        :returns: The first hop and a builder, or an empty path.
        """
        if not transfer_path:
            return [], None
        hop = transfer_path[0]
        if not cls._hop_eligible(hop) or not cls._subject_tokens_ok(hop):
            logger(logging.INFO, "RTATransfertool cannot submit %s", hop)
            return [], None
        try:
            config = RTAConfig.from_config()
        except RTABusError:
            logger(logging.ERROR, "RTATransfertool has no usable [rta] configuration", exc_info=True)
            return [], None
        if len(transfer_path) > 1:
            logger(
                logging.INFO,
                "RTATransfertool submits only the first hop of %s",
                [str(item) for item in transfer_path],
            )
        return [hop], TransferToolBuilder(
            cls,
            external_host="rta://%s" % config.cluster_name,
            lane_by_activity=config.lane_by_activity,
        )

    def group_into_submit_jobs(self, transfer_paths: "Iterable[list[DirectTransfer]]") -> list[dict[str, Any]]:
        """
        Return one job per file.

        :param transfer_paths: Paths already reduced to the hop this tool submits.
        :returns: Jobs of the form ``{"transfers": [hop], "job_params": {}}``.
        """
        jobs = []
        for path in transfer_paths:
            if not path:
                continue
            jobs.append({"transfers": [path[0]], "job_params": {}})
        return jobs

    def _bus_or_default(self) -> RTABus:
        """Return the injected bus, or the process-wide one."""
        if self._bus is not None:
            return self._bus
        return get_rta_bus()

    def _mint(
        self,
        rse_id: str,
        rse_name: str,
        scopes: list[str],
        file_url: str | None = None,
        rws: Any = None,
    ) -> str:
        """
        Mint one bearer token. The scopes match FTS, including ``storage.read``
        on the destination so a StoRM stat succeeds.

        When the RSE sets ``use_wlcg_audience``, the audience is the WLCG
        audience and the storage scopes are bound to the CMS file path.
        Otherwise the audience and scopes stay the upstream RSE-level values.

        :param rse_id: RSE id passed to the audience and scope helpers.
        :param rse_name: Used in the error when minting returns nothing.
        :param scopes: Storage scopes, without ``offline_access``.
        :param file_url: PFN used to derive a CMS path scope.
        :param rws: Request metadata used by the CMS write helper.
        :returns: The access token. It is not logged.
        :raises RucioException: The token endpoint returned nothing.
        """
        audience = determine_audience_for_rse(rse_id)
        scope = scope_claim_for_rta_token(
            rse_id,
            scopes,
            ["offline_access"],
            file_url=file_url,
            rws=rws,
            logger=self.logger,
        )
        token = request_token(audience, scope)
        if not token:
            raise RucioException("Failed to mint an RTA token for RSE %s" % rse_name)
        return token

    def _checksum_options(self, transfer: "DirectTransfer", mode: str) -> tuple[str, str, dict[str, str]]:
        """
        Reuse the FTS checksum strategy and the picked algorithm.

        :param transfer: The single hop being submitted.
        :param mode: ``verify_checksum`` from :func:`build_job_params`.
        :returns: ``checksum_mode``, ``checksum_algo``, and the normalized map.
        """
        if mode not in _CHECKSUM_MODES:
            mode = "none"
        picked = _pick_fts_checksum(transfer, path_strategy=mode) if mode != "none" else None
        if not picked or ":" not in picked:
            return "none", "adler32", {}
        algo = picked.split(":", 1)[0].lower()
        checksums: dict[str, str] = {}
        for name in _CHECKSUM_WIDTH:
            raw = getattr(transfer.rws, name, None)
            if not isinstance(raw, str) or not raw:
                continue
            normalized = _normalize_checksum(name, raw)
            if normalized is not None:
                checksums[name] = normalized
        if algo not in checksums:
            return "none", "adler32", {}
        return mode, algo, checksums

    def _scitag(self, activity: str) -> int:
        """Return the SciTag flow label, or 0 when packet marking has no ids."""
        exp_id, activity_ids = _scitags_ids(logger=self.logger)
        if not isinstance(exp_id, int):
            return 0
        activity_id = activity_ids.get(activity)
        if not isinstance(activity_id, int):
            return 0
        value = (exp_id << 6) | activity_id
        if value < 0 or value > 65535:
            return 0
        return value

    def _build_job(self, transfer: "DirectTransfer") -> tuple[dict[str, Any], str, str]:
        """
        Build one TransferJob, its subject, and its ``Nats-Msg-Id``.

        URLs are the values ``source_url`` and ``dest_url`` return. They are
        not parsed or rewritten.

        :param transfer: The file to submit.
        :returns: The job document, the subject, and ``transfer_id``.
        :raises RucioException: The hop has no request id or no sources, or a token is missing.
        """
        request_id = transfer.rws.request_id
        if not isinstance(request_id, str) or not request_id:
            raise RucioException("RTA submit requires a request id")
        if not transfer.sources:
            raise RucioException("No sources defined")

        attempt = transfer.rws.retry_count
        if isinstance(attempt, bool) or not isinstance(attempt, int) or attempt < 0:
            attempt = 0
        priority = _job_priority(transfer.rws.priority)
        activity = str(transfer.rws.activity)
        lane = lane_for(transfer.rws.priority, activity, self._lane_by_activity, logger=self.logger)
        scope = transfer.rws.scope
        vo = scope.vo if scope is not None and scope.vo else "def"
        scope_name = scope.external if scope is not None and scope.external else str(scope)
        # Reject a VO or RSE name that cannot be a subject token before minting.
        # submission_builder_for_path already returns [] for these hops so fts3
        # can take them. This is the backstop when submit is called directly.
        dst_name = transfer.dst.rse.name
        subject = job_subject(lane, vo, dst_name)
        for source in transfer.sources:
            job_subject(lane, vo, source.rse.name)
        msg_id = job_message_id(request_id)
        created = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0)
        lifetime = transfer.rws.attributes.get("lifetime")
        if isinstance(lifetime, bool) or not isinstance(lifetime, int) or lifetime <= 0:
            expires = created + _DEFAULT_EXPIRES
        else:
            expires = created + datetime.timedelta(seconds=lifetime)

        params = build_job_params([transfer], logger=self.logger)
        mode, algo, checksums = self._checksum_options(transfer, str(params.get("verify_checksum") or "none"))
        sources = []
        for source in transfer.sources:
            sources.append(
                {
                    "url": transfer.source_url(source),
                    "rse": source.rse.name,
                    "rse_id": source.rse.id,
                    "token": self._mint(
                        source.rse.id,
                        source.rse.name,
                        ["storage.read"],
                        file_url=transfer.source_url(source),
                        rws=transfer.rws,
                    ),
                }
            )
        destination = {
            "url": transfer.dest_url,
            "rse": transfer.dst.rse.name,
            "rse_id": transfer.dst.rse.id,
            "token": self._mint(
                transfer.dst.rse.id,
                transfer.dst.rse.name,
                ["storage.modify", "storage.read"],
                file_url=transfer.dest_url,
                rws=transfer.rws,
            ),
        }
        job = {
            "v": 1,
            "transfer_id": request_id,
            "request_id": request_id,
            "attempt": attempt,
            "vo": vo,
            "activity": activity,
            "priority": priority,
            "lane": lane,
            "created_at": _stamp(created),
            "expires_at": _stamp(expires),
            "sources": sources,
            "destination": destination,
            "file": {
                "scope": scope_name,
                "name": transfer.rws.name,
                "size": int(transfer.rws.byte_count or 0),
                "checksums": checksums,
            },
            "options": {
                "checksum_mode": mode,
                "checksum_algo": algo,
                "overwrite": bool(params.get("overwrite", True)),
                "strict_copy": bool(params.get("strict_copy", False)),
                "create_parent": True,
                "cleanup_on_failure": True,
                "copy_mode": "pull",
                "fallback_push": False,
                "streams": 1,
                "timeout_s": 0,
                "scitag": self._scitag(activity),
                "ip_preference": "v4" if params.get("ipv4") else "any",
            },
            "metadata": {},
        }
        return job, subject, msg_id

    def submit(
        self,
        transfers: "Iterable[DirectTransfer]",
        job_params: dict[str, str],
        timeout: int | None = None,
    ) -> str:
        """
        Publish one TransferJob and return its transfer id.

        :param transfers: Exactly one hop. Grouping guarantees that.
        :param job_params: Unused. Checksum, overwrite, and scitag are computed here.
        :param timeout: Seconds to wait for the PubAck.
        :returns: ``transfer_id``, stored by Rucio as ``external_id``.
        :raises RucioException: The job is not one file, or a token could not be minted.
        :raises TransferToolTimeout: The PubAck did not arrive in time.
        :raises TransferToolWrongAnswer: The bus rejected the job.
        """
        del job_params  # parameters are derived per file, not from the FTS bulk group
        files = list(transfers)
        if len(files) != 1:
            raise RucioException("RTATransfertool submits one file per job")
        limit = None if timeout is None else float(timeout)
        try:
            job, subject, msg_id = self._build_job(files[0])
            payload = json.dumps(job).encode("utf-8")
            self.logger(logging.INFO, "Publishing RTA job %s on %s", job["transfer_id"], subject)
            ack = self._bus_or_default().publish_job(subject, payload, msg_id, timeout=limit)
        except RTATimeoutError as error:
            raise TransferToolTimeout(error) from error
        except (RTASchemaError, RTABusError) as error:
            raise TransferToolWrongAnswer(error) from error
        if ack.duplicate:
            self.logger(logging.INFO, "RTA job %s was already published", job["transfer_id"])
        return str(job["transfer_id"])

    def _jobs_max_age(self) -> datetime.timedelta | None:
        """Return ``[rta] jobs_max_age``, or None when the configuration cannot be read.

        None tells the caller to leave the job submitted. An unreadable window
        must not mark every missing record lost.
        """
        try:
            seconds = RTAConfig.from_config().jobs_max_age
        except RTABusError as error:
            self.logger(
                logging.WARNING,
                "RTA jobs_max_age cannot be read (%s); a missing rta_state record stays submitted",
                error,
            )
            return None
        return datetime.timedelta(seconds=seconds)

    def _response_for_missing_state(
        self,
        transfer_id: str,
        requests: Mapping[str, Any],
        jobs_window: "Callable[[], datetime.timedelta | None]",
    ) -> dict[str, Any] | None:
        """Return None when a missing ``rta_state`` record is older than the stream MaxAge.

        ``jobs_window`` is a zero-argument callable that returns the configured
        window. It is called only after a submission time is found, so a poll
        of requests with no ``submitted_at`` does not read configuration.

        :param transfer_id: External id, which is the ``rta_state`` key.
        :param requests: ``{request_id: request}`` for that external id.
        :param jobs_window: Callable returning the MaxAge, or None when it is unreadable.
        :returns: ``None`` when the job is older than the window, otherwise ``{}``.
        """
        submitted = _submission_time(requests)
        if submitted is None:
            return {}
        max_age = jobs_window()
        if max_age is None:
            return {}
        age = datetime.datetime.now(datetime.timezone.utc) - submitted
        if age > max_age:
            self.logger(
                logging.INFO,
                "RTA transfer %s has no rta_state record and submitted_at %s is older than jobs_max_age (%s seconds)",
                transfer_id,
                _stamp(submitted),
                int(max_age.total_seconds()),
            )
            return None
        return {}

    def bulk_query(
        self,
        requests_by_eid: "Mapping[str, Mapping[str, Any]]",
        timeout: int | None = None,
    ) -> dict[str, Any]:
        """
        Read ``rta_state`` for each transfer id.

        The agent writes ``rta_state`` only after it claims the job, and
        ``RTA_JOBS`` drops a message after its MaxAge. A missing key on a job
        younger than ``[rta] jobs_max_age`` (default 1 day) is still queued:
        this returns ``{}`` and the poller leaves the request ``SUBMITTED``.
        A missing key older than that window returns ``None``. The poller
        treats ``None`` as lost and calls ``mark_transfer_lost``, and the
        finisher retries a LOST request while ``retry_count`` is below 3.

        The age is ``submitted_at`` on the request dicts in
        ``requests_by_eid``. That column is set when the job is submitted.
        ``updated_at`` is the last poll, because the poller calls
        ``touch_transfer`` for every SUBMITTED request it queries, so a lost
        job would stay younger than the window forever. ``created_at`` is
        when the request was queued, which can be days before it was
        published. A missing or unusable ``submitted_at``, or an unreadable
        ``jobs_max_age``, returns ``{}`` so the job is not marked lost. A job
        exactly ``jobs_max_age`` old is not older than the window, so it stays
        submitted: the stream keeps a message until its age exceeds MaxAge.

        A stored object, a read error, and a malformed value are unchanged.
        A JSON object returns ``{}``. A failed read or a value that is not a
        JSON object returns the exception. Terminal ``DONE`` / ``FAILED`` /
        ``CANCELED`` updates arrive on the results stream, not through this
        poll. ``CANCELED`` must not be mapped to ``FAILED`` here.

        :param requests_by_eid: ``{external_id: {request_id: request}}``.
            Each request may carry ``submitted_at`` from the requests table.
        :param timeout: Seconds to wait for each KV read.
        :returns: ``{}`` when the key is absent and the job is not older than
            ``jobs_max_age``, ``None`` when it is absent and older, ``{}`` for
            a stored object, or the exception when the read fails.
        """
        limit = None if timeout is None else float(timeout)
        bus = self._bus_or_default()
        responses: dict[str, Any] = {}
        window: datetime.timedelta | None = None
        window_known = False

        def jobs_window() -> datetime.timedelta | None:
            nonlocal window, window_known
            if not window_known:
                window = self._jobs_max_age()
                window_known = True
            return window

        for transfer_id, requests in requests_by_eid.items():
            try:
                payload = bus.kv_get_state(transfer_id, timeout=limit)
            except RTABusError as error:
                responses[transfer_id] = error
                continue
            if payload is None:
                responses[transfer_id] = self._response_for_missing_state(transfer_id, requests, jobs_window)
                continue
            try:
                document = json.loads(payload)
            except json.JSONDecodeError as error:
                responses[transfer_id] = error
                continue
            if not isinstance(document, dict):
                responses[transfer_id] = RTABusError("rta_state value is not an object")
                continue
            responses[transfer_id] = {}
        return responses

    def cancel(self, transfer_ids: "Sequence[str]", timeout: int | None = None) -> None:
        """
        Write one Cancel tombstone per id into ``rta_cancel``.

        ``transfer_id`` is the request id, so both schema fields carry it.

        :param transfer_ids: External ids returned by :meth:`submit`.
        :param timeout: Seconds to wait for each KV write.
        :raises TransferToolTimeout: A write did not finish in time.
        :raises TransferToolWrongAnswer: The bus rejected the tombstone.
        """
        limit = None if timeout is None else float(timeout)
        bus = self._bus_or_default()
        issued_at = _stamp(datetime.datetime.now(datetime.timezone.utc))
        for transfer_id in transfer_ids:
            document = {
                "v": 1,
                "transfer_id": transfer_id,
                "request_id": transfer_id,
                "reason": _CANCEL_REASON,
                "issued_at": issued_at,
            }
            payload = json.dumps(document).encode("utf-8")
            self.logger(logging.INFO, "Cancelling RTA transfer %s", transfer_id)
            try:
                bus.put_cancel(transfer_id, payload, timeout=limit)
            except RTATimeoutError as error:
                raise TransferToolTimeout(error) from error
            except (RTASchemaError, RTABusError) as error:
                raise TransferToolWrongAnswer(error) from error

    def update_priority(self, transfer_id: str, priority: int, timeout: int | None = None) -> None:
        """
        Log that a queued job keeps the lane it was submitted on.

        A later submission uses the new priority. Moving a job that is already
        on a lane would mean cancelling and resubmitting, which is out of scope.

        :param transfer_id: External id of the queued job.
        :param priority: The priority Rucio would use for a new submission.
        :param timeout: Unused. The bus is not called.
        """
        del timeout
        self.logger(
            logging.INFO,
            "RTA transfer %s stays in its queued lane; priority %s applies to jobs submitted from now on",
            transfer_id,
            priority,
        )


def _parse_stamp(value: Any) -> datetime.datetime | None:
    """Return ``value`` as a naive UTC datetime, or None when it is not a stamp.

    The requests table stores naive UTC. An aware value is converted to UTC
    and the timezone is dropped. ``Z`` is accepted on Python 3.9.
    """
    if not isinstance(value, str) or not value:
        return None
    text = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        moment = datetime.datetime.fromisoformat(text)
    except ValueError:
        return None
    if moment.tzinfo is None:
        return moment
    return moment.astimezone(datetime.timezone.utc).replace(tzinfo=None)


def _reason_text(error: Any) -> str | None:
    """Return the result error message unchanged, capped at the err_msg column.

    The receiver must not prepend ``TRANSFER_FAILED:``. The schema message is
    already the FTS-shaped sentence stored in ``requests.err_msg``.
    """
    if not isinstance(error, dict):
        return None
    message = error.get("message")
    if not isinstance(message, str) or not message:
        return None
    return message[:_ERR_MSG_LIMIT]


def _error_code(error: Any) -> str | None:
    """Return ``error.code`` when it is a string."""
    if isinstance(error, dict) and isinstance(error.get("code"), str):
        return error["code"]
    return None


def _dst_file_for_fts(dst_file: Any) -> dict[str, Any]:
    """Map a result ``dst_file`` onto the keys the FTS overwrite helpers read.

    The wire field is ``size``. ``_dst_file_set_and_file_correct`` and
    ``_dst_file_set_and_file_corrupted`` read ``file_size``.
    """
    if not isinstance(dst_file, dict):
        return {}
    return {
        "file_size": dst_file.get("size"),
        "checksum_type": dst_file.get("checksum_type") or "",
        "checksum_value": dst_file.get("checksum_value"),
    }


def _attribute_dict(request: Mapping[str, Any]) -> dict[str, Any]:
    """Return a copy of the request attributes, or an empty dict."""
    raw = request.get("attributes") or {}
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except json.JSONDecodeError:
            return {}
    if not isinstance(raw, dict):
        return {}
    return dict(raw)


class RTATransferStatusReport(TransferStatusReport):
    """
    Map one TransferResult onto the request columns and the Hermes message.

    ``DONE`` and ``FAILED`` update a request that is still ``SUBMITTED`` and
    whose ``external_id`` is this result's ``transfer_id``. ``EEXIST`` with a
    ``dst_file`` whose size and checksum match the request is ``DONE``.
    ``CANCELED`` is the outcome of a Rucio-initiated cancel. It is not stored
    as ``FAILED``, because ``should_retry_request`` retries every failed
    request and the cancel path has already archived this one.

    A result for any other request is ignored. ``disposition`` says which:

    * ``update`` — the request columns should change
    * ``canceled`` — recorded, and left unchanged
    * ``stale`` — ``transfer_id`` is not ``external_id``
    * ``not_submitted`` — the request already left ``SUBMITTED``
    * ``missing`` — no request with this id
    """

    supported_db_fields = [
        "state",
        "external_id",
        "started_at",
        "transferred_at",
        "staging_started_at",
        "staging_finished_at",
        "source_rse_id",
        "err_msg",
        "attributes",
    ]

    def __init__(
        self,
        request_id: str,
        result: Mapping[str, Any],
        external_host: str | None = None,
        request: dict[str, Any] | None = None,
    ) -> None:
        """
        :param request_id: Rucio request id from the result.
        :param result: A TransferResult object. The bus has already validated it.
        :param external_host: ``rta://<cluster>`` when the caller knows it.
            Otherwise the request row supplies it.
        :param request: Request row, when the caller already loaded it.
        """
        super().__init__(request_id, request=request)
        self._result = result
        self.external_host = external_host
        transfer_id = result.get("transfer_id")
        self._transfer_id = transfer_id if isinstance(transfer_id, str) else ""
        wire_state = result.get("state")
        self._wire_state = wire_state if isinstance(wire_state, str) else ""
        self.disposition = "uninitialized"
        self._reason: str | None = None
        self._src_url: str | None = None
        self._dst_url: str | None = None
        self._src_rse: str | None = None
        self._dst_rse: str | None = None
        self._bytes: int | None = None
        self.external_id = None
        self.started_at = None
        self.transferred_at = None
        self.staging_started_at = None
        self.staging_finished_at = None
        self.source_rse_id = None
        self.err_msg = None
        self.attributes = None

    def __str__(self) -> str:
        return "RTA transfer %s request %s %s" % (self._transfer_id, self.request_id, self._wire_state)

    @property
    def transferred_bytes(self) -> int | None:
        """Byte count from the result, when it was an integer."""
        return self._bytes

    def initialize(self, session: "Session", logger: "LoggerFunction" = logging.log) -> None:
        """Fill the request columns from the result, or mark the result ignored."""
        request = self.request(session)
        if not request:
            self.disposition = "missing"
            logger(
                logging.WARNING,
                "%s: no request with this id in the database. Skipping. external_id: %s",
                self.request_id,
                self._transfer_id,
            )
            return
        if request.get("state") != RequestState.SUBMITTED:
            self.disposition = "not_submitted"
            logger(
                logging.DEBUG,
                "Request %s is %s, not SUBMITTED; dropping RTA result %s",
                self.request_id,
                request.get("state"),
                self._wire_state,
            )
            return
        if request.get("external_id") != self._transfer_id:
            self.disposition = "stale"
            logger(
                logging.WARNING,
                "Response %s with transfer id %s is different from the request transfer id %s, will not update",
                self.request_id,
                self._transfer_id,
                request.get("external_id"),
            )
            return

        self.external_host = self.external_host or request.get("external_host") or "rta://"
        error = self._result.get("error")
        reason = _reason_text(error)
        dst_file = _dst_file_for_fts(self._result.get("dst_file"))
        source_url = self._result.get("source_url_used")
        self._src_url = source_url if isinstance(source_url, str) else None
        dest_url = request.get("dest_url")
        self._dst_url = dest_url if isinstance(dest_url, str) else None
        dest_rse = request.get("dest_rse")
        self._dst_rse = dest_rse if isinstance(dest_rse, str) else None
        reported_bytes = self._result.get("bytes")
        if isinstance(reported_bytes, bool) or not isinstance(reported_bytes, int):
            self._bytes = None
        else:
            self._bytes = reported_bytes

        if self._wire_state == "CANCELED":
            self.disposition = "canceled"
            self._reason = None
            logger(
                logging.INFO,
                "Recorded RTA cancel for request %s transfer %s; the cancel path already owns the request",
                self.request_id,
                self._transfer_id,
            )
            return

        new_state: RequestState | None = None
        if self._wire_state == "DONE":
            new_state = RequestState.DONE
        elif self._wire_state == "FAILED":
            if _error_code(error) == "EEXIST" and Fts3TransferStatusReport._dst_file_set_and_file_correct(request, dst_file):
                new_state = RequestState.DONE
                logger(
                    logging.INFO,
                    "RTA EEXIST for %s matches the destination file; marking DONE",
                    self.request_id,
                )
            else:
                new_state = RequestState.FAILED
        if new_state is None:
            self.disposition = "ignored"
            logger(logging.WARNING, "RTA result for %s has no usable state %s", self.request_id, self._wire_state)
            return

        src_name, src_id = self._used_source(request, session, logger)
        self._reason = reason
        self._src_rse = src_name
        self.state = new_state
        self.external_id = self._transfer_id
        self.started_at = _parse_stamp(self._result.get("started_at"))
        self.transferred_at = _parse_stamp(self._result.get("finished_at"))
        self.staging_started_at = None
        self.staging_finished_at = None
        self.source_rse_id = src_id
        if new_state == RequestState.FAILED:
            self.err_msg = reason
            self.attributes = self._overwrite_corrupted(request, reason, dst_file, session)
        else:
            self.err_msg = None
            self.attributes = None
        self.disposition = "update"

    def get_monitor_msg_fields(self, session: "Session", logger: "LoggerFunction" = logging.log) -> dict[str, Any]:
        """Return the Hermes fields for this result.

        ``reason`` is the result message with nothing prepended. ``bytes`` is
        the result byte count. The source RSE is the one whose URL was used.
        """
        self.ensure_initialized(session, logger)
        fields: dict[str, Any] = {
            "transfer_link": "%s/%s" % (self.external_host or "rta://", self._transfer_id),
            "reason": self._reason,
            "src-type": "DISK",
            "src-rse": self._src_rse,
            "src-url": self._src_url,
            "dst-type": "DISK",
            "dst-rse": self._dst_rse,
            "dst-url": self._dst_url,
            "started_at": self.started_at,
            "transferred_at": self.transferred_at,
        }
        if self._bytes is not None:
            fields["bytes"] = self._bytes
            fields["file-size"] = self._bytes
        return fields

    def _used_source(
        self,
        request: Mapping[str, Any],
        session: "Session",
        logger: "LoggerFunction",
    ) -> tuple[str | None, Any]:
        """Return the source RSE name and id the agent actually copied from."""
        if self._src_url:
            name, rse_id = get_source_rse(self.request_id, self._src_url, session=session, logger=logger)
            if name and rse_id:
                logger(logging.DEBUG, "RTA used source RSE %s for %s", name, self._src_url)
                return name, rse_id
        fallback_name = request.get("source_rse")
        name = fallback_name if isinstance(fallback_name, str) else None
        return name, request.get("source_rse_id")

    def _overwrite_corrupted(
        self,
        request: Mapping[str, Any],
        reason: str | None,
        dst_file: Mapping[str, Any],
        session: "Session",
    ) -> dict[str, Any] | None:
        """Set ``overwrite`` when a failed EEXIST left a corrupted destination file.

        This follows the FTS receiver: the attribute is set only when
        ``transfers.overwrite_corrupted_files`` is on and the reported file
        does not match the request size or checksum.
        """
        if not reason or not any(text in reason for text in (FTS_FILE_EXISTS_ERROR_MSG, FTS_FILE_EXISTS_ERROR_MSG_LEGACY)):
            return None
        if not Fts3TransferStatusReport._dst_file_set_and_file_corrupted(request, dict(dst_file)):
            return None
        if not config_get_bool("transfers", "overwrite_corrupted_files", default=False, session=session):
            return None
        attributes = _attribute_dict(request)
        attributes["overwrite"] = True
        return attributes
