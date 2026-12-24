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

"""Conveyor receiver for RTA transfer results and token refreshes.

Pulls ``RTA_RESULTS`` with the durable consumer ``rucio-<vo>`` from
:func:`rucio.transfertool.rta_bus.RTABus.pull_results`. Connection settings
come from the ``[rta]`` section. Each result is applied with
``update_transfer_state`` inside a database transaction, and the NATS message
is acked only after that transaction commits. A failure rolls the transaction
back and naks the message so the server redelivers it.

Results whose ``transfer_id`` is not the request ``external_id``, or whose
request is no longer ``SUBMITTED``, are dropped and acked. ``CANCELED`` is
acked and is not stored as ``FAILED``.

A second thread subscribes to ``rta.v1.token.<vo>`` in queue group
``rucio-token``. It recomputes audience and scope from the request row and
mints a bearer token. The token is never logged. An RSE with
``use_wlcg_audience`` gets the WLCG audience and a CMS path scope; every
other RSE keeps the upstream RSE-level audience and scopes.
"""

from __future__ import annotations

import base64
import json
import logging
import threading
import time
import uuid
from typing import TYPE_CHECKING, Any

import rucio.db.sqla.util
from rucio.common import exception
from rucio.common.constants import DEFAULT_VO
from rucio.common.exception import RucioException
from rucio.common.logging import setup_logging
from rucio.core import request as request_core
from rucio.core import transfer as transfer_core
from rucio.core.monitor import MetricManager
from rucio.core.oidc import request_token
from rucio.core.rse import determine_audience_for_rse, determine_scope_for_rse
from rucio.daemons.common import HeartbeatHandler
from rucio.db.sqla.constants import RequestState
from rucio.db.sqla.session import transactional_session
from rucio.transfertool.rta import RTATransferStatusReport, get_rta_bus, path_scope_for_rta_token
from rucio.transfertool.rta_bus import RTABusError, RTASchemaError, validate_token_request

if TYPE_CHECKING:
    from types import FrameType

    from sqlalchemy.orm import Session

    from rucio.common.types import LoggerFunction

METRICS = MetricManager(module=__name__)
GRACEFUL_STOP = threading.Event()
DAEMON_NAME = "conveyor-receiver-rta"
LOGGER = logging.getLogger(DAEMON_NAME)

_SOURCE_SCOPES = ["storage.read"]
_DESTINATION_SCOPES = ["storage.modify", "storage.read"]
_EXTRA_SCOPES = ["offline_access"]
_EXP_MAX = 9999999999


@transactional_session
def apply_result(
    document: dict[str, Any],
    stats_manager: request_core.TransferStatsManager,
    *,
    session: "Session",
    logger: "LoggerFunction" = logging.log,
) -> str:
    """
    Apply one TransferResult and commit before the caller acks.

    The decorator commits when this process owns the session. Passing
    ``session`` leaves the commit to the caller, which the unit tests do.

    :param document: TransferResult object.
    :param stats_manager: Counters updated for a real state change.
    :param session: Database session.
    :param logger: Logger from the daemon heartbeat.
    :returns: The report disposition (``update``, ``canceled``, ``stale``,
        ``not_submitted``, ``missing``, or ``ignored``).
    :raises RucioException: The state update swallowed an error. The
        decorator then rolls back, and the caller naks.
    """
    request_id = document.get("request_id")
    if not isinstance(request_id, str) or not request_id:
        logger(logging.ERROR, "Dropping an RTA result with no request_id")
        return "missing"

    report = RTATransferStatusReport(request_id=request_id, result=document)
    report.ensure_initialized(session, logger)
    METRICS.counter("result.{disposition}").labels(disposition=report.disposition).inc()
    if report.disposition != "update":
        return report.disposition

    logger(logging.INFO, "RECEIVED %s", report)
    updated = transfer_core.update_transfer_state(
        tt_status_report=report,
        stats_manager=stats_manager,
        session=session,
        logger=logger,
    )
    # update_transfer_state logs and swallows unexpected errors, returning
    # None. Raising here rolls the transaction back so the message is redelivered.
    if updated is None:
        raise RucioException("RTA result for request %s was not committed" % request_id)
    return report.disposition


def handle_result(
    message: Any,
    stats_manager: request_core.TransferStatsManager,
    logger: "LoggerFunction" = logging.log,
) -> None:
    """
    Apply one pulled result and ack only after the database commit.

    A payload that is not a JSON object is acked. It can never succeed, and
    leaving it outstanding would stall the consumer. A database error naks
    the message so JetStream redelivers it.
    """
    try:
        document = json.loads(message.data)
    except (json.JSONDecodeError, UnicodeError, TypeError):
        logger(logging.ERROR, "Dropping an RTA result that is not JSON")
        message.ack()
        return
    if not isinstance(document, dict):
        logger(logging.ERROR, "Dropping an RTA result that is not an object")
        message.ack()
        return
    try:
        apply_result(document, stats_manager, logger=logger)
    except Exception:
        logger(logging.ERROR, "RTA result for %s was not committed", document.get("request_id"), exc_info=True)
        message.nak()
        return
    message.ack()


def receiver(
    id_: int = 0,
    once: bool = False,
    total_threads: int = 1,
    vo: str | None = None,
) -> None:
    """
    Pull ``RTA_RESULTS`` until asked to stop.

    :param id_: Worker number, for the log line. Pulls for one VO share one
        durable consumer, so extra threads do not take extra messages at once.
    :param once: Pull a single batch and return.
    :param total_threads: How many workers ``run`` started. Logged only.
    :param vo: Virtual organization. The consumer is ``rucio-<vo>`` and the
        subject is ``rta.v1.results.<vo>``. The default is ``def``, which is
        the VO :class:`RTATransfertool` publishes for a default-VO scope.
    """
    logger = logging.getLogger(DAEMON_NAME).log
    vo_name = vo or DEFAULT_VO
    logger(logging.INFO, "receiver %s/%s starting for vo %s", id_, total_threads, vo_name)
    bus = get_rta_bus()
    with HeartbeatHandler(executable=DAEMON_NAME, renewal_interval=30) as heartbeat_handler, request_core.TransferStatsManager() as transfer_stats_manager:
        while not GRACEFUL_STOP.is_set():
            heartbeat_handler.live()
            try:
                batch = bus.pull_results(vo_name)
            except RTABusError:
                logger(logging.ERROR, "RTA results pull failed", exc_info=True)
                if once or GRACEFUL_STOP.wait(1):
                    break
                continue
            for message in batch:
                if GRACEFUL_STOP.is_set():
                    # Already pulled, not yet applied. Nak so another replica
                    # can take it instead of waiting out the ack wait.
                    message.nak()
                    continue
                handle_result(message, transfer_stats_manager, logger=logger)
            if once or GRACEFUL_STOP.is_set():
                break
            if not batch and GRACEFUL_STOP.wait(1):
                break
    logger(logging.INFO, "receiver %s stopped", id_)


def _token_error(code: str, message: str) -> bytes:
    """A TokenReply error. ``message`` is a fixed string and never includes a token."""
    body = {"v": 1, "error": {"code": code, "message": message}}
    return json.dumps(body, separators=(",", ":")).encode()


def _token_ok(token: str, exp: int) -> bytes:
    """A TokenReply. The caller must not log ``token``."""
    body = {"v": 1, "token": token, "exp": exp}
    return json.dumps(body, separators=(",", ":")).encode()


def _as_exp(value: object) -> int | None:
    """Return a schema-legal JWT ``exp``, or None."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        exp = value
    elif isinstance(value, float) and value.is_integer():
        exp = int(value)
    else:
        return None
    if exp < 1 or exp > _EXP_MAX:
        return None
    return exp


def _unverified_exp(token: object) -> int | None:
    """Read ``exp`` from a JWT payload without checking the signature."""
    if not isinstance(token, str):
        return None
    parts = token.split(".")
    if len(parts) < 2 or not parts[1]:
        return None
    padding = "=" * (-len(parts[1]) % 4)
    try:
        raw = base64.urlsafe_b64decode(parts[1] + padding)
        payload = json.loads(raw)
    except (ValueError, json.JSONDecodeError, UnicodeError):
        return None
    if not isinstance(payload, dict):
        return None
    return _as_exp(payload.get("exp"))


def _rse_key(value: object) -> str | None:
    """Normalize a hex or dashed RSE id. None when it is not a UUID."""
    if isinstance(value, uuid.UUID):
        return value.hex
    if not isinstance(value, str) or not value:
        return None
    try:
        return uuid.UUID(value).hex
    except ValueError:
        return None


def _request_is_active(request: object, transfer_id: str) -> bool:
    """True when the row is SUBMITTED for this transfer id."""
    if not isinstance(request, dict):
        return False
    if request.get("state") != RequestState.SUBMITTED:
        return False
    return request.get("external_id") == transfer_id


def _mint(audience: str, scope: str, min_valid_s: int) -> tuple[bytes, str, bool]:
    """
    Mint one token. A cached token that expires too soon is minted once more.

    :returns: The reply bytes, the metric outcome, and whether the cache was bypassed.
    """
    token = request_token(audience, scope, use_cache=True)
    exp = _unverified_exp(token)
    if isinstance(token, str) and token and exp is not None and exp - time.time() >= min_valid_s:
        return _token_ok(token, exp), "ok", False
    # An empty mint already called the IdP. Do not call it again.
    if not isinstance(token, str) or not token:
        return _token_error("TOKEN_MINT_FAILED", "token mint failed"), "mint_failed", False
    fresh = request_token(audience, scope, use_cache=False)
    fresh_exp = _unverified_exp(fresh)
    if not isinstance(fresh, str) or not fresh:
        return _token_error("TOKEN_MINT_FAILED", "token mint failed"), "mint_failed", True
    if fresh_exp is None:
        return _token_error("TOKEN_INVALID", "token has no usable expiry"), "token_invalid", True
    return _token_ok(fresh, fresh_exp), "ok", True


class _TokenRequestMeta:
    """The slice of request metadata the CMS write helper reads."""

    def __init__(self, scope: Any) -> None:
        self.scope = scope


def _token_rws(request: dict[str, Any]) -> _TokenRequestMeta | None:
    """Return request metadata for path scopes, or None when the scope is missing."""
    scope = request.get("scope")
    if scope is None:
        return None
    return _TokenRequestMeta(scope)


def _token_file_url(request: dict[str, Any], role: str, rse_id: str, request_id: str) -> str | None:
    """
    Return the PFN whose path a CMS token is bound to.

    Destination refreshes use ``dest_url`` on the request. Source refreshes
    look up the sources row for this RSE. A missing URL falls back to the
    RSE-level scope.
    """
    if role == "destination":
        dest_url = request.get("dest_url")
        return dest_url if isinstance(dest_url, str) and dest_url else None
    try:
        sources = request_core.get_sources(request_id, rse_id)
    except Exception:
        LOGGER.debug("RTA token request %s could not load the source URL", request_id, exc_info=True)
        return None
    if not sources:
        return None
    for source in sources:
        url = source.get("url") if isinstance(source, dict) else None
        if isinstance(url, str) and url:
            return url
    return None


def _answer_token_request(payload: bytes) -> tuple[bytes, str, str, bool]:
    """
    Build one token reply.

    :returns: Reply bytes, metric role, metric outcome, and cache-bypass flag.
    """
    try:
        document = validate_token_request(payload)
    except (RTASchemaError, RTABusError):
        LOGGER.info("RTA token request is invalid")
        return _token_error("INVALID_REQUEST", "token request is invalid"), "unknown", "invalid", False

    role = document.get("role")
    request_id = document.get("request_id")
    transfer_id = document.get("transfer_id")
    rse_id = document.get("rse_id")
    min_valid = document.get("min_valid_s")
    if (
        not isinstance(role, str)
        or role not in {"source", "destination"}
        or not isinstance(request_id, str)
        or not isinstance(transfer_id, str)
        or not isinstance(rse_id, str)
    ):
        return _token_error("INVALID_REQUEST", "token request is invalid"), "unknown", "invalid", False
    if isinstance(min_valid, bool) or not isinstance(min_valid, int) or min_valid < 1:
        return _token_error("INVALID_REQUEST", "token request is invalid"), "unknown", "invalid", False

    try:
        # One lookup. The decorator opens the session and closes it before we mint.
        request = request_core.get_request(request_id)
    except Exception:
        LOGGER.warning("RTA token request %s could not be loaded", request_id)
        return _token_error("RESPONDER_FAILED", "token responder failed"), role, "failed", False

    if not isinstance(request, dict) or not _request_is_active(request, transfer_id):
        LOGGER.info("RTA token request %s is not an active transfer", request_id)
        return _token_error("REQUEST_NOT_ACTIVE", "request is not an active transfer"), role, "request_not_active", False

    expected = request.get("source_rse_id") if role == "source" else request.get("dest_rse_id")
    if _rse_key(rse_id) is None or _rse_key(rse_id) != _rse_key(expected):
        LOGGER.info("RTA token request %s role %s does not match the transfer RSE", request_id, role)
        return _token_error("RSE_MISMATCH", "rse is not the source or destination for this role"), role, "rse_mismatch", False

    canonical = expected if isinstance(expected, str) else str(expected)
    scopes = _SOURCE_SCOPES if role == "source" else _DESTINATION_SCOPES
    try:
        audience = determine_audience_for_rse(canonical)
        file_path = path_scope_for_rta_token(
            canonical,
            scopes,
            _token_file_url(request, role, canonical, request_id),
            _token_rws(request),
            logger=LOGGER.log,
        )
        if file_path is None:
            scope = determine_scope_for_rse(canonical, scopes=scopes, extra_scopes=list(_EXTRA_SCOPES))
        else:
            scope = determine_scope_for_rse(
                canonical,
                scopes=scopes,
                extra_scopes=list(_EXTRA_SCOPES),
                file_path=file_path,
            )
        reply, outcome, bypass = _mint(audience, scope, min_valid)
    except Exception:
        LOGGER.warning("RTA token request %s could not be minted", request_id)
        return _token_error("RESPONDER_FAILED", "token responder failed"), role, "failed", False
    if outcome == "ok":
        LOGGER.info("RTA token issued for request %s role %s", request_id, role)
    else:
        LOGGER.info("RTA token request %s role %s was not minted (%s)", request_id, role, outcome)
    return reply, role, outcome, bypass


def handle_token_request(payload: bytes) -> bytes:
    """
    Answer one TokenRequest.

    The reply is ``{v, token, exp}`` or ``{v, error}``. Tokens are not logged
    and are not used as metric labels.

    :param payload: UTF-8 JSON TokenRequest.
    :returns: UTF-8 JSON TokenReply.
    """
    started = time.monotonic()
    role = "unknown"
    outcome = "failed"
    bypass = False
    try:
        reply, role, outcome, bypass = _answer_token_request(payload)
        return reply
    except Exception:
        LOGGER.warning("RTA token request failed")
        outcome = "failed"
        if role not in {"source", "destination"}:
            role = "unknown"
        return _token_error("RESPONDER_FAILED", "token responder failed")
    finally:
        METRICS.counter("token.{outcome}.{role}").labels(outcome=outcome, role=role).inc()
        METRICS.timer("token.latency").observe(time.monotonic() - started)
        if bypass:
            METRICS.counter("token.cache_bypass").inc()


def token_responder(vo: str | None = None) -> None:
    """
    Subscribe to ``rta.v1.token.<vo>`` and leave when the daemon stops.

    The subscription uses the process-wide bus and queue group ``rucio-token``.
    Blocking work happens on that bus's token pool, not on this thread.

    :param vo: Virtual organization. The default is ``def``.
    """
    vo_name = vo or DEFAULT_VO
    LOGGER.info("token responder starting for vo %s", vo_name)
    try:
        bus = get_rta_bus()
        bus.serve_tokens(vo_name, handle_token_request)
    except RTABusError:
        LOGGER.error("RTA token responder failed to subscribe", exc_info=True)
        return
    LOGGER.info("token responder subscribed for vo %s", vo_name)
    GRACEFUL_STOP.wait()
    LOGGER.info("token responder stopped")


def stop(signum: int | None = None, frame: "FrameType | None" = None) -> None:
    """
    Ask the receiver loop and the token responder to leave.
    """
    GRACEFUL_STOP.set()


def run(once: bool = False, total_threads: int = 1, vo: str | None = None) -> None:
    """
    Start the receiver threads and the token responder, then wait until they leave.

    :param once: Each result thread pulls a single batch.
    :param total_threads: Number of result threads. They share one bus and one
        durable consumer. The token responder is one extra thread.
    :param vo: Virtual organization passed to :func:`receiver` and
        :func:`token_responder`.
    """
    setup_logging(process_name=DAEMON_NAME)

    if rucio.db.sqla.util.is_old_db():
        raise exception.DatabaseException("Database was not updated, daemon won't start")

    GRACEFUL_STOP.clear()
    logging.info("starting receiver threads")
    threads = [
        threading.Thread(
            target=receiver,
            kwargs={"id_": i, "once": once, "total_threads": total_threads, "vo": vo},
            name="%s-%s" % (DAEMON_NAME, i),
        )
        for i in range(total_threads)
    ]
    token_thread = threading.Thread(
        target=token_responder,
        kwargs={"vo": vo},
        name="%s-token" % DAEMON_NAME,
    )
    for thread in threads:
        thread.start()
    token_thread.start()

    logging.info("waiting for interrupts")

    # Interruptible joins require a timeout so a signal can set GRACEFUL_STOP
    # and the workers can notice it. The token thread waits on the same flag,
    # which is set once the result threads have left (including run-once).
    # The bus is process-wide, so it is closed after every thread has left.
    while any(thread.is_alive() for thread in threads):
        for thread in threads:
            thread.join(timeout=3.14)
    GRACEFUL_STOP.set()
    token_thread.join()
    try:
        get_rta_bus().close()
    except RTABusError:
        logging.debug("RTA bus was not open at shutdown", exc_info=True)
