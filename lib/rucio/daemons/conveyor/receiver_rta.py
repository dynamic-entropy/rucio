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

"""Conveyor receiver for RTA transfer results.

Pulls ``RTA_RESULTS`` with the durable consumer ``rucio-<vo>`` from
:func:`rucio.transfertool.rta_bus.RTABus.pull_results`. Connection settings
come from the ``[rta]`` section. Each result is applied with
``update_transfer_state`` inside a database transaction, and the NATS message
is acked only after that transaction commits. A failure rolls the transaction
back and naks the message so the server redelivers it.

Results whose ``transfer_id`` is not the request ``external_id``, or whose
request is no longer ``SUBMITTED``, are dropped and acked. ``CANCELED`` is
acked and is not stored as ``FAILED``.
"""

from __future__ import annotations

import json
import logging
import threading
from typing import TYPE_CHECKING, Any

import rucio.db.sqla.util
from rucio.common import exception
from rucio.common.constants import DEFAULT_VO
from rucio.common.exception import RucioException
from rucio.common.logging import setup_logging
from rucio.core import request as request_core
from rucio.core import transfer as transfer_core
from rucio.core.monitor import MetricManager
from rucio.daemons.common import HeartbeatHandler
from rucio.db.sqla.session import transactional_session
from rucio.transfertool.rta import RTATransferStatusReport, get_rta_bus
from rucio.transfertool.rta_bus import RTABusError

if TYPE_CHECKING:
    from types import FrameType

    from sqlalchemy.orm import Session

    from rucio.common.types import LoggerFunction

METRICS = MetricManager(module=__name__)
GRACEFUL_STOP = threading.Event()
DAEMON_NAME = "conveyor-receiver-rta"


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


def stop(signum: int | None = None, frame: "FrameType | None" = None) -> None:
    """
    Ask the receiver loop to leave after the current result.
    """
    GRACEFUL_STOP.set()


def run(once: bool = False, total_threads: int = 1, vo: str | None = None) -> None:
    """
    Start the receiver threads and wait until they leave.

    :param once: Each thread pulls a single batch.
    :param total_threads: Number of threads. They share one bus and one
        durable consumer.
    :param vo: Virtual organization passed to :func:`receiver`.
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
    for thread in threads:
        thread.start()

    logging.info("waiting for interrupts")

    # Interruptible joins require a timeout so a signal can set GRACEFUL_STOP
    # and the workers can notice it. The bus is process-wide, so it is closed
    # once the workers have left rather than from each thread.
    while any(thread.is_alive() for thread in threads):
        for thread in threads:
            thread.join(timeout=3.14)
    try:
        get_rta_bus().close()
    except RTABusError:
        logging.debug("RTA bus was not open at shutdown", exc_info=True)
