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

"""Unit tests for the RTA token responder.

The database and the token endpoint are mocked. A live NATS round trip is
skipped when neither a local ``nats-server`` nor Docker is available.
"""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import shutil
import socket
import subprocess  # noqa: S404 -- starts nats-server or its container when present
import threading
import time
import uuid
from typing import Any
from unittest.mock import MagicMock

import pytest
from prometheus_client import generate_latest

from rucio.core.monitor import REGISTRY
from rucio.daemons.conveyor import receiver_rta
from rucio.daemons.conveyor.receiver_rta import (
    DAEMON_NAME,
    GRACEFUL_STOP,
    handle_token_request,
    run,
    token_responder,
)
from rucio.db.sqla.constants import RequestState
from rucio.transfertool.rta_bus import (
    TOKEN_QUEUE,
    TOKEN_WORKERS,
    RTABus,
    RTABusError,
    RTAConfig,
    token_subject,
    validate_token_reply,
)

_REQUEST_ID = "b4d2e8f0a1c2436590ab12cd34ef5678"
_TRANSFER_ID = _REQUEST_ID
_SRC = "11111111111141118111111111111111"
_DST = "22222222222242228222222222222222"
_SRC_DASHED = "11111111-1111-4111-8111-111111111111"
_DST_DASHED = "22222222-2222-4222-8222-222222222222"
_OTHER = "33333333333343338333333333333333"
_MARKER = "LEAKTOKEN9f3aSHOULDNOTLOG"
_NOW = 1_700_000_000


@pytest.fixture(autouse=True)
def _reset_stop() -> None:
    """Leave the process-wide stop flag clear for the next test."""
    GRACEFUL_STOP.clear()


def _b64url(raw: bytes) -> str:
    """URL-safe base64 without padding, as JWT segments use it."""
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _jwt(exp: int, marker: str = _MARKER) -> str:
    """An unverified JWT whose payload carries ``exp`` and a log marker."""
    header = _b64url(b'{"alg":"none"}')
    payload = _b64url(json.dumps({"exp": exp, "mark": marker}, separators=(",", ":")).encode())
    return f"{header}.{payload}.{marker}"


def _request(**overrides: Any) -> bytes:
    """A schema-valid TokenRequest. Overrides replace top-level keys."""
    document: dict[str, Any] = {
        "v": 1,
        "transfer_id": _TRANSFER_ID,
        "request_id": _REQUEST_ID,
        "rse_id": _SRC_DASHED,
        "role": "source",
        "min_valid_s": 30,
    }
    document.update(overrides)
    return json.dumps(document, separators=(",", ":")).encode()


def _row(**overrides: Any) -> dict[str, Any]:
    """A SUBMITTED request whose external id is the transfer id."""
    row = {
        "id": _REQUEST_ID,
        "state": RequestState.SUBMITTED,
        "external_id": _TRANSFER_ID,
        "source_rse_id": _SRC,
        "dest_rse_id": _DST,
    }
    row.update(overrides)
    return row


class _World:
    """Mocks for the one request lookup and the token helpers."""

    def __init__(self) -> None:
        self.requests: list[tuple[str, Any]] = []
        self.tokens: list[tuple[str, str, bool]] = []
        self.audiences: list[str] = []
        self.scopes: list[tuple[str, list[str], list[str], str | None]] = []
        self._queue: list[Any] = []
        self.wlcg = False
        self.sources: list[dict[str, Any]] | None = None

    def push(self, *tokens: Any) -> None:
        """Queue the values ``request_token`` returns, in call order."""
        self._queue.extend(tokens)

    def get_request(self, request_id: str, *, session: Any = None) -> dict[str, Any] | None:
        self.requests.append((request_id, session))
        return _row()

    def request_token(self, audience: str, scope: str, use_cache: bool = True) -> Any:
        self.tokens.append((audience, scope, use_cache))
        if not self._queue:
            return None
        value = self._queue.pop(0)
        if isinstance(value, Exception):
            raise value
        return value

    def audience(self, rse_id: str) -> str:
        self.audiences.append(rse_id)
        return f"aud:{rse_id}"

    def scope(
        self,
        rse_id: str,
        scopes: list[str],
        extra_scopes: list[str] | None = None,
        file_path: str | None = None,
    ) -> str:
        extra = list(extra_scopes or [])
        self.scopes.append((rse_id, list(scopes), extra, file_path))
        return f"scope:{rse_id}"

    def attribute(self, rse_id: str, key: str, use_cache: bool = True) -> bool | None:
        del rse_id, use_cache
        if key == "use_wlcg_audience" and self.wlcg:
            return True
        return None

    def get_sources(self, request_id: str, rse_id: str | None = None, *, session: Any = None) -> list[dict[str, Any]] | None:
        del request_id, rse_id, session
        return self.sources


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    """Replace the DB lookup and the OIDC helpers. Time is frozen."""
    installed = _World()
    monkeypatch.setattr(receiver_rta.time, "time", lambda: _NOW)
    monkeypatch.setattr(receiver_rta.request_core, "get_request", installed.get_request)
    monkeypatch.setattr(receiver_rta, "request_token", installed.request_token)
    monkeypatch.setattr(receiver_rta, "determine_audience_for_rse", installed.audience)
    monkeypatch.setattr(receiver_rta, "determine_scope_for_rse", installed.scope)
    monkeypatch.setattr("rucio.transfertool.rta.get_rse_attribute", installed.attribute)
    monkeypatch.setattr(receiver_rta.request_core, "get_sources", installed.get_sources)
    return installed


def _reply(payload: bytes) -> dict[str, Any]:
    """Parse a reply and require it to match token_reply.json."""
    validate_token_reply(payload)
    document = json.loads(payload)
    assert isinstance(document, dict)
    return document


def _counter(name: str, **labels: str) -> float:
    """Return one labeled counter value from the process registry."""
    metric = receiver_rta.METRICS.counter(name)._prom
    for sample in metric.collect()[0].samples:
        if not sample.name.endswith("_total"):
            continue
        if dict(sample.labels) == labels:
            return float(sample.value)
    return 0.0


def _latency_count() -> float:
    """Return the number of token latency observations."""
    metric = receiver_rta.METRICS.timer("token.latency")._prom
    for sample in metric.collect()[0].samples:
        if sample.name.endswith("_count") and not sample.labels:
            return float(sample.value)
    return 0.0


def _capture_logs() -> tuple[logging.Handler, "list[str]"]:
    """Record every log record so a token cannot hide on another logger."""
    lines: list[str] = []

    class _Handler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            lines.append(record.getMessage())
            if record.exc_info:
                lines.append(str(record.exc_info[1]))

    handler = _Handler(level=logging.DEBUG)
    logging.getLogger().addHandler(handler)
    return handler, lines


def test_source_request_mints_the_submit_scope(world: _World) -> None:
    """A source request is minted with storage.read and offline_access."""
    exp = _NOW + 3600
    world.push(_jwt(exp))
    before_ok = _counter("token.{outcome}.{role}", outcome="ok", role="source")
    before_latency = _latency_count()
    body = _reply(handle_token_request(_request()))
    assert body["token"].endswith(_MARKER)
    assert body["exp"] == exp
    assert world.requests == [(_REQUEST_ID, None)]
    assert world.audiences == [_SRC]
    assert world.scopes == [(_SRC, ["storage.read"], ["offline_access"], None)]
    assert world.tokens == [(f"aud:{_SRC}", f"scope:{_SRC}", True)]
    assert _counter("token.{outcome}.{role}", outcome="ok", role="source") == before_ok + 1
    assert _latency_count() == before_latency + 1
    assert _MARKER.encode() not in generate_latest(REGISTRY)


def test_destination_request_mints_read_and_modify(world: _World) -> None:
    """A destination request is minted with storage.modify, storage.read, and offline_access."""
    exp = _NOW + 3600
    world.push(_jwt(exp))
    body = _reply(handle_token_request(_request(role="destination", rse_id=_DST_DASHED)))
    assert body["exp"] == exp
    assert world.audiences == [_DST]
    assert world.scopes == [(_DST, ["storage.modify", "storage.read"], ["offline_access"], None)]
    assert world.tokens == [(f"aud:{_DST}", f"scope:{_DST}", True)]


_CMS_SRC_URL = "davs://cms-src.example:8443/store/mc/RunII/dataset/file.root"
_CMS_DST_URL = "davs://cms-dst.example:8443/store/mc/RunII/dataset/file.root"


def test_source_refresh_uses_cms_path_scope(world: _World, monkeypatch: pytest.MonkeyPatch) -> None:
    """A CMS source refresh binds storage.read to the path through store."""
    from rucio.common.types import InternalScope

    world.wlcg = True
    world.sources = [{"url": _CMS_SRC_URL, "rse_id": _SRC}]
    monkeypatch.setattr(
        world,
        "get_request",
        lambda request_id, *, session=None: _row(scope=InternalScope("cms"), dest_url=_CMS_DST_URL),
    )
    monkeypatch.setattr(receiver_rta.request_core, "get_request", world.get_request)
    world.push(_jwt(_NOW + 3600))
    body = _reply(handle_token_request(_request()))
    assert body["exp"] == _NOW + 3600
    assert world.scopes == [(_SRC, ["storage.read"], ["offline_access"], "/store")]


def test_destination_refresh_uses_cms_path_scope(world: _World, monkeypatch: pytest.MonkeyPatch) -> None:
    """A CMS destination refresh binds modify and read to the dataset directory."""
    from rucio.common.types import InternalScope

    world.wlcg = True
    monkeypatch.setattr(
        world,
        "get_request",
        lambda request_id, *, session=None: _row(scope=InternalScope("cms"), dest_url=_CMS_DST_URL),
    )
    monkeypatch.setattr(receiver_rta.request_core, "get_request", world.get_request)
    world.push(_jwt(_NOW + 3600))
    body = _reply(handle_token_request(_request(role="destination", rse_id=_DST_DASHED)))
    assert body["exp"] == _NOW + 3600
    assert world.scopes == [(_DST, ["storage.modify", "storage.read"], ["offline_access"], "/store/mc/RunII/")]


def test_refresh_falls_back_without_wlcg_audience(world: _World, monkeypatch: pytest.MonkeyPatch) -> None:
    """A CMS path on the request does not change scopes unless use_wlcg_audience is set."""
    from rucio.common.types import InternalScope

    world.sources = [{"url": _CMS_SRC_URL, "rse_id": _SRC}]
    monkeypatch.setattr(
        world,
        "get_request",
        lambda request_id, *, session=None: _row(scope=InternalScope("cms"), dest_url=_CMS_DST_URL),
    )
    monkeypatch.setattr(receiver_rta.request_core, "get_request", world.get_request)
    world.push(_jwt(_NOW + 3600))
    _reply(handle_token_request(_request()))
    assert world.scopes == [(_SRC, ["storage.read"], ["offline_access"], None)]


def test_cache_hit_with_enough_lifetime_does_not_bypass(world: _World) -> None:
    """A cached token that is valid for exactly min_valid_s is returned as-is."""
    world.push(_jwt(_NOW + 30))
    before = _counter("token.cache_bypass")
    body = _reply(handle_token_request(_request(min_valid_s=30)))
    assert body["exp"] == _NOW + 30
    assert [item[2] for item in world.tokens] == [True]
    assert _counter("token.cache_bypass") == before


def test_short_lifetime_retries_once_without_the_cache(world: _World) -> None:
    """A cached token shorter than min_valid_s is replaced by one uncached mint."""
    fresh = _jwt(_NOW + 4000)
    world.push(_jwt(_NOW + 29), fresh)
    before = _counter("token.cache_bypass")
    body = _reply(handle_token_request(_request(min_valid_s=30)))
    assert body["token"] == fresh
    assert body["exp"] == _NOW + 4000
    assert [item[2] for item in world.tokens] == [True, False]
    assert _counter("token.cache_bypass") == before + 1


def test_undecodable_token_retries_once(world: _World) -> None:
    """A cached token with no exp is discarded and minted again."""
    fresh = _jwt(_NOW + 4000)
    world.push(f"opaque-{_MARKER}", fresh)
    body = _reply(handle_token_request(_request()))
    assert body["token"] == fresh
    assert [item[2] for item in world.tokens] == [True, False]


def test_still_short_fresh_token_is_returned_with_its_exp(world: _World) -> None:
    """One uncached retry is the limit. The agent sees the real exp."""
    fresh = _jwt(_NOW + 10)
    world.push(_jwt(_NOW + 5), fresh)
    body = _reply(handle_token_request(_request(min_valid_s=30)))
    assert body["token"] == fresh
    assert body["exp"] == _NOW + 10
    assert len(world.tokens) == 2


def test_mint_failure_does_not_retry(world: _World) -> None:
    """A missing token is an error. The IdP is not called a second time."""
    world.push(None)
    body = _reply(handle_token_request(_request()))
    assert body["error"]["code"] == "TOKEN_MINT_FAILED"
    assert len(world.tokens) == 1
    assert _MARKER not in json.dumps(body)


def test_two_opaque_tokens_are_rejected(world: _World) -> None:
    """A token with no exp after the uncached retry is not sent to the agent."""
    world.push(f"opaque-{_MARKER}", f"still-{_MARKER}")
    body = _reply(handle_token_request(_request()))
    assert body["error"]["code"] == "TOKEN_INVALID"
    assert "token" not in body
    assert _MARKER not in json.dumps(body)


@pytest.mark.parametrize(
    ("role", "rse_id"),
    [
        ("source", _OTHER),
        ("source", _DST_DASHED),
        ("destination", _SRC_DASHED),
        ("destination", _OTHER),
    ],
)
def test_rse_not_on_the_transfer_is_rejected(world: _World, role: str, rse_id: str) -> None:
    """The RSE must be the source for role source and the destination for role destination."""
    world.push(_jwt(_NOW + 3600))
    body = _reply(handle_token_request(_request(role=role, rse_id=rse_id)))
    assert body["error"]["code"] == "RSE_MISMATCH"
    assert world.tokens == []
    assert world.audiences == []
    assert world.requests == [(_REQUEST_ID, None)]


def test_missing_source_rse_is_rejected(world: _World, monkeypatch: pytest.MonkeyPatch) -> None:
    """A source refresh against a request with no source RSE is rejected."""
    monkeypatch.setattr(world, "get_request", lambda request_id, *, session=None: _row(source_rse_id=None))
    monkeypatch.setattr(receiver_rta.request_core, "get_request", world.get_request)
    body = _reply(handle_token_request(_request()))
    assert body["error"]["code"] == "RSE_MISMATCH"


@pytest.mark.parametrize(
    "overrides",
    [
        {"state": RequestState.QUEUED},
        {"state": RequestState.DONE},
        {"state": RequestState.FAILED},
        {"external_id": "other-transfer"},
        {"external_id": None},
    ],
)
def test_inactive_or_mismatched_request_is_not_active(world: _World, monkeypatch: pytest.MonkeyPatch, overrides: dict[str, Any]) -> None:
    """Anything that is not SUBMITTED with this transfer id gets REQUEST_NOT_ACTIVE."""
    monkeypatch.setattr(world, "get_request", lambda request_id, *, session=None: _row(**overrides))
    monkeypatch.setattr(receiver_rta.request_core, "get_request", world.get_request)
    body = _reply(handle_token_request(_request()))
    assert body["error"]["code"] == "REQUEST_NOT_ACTIVE"
    assert world.tokens == []


def test_missing_request_is_not_active(world: _World, monkeypatch: pytest.MonkeyPatch) -> None:
    """An unknown request id is REQUEST_NOT_ACTIVE and does not mint."""
    monkeypatch.setattr(world, "get_request", lambda request_id, *, session=None: None)
    monkeypatch.setattr(receiver_rta.request_core, "get_request", world.get_request)
    body = _reply(handle_token_request(_request()))
    assert body["error"]["code"] == "REQUEST_NOT_ACTIVE"
    assert world.tokens == []


@pytest.mark.parametrize(
    "payload",
    [
        b"not-json",
        b"",
        b"[]",
        b'{"v":1}',
        json.dumps({
            "v": 1,
            "transfer_id": _TRANSFER_ID,
            "request_id": _REQUEST_ID,
            "rse_id": _SRC,
            "role": "source",
            "min_valid_s": 30,
            "audience": "https://evil.example",
        }).encode(),
        _request(role="both"),
        _request(min_valid_s=0),
    ],
)
def test_malformed_request_returns_an_error(world: _World, payload: bytes) -> None:
    """A bad payload is an error reply. The next valid request still succeeds."""
    body = _reply(handle_token_request(payload))
    assert body["error"]["code"] == "INVALID_REQUEST"
    assert world.requests == []
    world.push(_jwt(_NOW + 3600))
    ok = _reply(handle_token_request(_request()))
    assert ok["exp"] == _NOW + 3600


def test_lookup_error_is_redacted(world: _World, monkeypatch: pytest.MonkeyPatch) -> None:
    """A database error becomes a fixed reply. The exception text is not logged."""
    marker = _MARKER

    def explode(request_id: str, *, session: Any = None) -> dict[str, Any]:
        raise RuntimeError(f"db failed with {marker}")

    monkeypatch.setattr(receiver_rta.request_core, "get_request", explode)
    handler, lines = _capture_logs()
    try:
        body = _reply(handle_token_request(_request()))
    finally:
        logging.getLogger().removeHandler(handler)
    assert body["error"]["code"] == "RESPONDER_FAILED"
    assert marker not in json.dumps(body)
    assert marker not in "\n".join(lines)
    assert marker.encode() not in generate_latest(REGISTRY)


def test_mint_exception_is_redacted(world: _World) -> None:
    """An IdP exception that embeds the token is not logged or replied."""
    world.push(RuntimeError(f"IdP body {_jwt(_NOW + 3600)}"))
    handler, lines = _capture_logs()
    try:
        body = _reply(handle_token_request(_request()))
    finally:
        logging.getLogger().removeHandler(handler)
    assert body["error"]["code"] == "RESPONDER_FAILED"
    assert _MARKER not in json.dumps(body)
    assert _MARKER not in "\n".join(lines)


def test_success_logs_do_not_contain_the_token(world: _World) -> None:
    """A successful mint logs the request id and never the bearer token."""
    token = _jwt(_NOW + 3600)
    world.push(token)
    handler, lines = _capture_logs()
    logger = logging.getLogger(DAEMON_NAME)
    previous = logger.level
    logger.setLevel(logging.DEBUG)
    try:
        body = _reply(handle_token_request(_request()))
    finally:
        logger.setLevel(previous)
        logging.getLogger().removeHandler(handler)
    assert body["token"] == token
    text = "\n".join(lines)
    assert _REQUEST_ID in text
    assert token not in text
    assert _MARKER not in text


def test_token_responder_subscribes_on_the_shared_bus(monkeypatch: pytest.MonkeyPatch) -> None:
    """The responder thread serves rta.v1.token.<vo> with the request handler."""
    bus = MagicMock()
    monkeypatch.setattr(receiver_rta, "get_rta_bus", lambda: bus)

    def serve(vo: str, handler: Any) -> None:
        assert vo == "atlas"
        assert handler is handle_token_request
        GRACEFUL_STOP.set()

    bus.serve_tokens.side_effect = serve
    token_responder("atlas")
    bus.serve_tokens.assert_called_once_with("atlas", handle_token_request)
    bus.close.assert_not_called()


def test_token_responder_defaults_the_vo(monkeypatch: pytest.MonkeyPatch) -> None:
    """An omitted VO is def, the same default the results consumer uses."""
    bus = MagicMock()
    monkeypatch.setattr(receiver_rta, "get_rta_bus", lambda: bus)
    bus.serve_tokens.side_effect = lambda vo, handler: GRACEFUL_STOP.set()
    token_responder()
    bus.serve_tokens.assert_called_once_with("def", handle_token_request)


def test_token_responder_subscribe_failure_returns(monkeypatch: pytest.MonkeyPatch) -> None:
    """A bus error while subscribing does not kill the daemon thread."""
    bus = MagicMock()
    bus.serve_tokens.side_effect = RTABusError("down")
    monkeypatch.setattr(receiver_rta, "get_rta_bus", lambda: bus)
    token_responder("atlas")


def test_run_starts_one_token_thread_and_closes_the_bus(monkeypatch: pytest.MonkeyPatch) -> None:
    """run() shares one bus across result workers and the token thread, then closes it."""
    seen: list[tuple[str, str | None]] = []

    def fake_receiver(id_: int = 0, once: bool = False, total_threads: int = 1, vo: str | None = None) -> None:
        seen.append(("receiver", vo))

    def fake_token(vo: str | None = None) -> None:
        seen.append(("token", vo))
        assert GRACEFUL_STOP.wait(5)

    monkeypatch.setattr(receiver_rta, "receiver", fake_receiver)
    monkeypatch.setattr(receiver_rta, "token_responder", fake_token)
    monkeypatch.setattr(receiver_rta, "setup_logging", lambda **kwargs: None)
    monkeypatch.setattr("rucio.db.sqla.util.is_old_db", lambda: False)
    bus = MagicMock()
    monkeypatch.setattr(receiver_rta, "get_rta_bus", lambda: bus)
    run(once=True, total_threads=2, vo="atlas")
    assert seen.count(("receiver", "atlas")) == 2
    assert ("token", "atlas") in seen
    bus.close.assert_called_once()


def test_token_pool_is_bounded_and_leaves_the_loop_free() -> None:
    """Token mints run on the bounded pool. A blocked mint does not stall the loop."""
    config = RTAConfig(nats_servers=["nats://127.0.0.1:1"], connect_timeout=1, operation_timeout=2)
    bus = RTABus(config)
    try:
        assert bus._token_executor is not None
        assert bus._token_executor._max_workers == TOKEN_WORKERS
        asyncio.run(_burst(bus))
        executor = bus._token_executor
    finally:
        bus.close()
    with pytest.raises(RuntimeError):
        executor.submit(lambda: None)


async def _burst(bus: RTABus) -> None:
    """Hold every pool thread, then check the overflow waited and every reply arrived."""
    release = threading.Event()
    lock = threading.Lock()
    current = 0
    peak = 0
    names: list[str] = []

    def handler(data: bytes) -> bytes:
        nonlocal current, peak
        with lock:
            current += 1
            peak = max(peak, current)
            names.append(threading.current_thread().name)
        release.wait(5)
        with lock:
            current -= 1
        return b'{"v":1,"token":"bounded-token","exp":1795770000}'

    total = TOKEN_WORKERS + 4
    messages = [_FakeMsg(_request()) for _ in range(total)]
    ticks = 0

    async def ticker() -> None:
        nonlocal ticks
        while not release.is_set():
            ticks += 1
            await asyncio.sleep(0)

    async def invoke(message: _FakeMsg) -> None:
        await bus._handle_token(message, handler)

    tasks = [asyncio.create_task(invoke(message)) for message in messages]
    ticking = asyncio.create_task(ticker())
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        with lock:
            if peak >= TOKEN_WORKERS and current == TOKEN_WORKERS:
                break
        await asyncio.sleep(0.01)
    else:
        raise AssertionError(f"pool did not fill: peak={peak} current={current}")
    await asyncio.sleep(0.05)
    with lock:
        assert current == TOKEN_WORKERS
        assert peak == TOKEN_WORKERS
    assert ticks > 0
    release.set()
    await asyncio.wait_for(asyncio.gather(*tasks), timeout=5)
    ticking.cancel()
    replies = [json.loads(message.replies[0]) for message in messages]
    assert all(item["token"] == "bounded-token" for item in replies)
    assert names
    assert all(name.startswith("rta-token") for name in names)


class _FakeMsg:
    """The slice of a NATS message ``_handle_token`` uses."""

    def __init__(self, data: bytes) -> None:
        self.data = data
        self.reply = "_INBOX.token"
        self.subject = "rta.v1.token.def"
        self.replies: list[bytes] = []

    async def respond(self, payload: bytes) -> None:
        self.replies.append(payload)


def _docker() -> str | None:
    """Return the docker binary when a daemon is reachable."""
    binary = shutil.which("docker")
    if binary is None:
        return None
    info = subprocess.run([binary, "info"], capture_output=True, text=True, check=False)
    if info.returncode != 0:
        return None
    return binary


def _wait_for_port(host: str, port: int) -> None:
    """Wait until a TCP accept succeeds."""
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.2)
    pytest.fail("nats-server did not accept a TCP connection")


@pytest.fixture(scope="module")
def nats_url() -> Any:
    """A core NATS server, or a skip when no binary and no Docker are available."""
    binary = shutil.which("nats-server")
    if binary is not None:
        port = _free_port()
        process = subprocess.Popen(
            [binary, "-js", "-a", "127.0.0.1", "-p", str(port)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            _wait_for_port("127.0.0.1", port)
            yield f"nats://127.0.0.1:{port}"
        finally:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
        return

    docker = _docker()
    if docker is None:
        pytest.skip("nats-server binary and Docker are absent")
    name = "rta-token-nats-" + uuid.uuid4().hex[:8]
    started = subprocess.run(
        [docker, "run", "-d", "--name", name, "--rm", "-p", "127.0.0.1::4222", "nats:2", "-js"],
        capture_output=True,
        text=True,
        check=False,
    )
    if started.returncode != 0:
        pytest.skip("nats-server container is absent")
    try:
        mapped = subprocess.run([docker, "port", name, "4222"], capture_output=True, text=True, check=False)
        if mapped.returncode != 0:
            pytest.fail("nats-server container did not publish port 4222")
        _host, separator, port_text = mapped.stdout.strip().splitlines()[0].rpartition(":")
        if separator == "":
            pytest.fail("nats-server container returned an unusable port mapping")
        port = int(port_text)
        _wait_for_port("127.0.0.1", port)
        yield f"nats://127.0.0.1:{port}"
    finally:
        subprocess.run([docker, "rm", "-f", name], capture_output=True, check=False)


def _free_port() -> int:
    """Ask the kernel for an unused localhost port."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def test_queue_group_name_is_rucio_token() -> None:
    """Receivers share the rucio-token queue group so one replica answers each request."""
    assert TOKEN_QUEUE == "rucio-token"
    assert token_subject("atlas") == "rta.v1.token.atlas"


def test_nats_round_trip_survives_a_bad_payload(world: _World, nats_url: str) -> None:
    """A live server delivers one reply per request, including the request after a bad payload."""
    pytest.importorskip("nats")
    import nats

    exp = _NOW + 3600
    world.push(_jwt(exp), _jwt(exp))
    config = RTAConfig(nats_servers=[nats_url], connect_timeout=5, operation_timeout=5, reconnect_time_wait=1)
    bus = RTABus(config)
    bus.start()
    try:
        vo = "tok" + uuid.uuid4().hex[:8]
        bus.serve_tokens(vo, handle_token_request)

        async def round_trip() -> tuple[bytes, bytes, bytes]:
            client = await nats.connect(nats_url, connect_timeout=2, allow_reconnect=False, max_reconnect_attempts=0)
            try:
                subject = token_subject(vo)
                bad = await client.request(subject, b"{", timeout=3)
                good = await client.request(subject, _request(), timeout=3)
                again = await client.request(subject, _request(role="destination", rse_id=_DST_DASHED), timeout=3)
                return bad.data, good.data, again.data
            finally:
                await client.close()

        bad, good, again = asyncio.run(round_trip())
    finally:
        bus.close()
    assert _reply(bad)["error"]["code"] in {"INVALID_REQUEST", "RESPONDER_FAILED"}
    assert _reply(good)["exp"] == exp
    assert _reply(again)["exp"] == exp
    assert [item[2] for item in world.tokens] == [True, True]
