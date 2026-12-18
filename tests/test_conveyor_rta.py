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

"""Rule-cycle tests for the rta conveyor.

Runs against the dev compose profile: XRootD (``storage``), indigoiam
(``iam``), and NATS plus ``ghcr.io/dynamic-entropy/rta`` (``rta``). Set
``RUCIO_RTA_E2E=1`` or the module skips, so a normal unit run does not need
the agent.

The pipeline is submitter (``transfertools=['rta']``) → rta → receiver-rta
→ finisher, each in run-once mode, repeated until the rule is OK.
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess  # noqa: S404 -- xrdfs removes one dev-container file during the bad-source test
import threading
import time
from typing import Any
from urllib.parse import urlparse

import pytest

from rucio.common.exception import Duplicate, ReplicaNotFound, RequestNotFound
from rucio.core import distance as distance_core
from rucio.core import replica as replica_core
from rucio.core import request as request_core
from rucio.core import rse as rse_core
from rucio.core.rule import add_rule, delete_rule, get_rule
from rucio.daemons.conveyor import finisher, receiver_rta, submitter
from rucio.daemons.judge import evaluator as judge_evaluator
from rucio.db.sqla.constants import ReplicaState, RequestState, RuleState
from rucio.transfertool.rta import get_rta_bus
from rucio.transfertool.rta_bus import RESULTS_STREAM, RTAConfig, token_subject, validate_cancel
from tests.ruciopytest import NoParallelGroups

pytestmark = [
    pytest.mark.skipif(
        os.environ.get("RUCIO_RTA_E2E") != "1",
        reason="Set RUCIO_RTA_E2E=1 to run the rta conveyor rule-cycle tests",
    ),
    pytest.mark.noparallel(
        reason="shares the rta agent, NATS, and the dev XRD RSEs",
        groups=[NoParallelGroups.EXCLUSIVE],
    ),
]

_CYCLE_SLEEP_S = 2
_HAPPY_TIMEOUT_S = 180
_RETRY_TIMEOUT_S = 300
_LEASE_WAIT_S = int(os.environ.get("RTA_LEASE_WAIT_S", "150"))
_CONTAINER = os.environ.get("RTA_CONTAINER", "dev-rta-1")
_DOCKER_SOCK = os.environ.get("DOCKER_SOCK", "/var/run/docker.sock")
_DAVS_DOMAINS = {
    "wan": {
        "read": 1,
        "write": 1,
        "delete": 1,
        "third_party_copy_read": 1,
        "third_party_copy_write": 1,
    },
    "lan": {"read": 1, "write": 1, "delete": 1},
}


@pytest.fixture(autouse=True)
def _mint_from_indigoiam(monkeypatch: pytest.MonkeyPatch) -> None:
    """The dev idpsecrets file has indigoiam, not the autotests default wlcg.

    ``ADMIN_ISSUER_ID`` is bound when ``oidc`` is imported. Reset the loaded
    client so the next ``request_token`` reads indigoiam.
    """
    monkeypatch.setattr("rucio.core.oidc.ADMIN_ISSUER_ID", "indigoiam")
    monkeypatch.setattr("rucio.core.oidc.OIDC_CONFIGURATION_RUN", False)
    monkeypatch.setattr("rucio.core.oidc.OIDC_CLIENT_ID", "")
    monkeypatch.setattr("rucio.core.oidc.OIDC_CLIENT_SECRET", "")
    monkeypatch.setattr("rucio.core.oidc.OIDC_PROVIDER_ENDPOINT", "")


@pytest.fixture(scope="module")
def nats_servers() -> list[str]:
    """Fail the module when the dev container cannot dial NATS."""
    config = RTAConfig.from_config()
    for url in config.nats_servers:
        hostport = url.split("://", 1)[-1]
        host, port = hostport.rsplit(":", 1)
        try:
            probe = socket.create_connection((host, int(port)), timeout=5)
        except OSError as exc:
            pytest.fail(f"NATS at {url} is not reachable ({exc}). Start the rta compose profile.")
        else:
            probe.close()
    return list(config.nats_servers)


def _xrd(containerized_rses: list[tuple[str, str]]) -> dict[str, tuple[str, str]]:
    """XRD1–XRD4 from the dev bootstrap, keyed by upper-case name."""
    found = {name.upper(): (name, rse_id) for name, rse_id in containerized_rses}
    missing = [name for name in ("XRD1", "XRD2", "XRD3", "XRD4") if name not in found]
    if missing:
        pytest.fail(
            "RTA e2e needs %s. Bootstrap with tools/run_tests.sh -ir and the storage profile."
            % ", ".join(missing)
        )
    return found


def _forget_attributes(rse_id: str) -> None:
    """Drop the cached attribute map so the submitter sees the flags just written."""
    try:
        rse_core.REGION.delete("rse_attributes_%s" % rse_id)
    except Exception:
        pass


def _set_flag(rse_id: str, key: str) -> None:
    """Store a boolean RSE attribute. The transfer tool compares with ``is True``."""
    current = rse_core.get_rse_attribute(rse_id, key)
    if current is True:
        _forget_attributes(rse_id)
        return
    if current is not None:
        rse_core.del_rse_attribute(rse_id, key)
    rse_core.add_rse_attribute(rse_id, key, True)
    _forget_attributes(rse_id)


def _ensure_davs(rse_id: str) -> None:
    """Add davs on the same host and port as the dev root protocol, at priority 1."""
    info = rse_core.get_rse_protocols(rse_id)
    protocols = info["protocols"]
    root = next((item for item in protocols if item["scheme"] == "root"), None)
    if root is None:
        pytest.fail("RSE %s has no root protocol to mirror for davs" % info.get("rse"))
    host, port = root["hostname"], root["port"]
    if any(item["scheme"] == "davs" and item["hostname"] == host and item["port"] == port for item in protocols):
        return
    try:
        rse_core.add_protocol(rse_id, {
            "scheme": "davs",
            "hostname": host,
            "port": port,
            "prefix": "//rucio",
            "impl": "rucio.rse.protocols.gfal.Default",
            "domains": _DAVS_DOMAINS,
        })
    except Duplicate:
        pass


def _prepare_rses(*rse_ids: str) -> None:
    for rse_id in rse_ids:
        _ensure_davs(rse_id)
        _set_flag(rse_id, "rta_enabled")
        _set_flag(rse_id, "oidc_support")


def _ensure_distance(src_id: str, dst_id: str, distance: int = 1) -> None:
    if not distance_core.get_distances(src_rse_id=src_id, dest_rse_id=dst_id):
        distance_core.add_distance(src_id, dst_id, distance=distance)


def _is(request: dict[str, Any], state: RequestState) -> bool:
    got = request.get("state")
    return got == state or got == state.value or getattr(got, "value", None) == state.value


def _rule_ok(rule_id: str) -> bool:
    rule = get_rule(rule_id)
    state = rule["state"]
    return state == RuleState.OK or state == RuleState.OK.value or getattr(state, "value", None) == "O"


def _replica_available(rse_id: str, did: dict[str, Any]) -> bool:
    try:
        replica = replica_core.get_replica(rse_id, did["scope"], did["name"])
    except ReplicaNotFound:
        return False
    state = replica["state"]
    return state == ReplicaState.AVAILABLE or getattr(state, "value", state) == ReplicaState.AVAILABLE.value


def _submit_once() -> None:
    submitter.GRACEFUL_STOP.clear()
    submitter.submitter(once=True, transfertools=["rta"], filter_transfertool="rta")


def _receive_once() -> None:
    receiver_rta.GRACEFUL_STOP.clear()
    receiver_rta.receiver(once=True)


def _finish_once() -> None:
    finisher.GRACEFUL_STOP.clear()
    finisher.run(once=True)


def _evaluate() -> None:
    judge_evaluator.graceful_stop.clear()
    judge_evaluator.re_evaluator(once=True, did_limit=None)


def _request(rse_id: str, did: dict[str, Any]) -> dict[str, Any] | None:
    try:
        return request_core.get_request_by_did(rse_id=rse_id, **did)
    except RequestNotFound:
        return None


def _wait_request(rse_id: str, did: dict[str, Any], timeout: int = 60) -> dict[str, Any]:
    """Return the destination request once the evaluator has queued it."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        _evaluate()
        found = _request(rse_id, did)
        if found is not None:
            return found
        time.sleep(1)
    pytest.fail("No transfer request for %s at %s" % (did["name"], rse_id))


def _drive(did: dict[str, Any], dst_id: str, rule_id: str, timeout: int) -> None:
    """Submit, receive, and finish until the destination replica and the rule are done."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        _submit_once()
        _receive_once()
        _finish_once()
        if _replica_available(dst_id, did) and _rule_ok(rule_id):
            return
        time.sleep(_CYCLE_SLEEP_S)
    pytest.fail("Rule %s did not reach OK within %ss" % (rule_id, timeout))


def _add_rule(did: dict[str, Any], account: Any, rse_name: str) -> str:
    rule_ids = add_rule(
        dids=[did],
        account=account,
        copies=1,
        rse_expression=rse_name,
        grouping="NONE",
        weight=None,
        lifetime=None,
        locked=False,
        subscription_id=None,
    )
    return rule_ids[0]


def _drop_physical(did: dict[str, Any]) -> None:
    """Remove the bytes at the RSE and leave the catalogue replica in place."""
    from rucio.client.replicaclient import ReplicaClient

    scope = did["scope"]
    scope_name = scope.external if hasattr(scope, "external") else str(scope)
    listed = list(ReplicaClient().list_replicas([{"scope": scope_name, "name": did["name"]}]))
    pfns = [pfn for replica in listed for pfn in replica.get("pfns", {})]
    root_pfns = [pfn for pfn in pfns if pfn.startswith("root://")]
    pfn = (root_pfns or pfns or [None])[0]
    if pfn is None:
        pytest.fail("No PFN to delete for %s" % did["name"])
    parsed = urlparse(pfn)
    host = parsed.hostname or ""
    port = parsed.port or 1094
    env = dict(os.environ)
    env["XrdSecPROTOCOL"] = "gsi"
    env["XrdSecGSISRVNAMES"] = host
    completed = subprocess.run(
        ["xrdfs", "%s:%s" % (host, port), "rm", parsed.path],  # noqa: S603,S607 -- xrdfs is the dev image's XRootD client
        check=False,
        env=env,
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0:
        pytest.fail("xrdfs rm %s failed: %s" % (pfn, completed.stderr or completed.stdout))


def _docker(method: str, path: str, read_body: bool = False) -> tuple[int, bytes]:
    """One Docker Engine API call over the mounted socket."""
    if not os.path.exists(_DOCKER_SOCK):
        raise FileNotFoundError(_DOCKER_SOCK)
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(30)
    try:
        sock.connect(_DOCKER_SOCK)
        sock.sendall(("%s %s HTTP/1.0\r\nHost: localhost\r\n\r\n" % (method, path)).encode())
        chunks = []
        while True:
            chunk = sock.recv(65536)
            if not chunk:
                break
            chunks.append(chunk)
    finally:
        sock.close()
    raw = b"".join(chunks)
    head, _, body = raw.partition(b"\r\n\r\n")
    status = int(head.split()[1])
    return status, body if read_body else b""


def _pause_when_claimed(transfer_id: str) -> None:
    """Pause rta once it has written rta_state for this transfer."""
    bus = get_rta_bus()
    deadline = time.time() + 90
    while time.time() < deadline:
        if bus.kv_get_state(transfer_id):
            status, _body = _docker("POST", "/v1.41/containers/%s/pause" % _CONTAINER)
            if status not in (204, 304):
                pytest.fail("docker pause %s returned %s" % (_CONTAINER, status))
            return
        time.sleep(0.05)
    pytest.fail("rta did not claim %s" % transfer_id)


def _result_count(servers: list[str]) -> int:
    import nats

    async def _count() -> int:
        client = await nats.connect(servers=servers, connect_timeout=5)
        try:
            info = await client.jetstream().stream_info(RESULTS_STREAM)
            return int(info.state.messages)
        finally:
            await client.drain()

    return asyncio.run(_count())


def test_happy_path_rule_becomes_ok(
    containerized_rses: list[tuple[str, str]],
    did_factory: Any,
    root_account: Any,
    nats_servers: list[str],
) -> None:
    """Upload, rule onto another rta RSE, run the conveyor, replica AVAILABLE and rule OK."""
    del nats_servers
    rses = _xrd(containerized_rses)
    src_name, src_id = rses["XRD1"]
    dst_name, dst_id = rses["XRD2"]
    _prepare_rses(src_id, dst_id)
    _ensure_distance(src_id, dst_id)

    did = did_factory.upload_test_file(src_name)
    rule_id = _add_rule(did, root_account, dst_name)
    _wait_request(dst_id, did)
    _drive(did, dst_id, rule_id, _HAPPY_TIMEOUT_S)
    assert _replica_available(dst_id, did)
    assert _rule_ok(rule_id)


def test_bad_source_is_classified_and_retried(
    containerized_rses: list[tuple[str, str]],
    did_factory: Any,
    file_factory: Any,
    root_account: Any,
    nats_servers: list[str],
) -> None:
    """A missing source file fails as SOURCE/ENOENT. The next source then completes the rule."""
    del nats_servers
    rses = _xrd(containerized_rses)
    bad_name, bad_id = rses["XRD1"]
    dst_name, dst_id = rses["XRD2"]
    good_name, good_id = rses["XRD3"]
    _prepare_rses(bad_id, dst_id, good_id)
    _ensure_distance(bad_id, dst_id)
    _ensure_distance(good_id, dst_id)

    path = file_factory.file_generator(size=64)
    did = did_factory.upload_test_file(bad_name, path=path)
    _drop_physical(did)
    rule_id = _add_rule(did, root_account, dst_name)
    _wait_request(dst_id, did)
    _submit_once()

    failed = None
    deadline = time.time() + _HAPPY_TIMEOUT_S
    while time.time() < deadline:
        _receive_once()
        current = _request(dst_id, did)
        if current is not None and _is(current, RequestState.FAILED):
            failed = current
            break
        time.sleep(_CYCLE_SLEEP_S)
    if failed is None:
        pytest.fail("The missing source did not fail the request: %s" % _request(dst_id, did))
    message = failed.get("err_msg") or ""
    assert "SOURCE" in message
    assert "ENOENT" in message or "404" in message

    _finish_once()
    retried = _request(dst_id, did)
    assert retried is not None
    assert not _is(retried, RequestState.FAILED)
    assert (retried.get("retry_count") or 0) >= 1
    assert retried.get("id") != failed.get("id")

    did_factory.upload_test_file(good_name, path=path, scope=did["scope"], name=did["name"])
    _drive(did, dst_id, rule_id, _RETRY_TIMEOUT_S)
    done = _request(dst_id, did)
    if done is not None and done.get("source_rse_id") is not None:
        assert done["source_rse_id"] == good_id
    assert _replica_available(dst_id, did)
    assert _rule_ok(rule_id)


def test_cancel_via_rule_deletion(
    containerized_rses: list[tuple[str, str]],
    did_factory: Any,
    root_account: Any,
    nats_servers: list[str],
) -> None:
    """Deleting the rule writes rta_cancel, and the destination does not become AVAILABLE."""
    rses = _xrd(containerized_rses)
    src_name, src_id = rses["XRD1"]
    dst_name, dst_id = rses["XRD2"]
    _prepare_rses(src_id, dst_id)
    _ensure_distance(src_id, dst_id)

    did = did_factory.upload_test_file(src_name, size=8 * 1024 * 1024)
    rule_id = _add_rule(did, root_account, dst_name)
    _wait_request(dst_id, did)
    _submit_once()
    submitted = _request(dst_id, did)
    assert submitted is not None
    assert submitted.get("external_id"), submitted
    transfer_id = submitted["external_id"]

    delete_rule(rule_id, purge_replicas=False)
    tombstone = _cancel_payload(nats_servers, transfer_id)
    document = validate_cancel(tombstone)
    assert document["transfer_id"] == transfer_id

    for _ in range(5):
        _receive_once()
        time.sleep(1)
    current = _request(dst_id, did)
    if current is not None:
        assert not _is(current, RequestState.FAILED)
        assert not _is(current, RequestState.QUEUED)
    assert not _replica_available(dst_id, did)


def _cancel_payload(servers: list[str], transfer_id: str) -> bytes:
    """Read the Cancel tombstone rule deletion wrote into rta_cancel."""
    import nats
    from nats.js.errors import KeyNotFoundError

    from rucio.transfertool.rta_bus import CANCEL_BUCKET

    async def _read() -> bytes | None:
        client = await nats.connect(servers=servers, connect_timeout=5)
        try:
            bucket = await client.jetstream().key_value(CANCEL_BUCKET)
            try:
                entry = await bucket.get(transfer_id)
            except KeyNotFoundError:
                return None
            return entry.value
        finally:
            await client.drain()

    deadline = time.time() + 30
    while time.time() < deadline:
        found = asyncio.run(_read())
        if found:
            return found
        time.sleep(1)
    pytest.fail("rta_cancel has no tombstone for %s" % transfer_id)


def test_multihop_completes_one_hop_at_a_time(
    containerized_rses: list[tuple[str, str]],
    did_factory: Any,
    root_account: Any,
    nats_servers: list[str],
) -> None:
    """XRD1 → XRD3 → XRD4. The first submit carries only the intermediate hop."""
    del nats_servers
    rses = _xrd(containerized_rses)
    src_name, src_id = rses["XRD1"]
    mid_name, mid_id = rses["XRD3"]
    dst_name, dst_id = rses["XRD4"]
    del mid_name
    _prepare_rses(src_id, mid_id, dst_id)
    _set_flag(mid_id, "available_for_multihop")
    _ensure_distance(src_id, mid_id)
    _ensure_distance(mid_id, dst_id)

    did = did_factory.upload_test_file(src_name)
    rule_id = _add_rule(did, root_account, dst_name)
    _wait_request(dst_id, did)
    _submit_once()

    mid = _request(mid_id, did)
    dest = _request(dst_id, did)
    assert mid is not None, "the first hop did not create an intermediate request"
    assert mid.get("external_id"), mid
    assert dest is not None
    assert not dest.get("external_id"), dest

    _drive(did, dst_id, rule_id, _RETRY_TIMEOUT_S)
    assert _replica_available(mid_id, did)
    assert _replica_available(dst_id, did)
    assert _rule_ok(rule_id)


def test_token_refresh_via_responder(
    containerized_rses: list[tuple[str, str]],
    did_factory: Any,
    root_account: Any,
    nats_servers: list[str],
) -> None:
    """A request on rta.v1.token.def is answered with a bearer token, then the rule finishes."""
    rses = _xrd(containerized_rses)
    src_name, src_id = rses["XRD1"]
    dst_name, dst_id = rses["XRD2"]
    _prepare_rses(src_id, dst_id)
    _ensure_distance(src_id, dst_id)
    did = did_factory.upload_test_file(src_name)
    rule_id = _add_rule(did, root_account, dst_name)
    _wait_request(dst_id, did)
    _submit_once()
    submitted = _request(dst_id, did)
    assert submitted is not None and submitted.get("external_id")

    receiver_rta.GRACEFUL_STOP.clear()
    token_thread = threading.Thread(
        target=receiver_rta.token_responder,
        kwargs={"vo": "def"},
        name="rta-token-test",
        daemon=True,
    )
    token_thread.start()
    try:
        reply = _token_reply(nats_servers, submitted)
    finally:
        receiver_rta.GRACEFUL_STOP.set()
        token_thread.join(timeout=10)
        receiver_rta.GRACEFUL_STOP.clear()

    assert "token" in reply, reply.get("error")
    assert isinstance(reply["token"], str) and reply["token"].count(".") == 2
    assert isinstance(reply.get("exp"), int) and reply["exp"] > 0

    _drive(did, dst_id, rule_id, _HAPPY_TIMEOUT_S)
    assert _rule_ok(rule_id)


def _token_reply(servers: list[str], request: dict[str, Any]) -> dict[str, Any]:
    """Ask the responder until it returns a reply or the retries run out."""
    import nats

    payload = json.dumps({
        "v": 1,
        "transfer_id": request["external_id"],
        "request_id": request["id"],
        "rse_id": request["source_rse_id"],
        "role": "source",
        "min_valid_s": 60,
    }).encode()
    subject = token_subject("def")

    async def _once() -> dict[str, Any]:
        client = await nats.connect(servers=servers, connect_timeout=5)
        try:
            message = await client.request(subject, payload, timeout=5)
        finally:
            await client.drain()
        return json.loads(message.data)

    last: dict[str, Any] = {}
    for _ in range(12):
        try:
            last = asyncio.run(_once())
        except Exception as exc:
            last = {"error": {"code": "CLIENT", "message": str(exc)}}
        if "token" in last:
            return last
        time.sleep(1)
    return last


def test_rta_pause_redelivers_and_rule_reaches_ok(
    containerized_rses: list[tuple[str, str]],
    did_factory: Any,
    root_account: Any,
    nats_servers: list[str],
) -> None:
    """Pausing rta mid-transfer expires the lease. Unpausing redelivers the job and the rule reaches OK."""
    if not os.path.exists(_DOCKER_SOCK):
        pytest.fail("Mount %s into the Rucio container (docker-compose.rta-e2e.yml) to run the restart test." % _DOCKER_SOCK)

    rses = _xrd(containerized_rses)
    src_name, src_id = rses["XRD1"]
    dst_name, dst_id = rses["XRD2"]
    _prepare_rses(src_id, dst_id)
    _ensure_distance(src_id, dst_id)

    did = did_factory.upload_test_file(src_name, size=32 * 1024 * 1024)
    rule_id = _add_rule(did, root_account, dst_name)
    queued = _wait_request(dst_id, did)
    before = _result_count(nats_servers)

    pauser = threading.Thread(target=_pause_when_claimed, args=(queued["id"],), daemon=True)
    pauser.start()
    try:
        _submit_once()
        pauser.join(timeout=120)
        assert not pauser.is_alive()
        paused_count = _result_count(nats_servers)
        if paused_count != before:
            pytest.fail("rta published a result before it was paused (%s -> %s)" % (before, paused_count))
        time.sleep(_LEASE_WAIT_S)
        if _result_count(nats_servers) != before:
            pytest.fail("a result was published while rta was paused")
    finally:
        status, _body = _docker("POST", "/v1.41/containers/%s/unpause" % _CONTAINER)
        if status not in (204, 304):
            pytest.fail("docker unpause %s returned %s" % (_CONTAINER, status))

    time.sleep(5)
    _drive(did, dst_id, rule_id, _RETRY_TIMEOUT_S)
    assert _replica_available(dst_id, did)
    assert _rule_ok(rule_id)
