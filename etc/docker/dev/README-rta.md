# rta in the Rucio dev environment

`rta` is the HTTPS third-party-copy agent. The dev compose profile `rta` runs NATS JetStream and `ghcr.io/dynamic-entropy/rta` next to the XRootD servers that the `storage` profile already starts. Rucio publishes one hop at a time. The daemons are `conveyor-submitter`, `rucio-conveyor-receiver-rta`, and `conveyor-finisher`.

The operator walkthrough, with rta and a 3-node NATS cluster instead of FTS, is [`etc/docker/demo-rta`](../demo-rta/README.md).

## Start

From the repository root, with the storage and IAM profiles (tokens are minted by indigoiam):

```bash
export DEV_PROFILES=storage,iam,rta
export RTA_IMAGE=ghcr.io/dynamic-entropy/rta:latest   # or a local image
docker compose --file etc/docker/dev/docker-compose.yml \
    --profile storage --profile iam --profile rta up -d
```

`RTA_IMAGE` selects the agent image. The default is `ghcr.io/dynamic-entropy/rta:latest`.

A 3-node JetStream cluster (what `rta admin init` needs when it places 3 replicas) is the same command plus the override:

```bash
docker compose --file etc/docker/dev/docker-compose.yml \
    --file etc/docker/dev/docker-compose.rta-cluster.yml \
    --profile storage --profile iam --profile rta up -d
```

Rucio still dials `nats://nats:4222`. The other two nodes are `nats-2` and `nats-3`.

Inside `dev-rucio-1`:

```bash
tools/run_tests.sh -ir
```

`-r` runs `tools/docker_activate_rta_rses.sh`, which adds a `davs` protocol on XRD1–XRD5 (same port as the container's HTTP TPC endpoint) and sets `rta_enabled=True` and `oidc_support=True`. The root protocol stays priority 0, so an FTS submitter keeps using it. An rta submitter only accepts `davs`.

The generated dev config has:

```ini
[rta]
nats_servers = nats://nats:4222
cluster_name = rta

[conveyor]
scheme = root,davs,http,https,mock,file,magnet
transfertool = fts3
```

Leave `transfertool` as `fts3` for the existing FTS tests. Pass `rta` only to the rta submitter (the test does this). Token minting uses the indigoiam client in `etc/docker/dev/rucio/idpsecrets.json`. The dev default `admin_issuer` is `wlcg`, which is not in that file; the conveyor test points the in-process issuer at `indigoiam`.

## One rule, by hand

Upload with the root/GSI protocol, then ask for a copy onto another rta RSE:

```bash
rucio upload --rse XRD1 --scope test /tmp/file
rucio rule add test:file --copies 1 --rses XRD2
rucio-judge-evaluator --run-once
python3 - <<'PY'
from rucio.daemons.conveyor.submitter import GRACEFUL_STOP, submitter
GRACEFUL_STOP.clear()
submitter(once=True, transfertools=["rta"], filter_transfertool="rta")
PY
rucio-conveyor-receiver-rta --run-once
rucio-conveyor-finisher --run-once
rucio rule show <rule-id>
```

The submitter has no `--transfertool` flag. `[conveyor] transfertool` stays `fts3` so the FTS tests are unchanged; the snippet above passes `rta` for one run. Repeat the receiver until it has pulled the result. A multi-hop rule needs another submitter pass after the first hop is `AVAILABLE`: rta is given only the first hop.

`rta admin init` (the `rta-init` container) creates `RTA_JOBS`, the lane consumers, `RTA_RESULTS`, and the `rta_cancel` / `rta_state` buckets. Cancel from a rule deletion is a key in `rta_cancel`. A missing `rta_state` record younger than one day stays `SUBMITTED`; older than that, `bulk_query` reports it lost.

## Tests

Mocked bus (no Docker):

```bash
tools/pytest.sh -v tests/rucio/transfertool/test_rta.py tests/test_transfertool_rta.py
```

`tests/rucio/transfertool/test_rta.py` is the RAH-18 suite (job build, lanes, `bulk_query` age, cancel, ineligible hops). `tests/test_transfertool_rta.py` is the same checks at the path named for this work, plus cancel timeout and a not-yet-owned state record.

Full rule cycle (containers up, including IAM). The restart test pauses `dev-rta-1` and needs the Docker socket:

```bash
export DEV_PROFILES=storage,iam,rta
export RUCIO_RTA_E2E=1
docker compose --file etc/docker/dev/docker-compose.yml \
    --file etc/docker/dev/docker-compose.rta-cluster.yml \
    --file etc/docker/dev/docker-compose.rta-e2e.yml \
    --profile storage --profile iam --profile rta up -d
docker exec -e RUCIO_RTA_E2E=1 -e DEV_PROFILES=storage,iam,rta \
    dev-rucio-1 tools/pytest.sh -v tests/test_conveyor_rta.py
```

Without `RUCIO_RTA_E2E=1` the conveyor module skips, so a normal `tools/run_tests.sh` does not need the agent. The fork workflow `.github/workflows/rta-conveyor-e2e.yml` runs both suites on pushes to `rta`.

The restart test waits `RTA_LEASE_WAIT_S` seconds (default 150) with the agent paused so the JetStream lease expires, then unpauses it. `RTA_CONTAINER` overrides the container name when the compose project is not `dev`.
