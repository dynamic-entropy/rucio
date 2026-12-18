# rta demo

A one-command Rucio demo with [rta](https://github.com/dynamic-entropy/rta) in place of FTS. `docker compose up` starts the Rucio server, PostgreSQL, the conveyor daemons, two XRootD storages (HTTPS/WebDAV third-party copy and SciTokens), the INDIGO IAM token issuer used by the Rucio demo, a 3-node NATS JetStream cluster, and one rta agent.

The developer stack in [`etc/docker/dev`](../dev/README.md) is unchanged and still includes FTS. Automated rule-cycle tests stay there. This directory is the operator walkthrough.

## Prerequisites

- Docker Engine and the Docker Compose v2 plugin (`docker compose version`).
- A clone of this repository on the `rta` branch. Compose bind-mounts the tree so the server and daemons run this branch, including `rucio-conveyor-receiver-rta`.
- The first start pulls images and installs `nats-py` into a Docker volume. That needs network access. INDIGO IAM is a Java service and takes a minute or two.

The agent image is `ghcr.io/dynamic-entropy/rta:latest`. Override it with `RTA_IMAGE`:

```bash
export RTA_IMAGE=ghcr.io/dynamic-entropy/rta:latest
```

`RUCIO_TAG` selects the `rucio/rucio-dev` and `rucio/test-xrootd` tag. The default is `latest`.

Port `127.0.0.1:8443` is the Rucio server. Port `127.0.0.1:9464` is rta `/metrics`. Stop the developer compose first if it already publishes `8443`.

## Start

From this directory:

```bash
docker compose up -d
```

That is the whole stack. To scrape rta as well:

```bash
docker compose --profile observability up -d
```

Watch progress with `docker compose ps`. `./bootstrap.sh` waits until `rucio` answers `/ping`, `rta-init` has exited 0, and INDIGO IAM serves its discovery document. `rta-init` runs `rta admin init`, which creates `RTA_JOBS` (3 replicas, 1-day max age), the lane consumers, `RTA_RESULTS`, and the `rta_cancel` / `rta_state` buckets. A single NATS node cannot place those 3 replicas. IAM is a Java process; the first boot is the slow part.

## Bootstrap

`./bootstrap.sh` waits for the server and for `rta-init`, then creates:

- account `demo` (userpass `demo` / `demo`, admin so it can register replicas) and scope `demo`
- RSEs `XRD1` (`xrd1:1094`) and `XRD2` (`xrd2:1095`)
- a `root` protocol at priority 0, used for the upload, and a `davs` protocol at priority 1
- RSE attributes `rta_enabled=True` and `oidc_support=True`
- distance 1 in both directions, a 1 TiB free-space record, and a 1 TiB quota for `root` and `demo` on each RSE

```bash
./bootstrap.sh
```

The script is safe to run again. The database schema and the `root` account (`ddmlab` / `secret`) are created by the `db-init` container, from the same bootstrap values as the Rucio demo. `./bootstrap.sh` does not drop them.

## Upload a file and replicate it

The client inside the Rucio container is account `root` (username `ddmlab`, password `secret`), which is what the commands below use. The file is registered in scope `demo`.

```bash
docker compose exec rucio bash -lc 'echo hello-rta > /tmp/hello.txt'
docker compose exec rucio rucio upload --rse XRD1 --scope demo /tmp/hello.txt
docker compose exec rucio rucio rule add demo:hello.txt --copies 1 --rses XRD2 --grouping NONE
```

`rule add` prints a rule id. The daemons are already running:

| Service | Role |
| --- | --- |
| `judge-evaluator` | Turns the rule into a transfer request |
| `conveyor-submitter` | Publishes one hop to NATS. `[conveyor] transfertool` is `rta` |
| `rta` | HTTPS third-party copy from XRD1 to XRD2, with tokens minted for `https://indigoiam/` |
| `conveyor-receiver-rta` | Applies the result and answers token refresh on `rta.v1.token.def` |
| `conveyor-finisher` | Marks the replica `AVAILABLE` and the rule `OK` |

The submitter sleeps 10 seconds when it has nothing to do, and the judge and finisher sleep 5. A transfer of this file usually reaches `OK` within a minute of the rule being added.

```bash
docker compose exec rucio rucio rule show RULE_ID
docker compose exec rucio rucio replica list file demo:hello.txt --all-states
```

Repeat `rule show` until `state` is `OK`. Both RSEs should then list the file. To follow the pipeline:

```bash
docker compose logs -f rta conveyor-submitter conveyor-receiver-rta conveyor-finisher judge-evaluator
```

## Metrics

rta serves Prometheus metrics on port 9464 and nothing else. From the host:

```bash
curl -s http://127.0.0.1:9464/metrics | head
```

With the `observability` profile, Prometheus scrapes that endpoint. Open <http://127.0.0.1:9090> and query `rta_transfers_finished_total`. The target list is under Status / Targets and should show `rta:9464` up.

## Stop

```bash
docker compose --profile observability down
```

Add `-v` to delete the database, IAM, NATS, and Prometheus volumes and start from an empty catalogue.

## What is configured

`rucio/rucio.cfg` sets:

```ini
[conveyor]
scheme = davs,root
transfertool = rta
filter_transfertool = rta

[rta]
nats_servers = nats://nats:4222,nats://nats-2:4222,nats://nats-3:4222
cluster_name = rta
token_min_valid = 300
jobs_max_age = 86400

[oidc]
admin_issuer = indigoiam
```

`jobs_max_age` is one day, matching the `RTA_JOBS` stream. `cluster_name` is the name in `rta://rta`. The submitter accepts a hop only when both RSEs are disk, `rta_enabled`, `oidc_support`, and `davs`. Upload uses the `root` protocol. On start, the Rucio container builds a grid proxy from the demo user certificate (`/tmp/x509up_u0`, valid 96 hours) so `rucio upload` works from `docker compose exec`. The copy uses `davs` and a bearer token. Root and `demo` each get a 1 TiB quota on both RSEs.

Tokens are not printed. rta asks `conveyor-receiver-rta` for a fresh one when a token is too short.
