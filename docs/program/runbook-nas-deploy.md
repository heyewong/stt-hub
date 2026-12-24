# Runbook — stt-hub on the NAS (J8)

> 历史手册：本文件记录 2026-09-13 的 Python Server/J8 现场部署，保留作证据与回滚参考。
> 2026-12-07 起 Rust Server 是主线正式实现；当前构建、部署、切流与回滚以
> [`docs/deploy-playbook.md`](../deploy-playbook.md) 为准。

Deploy, verify, upgrade, roll back and troubleshoot the stt-hub Server and its
JetStream broker on the Synology NAS. Everything below was executed on the real
host; the measured results are in
[`docs/evidence/program/j8-2026-09-13.md`](../evidence/program/j8-2026-09-13.md).

This runbook is written for **one** deployment: the alpha deployment on
`<nas-host>`. It is not a general installer, and it deliberately does not automate
anything that deletes data.

## 1. What is deployed, and what is not

| Piece | Where | Notes |
| --- | --- | --- |
| `stt-hub-server` | NAS, one container, one process | public API + `/internal/v1` + SQLite WAL + the single active outbox publisher + the read-only panel |
| `stt-hub-nats` | NAS, one container | NATS 2.10 + JetStream FileStore, the durable task transport |
| `stt-hub-worker-harness` | NAS, opt-in `harness` profile | **test tooling**, not the deployment: the GPU-free deterministic backend, used to exercise the transport on the real host. Must not be left running. |
| Worker (WhisperX/GPU) | 4070 host | deployed separately; **not** part of this runbook and not started by this compose file |
| Garage | NAS, **pre-existing** | never defined, configured, restarted, mounted or re-bound by this deployment. stt-hub only *points at* it and owns one new bucket. |

There is no second broker, no second queue, no second consumer, no scheduler and
no second Server replica. That is not a tuning choice: one Server process owns
the outbox, and a second replica would create the duplicate-publish window the
outbox design exists to prevent.

## 2. Host facts (measured 2026-09-13)

| Fact | Value |
| --- | --- |
| Model / kernel | DS216+II, `synology_braswell_216+II`, Linux 3.10.108, x86_64 (no AES-NI) |
| CPU / RAM | Celeron N3060, 2 cores; 7 903 MiB total, ~2.7–3.2 GiB available |
| Swap | 6 791 MiB, ~3.5–3.7 GiB in use **before** this deployment (other workloads) |
| `/volume1` | 576 GB, 266 GB free at install time |
| Docker | Docker Engine 24.0.2 (Container Manager), `btrfs`, compose v2.20.1 |
| Addresses | LAN `<nas-lan-ip>` (eth0), Tailscale `<nas-tailnet-ip>` (tailscale0) — **two different interfaces** |
| Docker path | `/usr/local/bin/docker` — not on `sudo`'s `PATH` |

Two host facts drive most of the design:

* the LAN and the tailnet are separate interfaces, so a *per-address* publish is
  what expresses "reachable from both and nowhere else";
* the host already runs ~24 other containers and its swap is heavily used by
  them, so the deployment must not add sustained memory pressure.

## 3. Ports and bindings

| Service | Container | Published on | Why |
| --- | --- | --- | --- |
| Server | 8080 | `<nas-lan-ip>:8188`, `<nas-tailnet-ip>:8188` | LAN **and** tailnet, explicitly, instead of `0.0.0.0` (which would also publish on every docker bridge) |
| NATS client | 4222 | `127.0.0.1:4222`, `<nas-tailnet-ip>:4222` | loopback for local operations, tailnet for the future cross-host Worker. **Never** the LAN address. |
| NATS monitoring | 8222 | `127.0.0.1:8222` | carries stream/consumer names and counts, no auth of its own |

The Server reaches the broker over the compose network as `nats:4222`, not
through the published port.

Reserved ports that must stay untouched (all verified `LISTEN` before `up`):
`3900`, `3905` (Garage + its proxy), `3010` and `222` (forgejo), `8000`/`9100`
(woodpecker), `9000` (fast-note), `7890`/`7897` (mihomo), `3000` (homepage),
`5678` (n8n), `8080` (nocodb), `13000` (nocobase), `8317` (cli-proxy),
`61208` (glances), `8888` (searxng), `8787` (logseq), and the DSM ports.

Pre-flight (the driver checks these and reports free/in-use):

```sh
deploy/nas/build-and-deploy.sh preflight
```

## 4. Paths and ownership

Deployment root: `/volume1/docker/stt-hub/`

| Path | Owner | Mode | Holds |
| --- | --- | --- | --- |
| `app/` | root | 0755 | the unpacked tracked tree the image was built from |
| `compose.env` | root | 0600 | the compose `--env-file` (addresses, ports, tag, bucket) — **no credential** |
| `state/` | 10001:10001 | 0700 | `jobs.db` (+ WAL), `storage/inputs`, `storage/results`, `storage/tmp` |
| `nats/` | 1000:1000 | 0700 | JetStream FileStore |
| `secrets/` | root | 0711 | the six secret files, each 0600 **owned by uid 10001** — see §5 |
| `backups/` | 10001:10001 | 0700 | online backups |

Two ownership facts are easy to get wrong and both cost a failed start-up:

* `secrets/` is **0711**, not 0700. In non-swarm mode `docker compose` does not
  copy a `secrets: file:` into a tmpfs; it **bind-mounts the host file**. The
  container therefore reads the host file as *its own* uid (10001), so a
  root-owned 0600 file is unreadable and the Server exits 1 with
  `PermissionError` on `/run/secrets/stt_hub_client_token`. The file stays 0600
  and is given to uid 10001; the directory is 0711 so a container that mounts
  the *directory* can traverse to a file it owns without being able to list it.
* `state/storage/tmp` must exist before start-up (see §12, symptom 2).

## 5. Secrets

Six files under `/volume1/docker/stt-hub/secrets/`, each mode 0600, owned by
uid 10001. Nothing credential-shaped is ever an `environment:` entry, so
`docker inspect` shows a path, not a value. Shapes and the ranked contract are
documented in `deploy/nas/secrets/README.md`.

| File | Shape | Consumed through |
| --- | --- | --- |
| `stt_hub_client_token` | bare value | `STT_HUB_CLIENT_TOKEN_FILE` |
| `stt_hub_worker_token` | bare value | `STT_HUB_WORKER_TOKEN_FILE` |
| `stt_hub_operator_token` | bare value | `STT_HUB_OPERATOR_TOKEN_FILE` |
| `stt_hub_source_grant_secret` | bare value | `STT_HUB_SOURCE_GRANT_SECRET_FILE` |
| `stt_hub_garage_credentials` | `KEY=VALUE` document (access + secret key) | `STT_HUB_GARAGE_ACCESS_KEY_FILE`, `STT_HUB_GARAGE_SECRET_KEY_FILE` |
| `stt_hub_worker_env` | `KEY=VALUE` document | `STT_HUB_ENV_FILE` in the harness Worker |

Create or repair the four generated ones (idempotent; existing files are only
re-chmodded/re-chowned, never rewritten):

```sh
deploy/nas/build-and-deploy.sh gen-secrets
```

The two operator-supplied files:

```sh
# On the NAS, as root. The Garage secret is copied from the key-creating
# command's own output and is never echoed to a terminal or a log.
umask 077
printf 'STT_HUB_GARAGE_ACCESS_KEY=%s\nSTT_HUB_GARAGE_SECRET_KEY=%s\n' \
  "<key id>" "<secret>" > /volume1/docker/stt-hub/secrets/stt_hub_garage_credentials
chmod 600 /volume1/docker/stt-hub/secrets/stt_hub_garage_credentials
chown 10001:10001 /volume1/docker/stt-hub/secrets/stt_hub_garage_credentials

# The harness Worker's environment document is built from the worker token.
deploy/nas/build-and-deploy.sh harness-env w1
```

**Rotation.** Replace the file in place, keep 0600/uid 10001, and restart only
the consumer: `deploy/nas/build-and-deploy.sh restart server`. Because the
compose file never sets an explicit `<VAR>`, the ranked contract resolves the
`_FILE` and the new value takes effect; nothing has to be edited. Rotating the
Garage credential additionally requires the matching change on the Garage side
(`garage key`), and rotating the worker token requires restarting whichever
Worker presents it. Rotating `stt_hub_worker_token` and forgetting
`stt_hub_worker_env` leaves the harness unable to authenticate — regenerate it
with `harness-env` in the same step.

## 6. First deployment

```sh
# 0. from the workstation, in a clean tree
git status --porcelain          # the image is built from HEAD, not the tree

# 1. look at the host before touching anything
deploy/nas/build-and-deploy.sh preflight

# 2. archive HEAD -> NAS -> docker build  (records the image id)
deploy/nas/build-and-deploy.sh build

# 3. directories, ownership, compose.env
deploy/nas/build-and-deploy.sh prepare

# 4. secrets
deploy/nas/build-and-deploy.sh gen-secrets
#    + the two operator-supplied files from section 5

# 5. the stt-hub-owned Garage bucket and its key (adds one alias; changes nothing existing)
deploy/nas/build-and-deploy.sh garage-bucket stt-hub-alpha stt-hub-alpha

# 6. start
deploy/nas/build-and-deploy.sh up
```

The image is built on the NAS because the workstation is arm64 and the NAS is
x86_64. `build` uses `git archive HEAD`, so the build context is provably the
tracked tree: no `.env`, no database, no local secret can enter the image.

If the build host cannot reach PyPI, the build fails at the `pip install` layer.
No index URL or credential belongs in the Dockerfile; configure the daemon or
the build host's pip instead and record what was used.

## 7. Verifying a deployment

```sh
deploy/nas/build-and-deploy.sh status             # container state + both published addresses
deploy/nas/build-and-deploy.sh verify-endpoints   # liveness, /readyz breakdown, panel auth, metrics
deploy/nas/build-and-deploy.sh fingerprint LABEL  # durable-state fingerprint
```

What to expect:

* `/healthz` answers `{"status":"ok"}` on the compose-network name, on the LAN
  address **and** on the Tailscale address.
* `/readyz` answers `200`. The breakdown should show `database`, `storage`,
  `nyralei_config`, `dispatcher`, `publisher`, `cleanup`, `operator_panel` and
  `garage_config` all ok, and `nyralei` **false** — the legacy upstream check is
  informational on the J5 topology (the JetStream publisher is the outbox
  consumer, the legacy dispatcher is not started) and does not gate readiness.
* `/operator` is `401` without a credential, `403` with a *valid but
  wrong-principal* credential (the client token), and `200` with the operator
  token. `/v1/transcriptions` is `401` with the operator token. `/internal/v1`
  needs all three of `X-Worker-Id`, the worker bearer token and
  `X-Protocol-Version: 1`.
* `/metrics` answers `200`; the line count grows with the set of label values
  observed (168 at first check, ~290 after a few hundred Jobs).

### Transport end-to-end, without a GPU

```sh
deploy/nas/build-and-deploy.sh harness start
deploy/nas/build-and-deploy.sh smoke 1          # 202 -> queued -> processing -> completed
deploy/nas/build-and-deploy.sh harness stop     # ALWAYS stop it again
```

`smoke` prints the observed state path, the result SHA-256 prefix, status counts
and the result document's key names — never a token, filename or transcript.
It proves the NAS-side link, **not** WhisperX/GPU behaviour: the harness runs
`STT_HUB_WORKER_BACKEND=synthetic`.

For a test run that must be inspected or safely cleaned up without exposing a
credential, use the deployment driver's bounded operator helpers:

```sh
deploy/nas/build-and-deploy.sh job-snapshot
deploy/nas/build-and-deploy.sh job-cancel tr_<32 lowercase hex chars>
```

`job-snapshot` prints only recent Job IDs, states, timing, progress and hash
prefixes. `job-cancel` accepts one exact canonical Job ID and prints only the
HTTP status, terminal state and fixed error code; use it only for an identified
test Job. Neither command prints a token, result text or error message.

## 8. Resource observation

```sh
deploy/nas/build-and-deploy.sh resources LABEL   # docker stats, VmRSS/VmHWM, stream state, host free/load/swap
```

Measured on this host (see the evidence file for the raw runs):

| State | Server | NATS |
| --- | --- | --- |
| idle | 54.9 MiB (`VmRSS` 57 960 kB, `VmHWM` 57 960 kB, 10 threads) | 9.3 MiB (`VmRSS` 12 064 kB) |
| 120-job backlog, draining | peak 58 848 kB | peak 12 304 kB |
| one 64 MiB upload in flight | peak 59 252 kB (`VmHWM` 59 744 kB) | peak 13 064 kB |
| one 200 MiB upload in flight | peak 60 200 kB (`VmHWM` 60 332 kB) | peak 10 824 kB |

The budgets are idle ≤ 256 MiB and peak ≤ 512 MiB per the acceptance matrix;
both are met with an order of magnitude of headroom, because the Server streams
uploads to disk and the publisher does not buffer the backlog in memory. The
backlog lives in JetStream, not in the Server.

Host headroom during the runs: `available` stayed at ~2.6–3.3 GiB, load
~2.4–8.2 on 2 cores (the other workloads dominate it), and no sustained
swap-out was observed in the measured windows — see the evidence file for the
exact `pswpin`/`pswpout` deltas and their stated windows. The host already had
~3.5 GiB of swap in use **before** this deployment; that is not stt-hub's.

## 9. Restart, SIGTERM and broker restart

```sh
deploy/nas/build-and-deploy.sh restart server    # compose restart: SIGTERM, then start
deploy/nas/build-and-deploy.sh stop-server       # SIGTERM only, NATS keeps running
deploy/nas/build-and-deploy.sh start-server
```

Compare `fingerprint` before and after: `jobs`, `outbox`, `execution_commands`
and `attempts` counts **and their identity digests** must be identical, and the
JetStream stream/consumer counters must be unchanged. Measured:

* `docker stop -t 30` completed in 3 s, container exit code **0**; the log shows
  `Shutting down` → `transport_disconnected` → `Application shutdown complete`;
  `start` took 2 s; the fingerprint was identical, including the identity
  digests.
* Restarting **NATS** preserved pending (undelivered) messages exactly:
  `messages 179`, `last_seq 179`, `num_pending 15` before and after.

### What a restart does *not* prove

A process restart is **not** a power-cut test. See §11.

## 10. Backup, verify, restore

The backup medium is NAS-local: `/volume1/docker/stt-hub/backups/<label>/`.

```sh
deploy/nas/build-and-deploy.sh backup  j8-online-1   # online snapshot (SQLite backup API) + storage tree
deploy/nas/build-and-deploy.sh verify  j8-online-1   # verifies from a READ-ONLY mount
deploy/nas/build-and-deploy.sh inventory j8-online-1
```

A backup carries its own verification material: the manifest records every
file's SHA-256 and size, the database's structural facts (tables, schema
versions, row counts) read from the snapshot itself, and a content hash over the
file list. `verify` re-derives all of it and refuses a truncated, tampered,
hand-edited or partially-copied backup.

Restore is a **filesystem operation with an explicit target** and never runs
against a live Server:

```sh
deploy/nas/build-and-deploy.sh stop-server
deploy/nas/build-and-deploy.sh restore j8-online-1   # refuses if the Server is up
deploy/nas/build-and-deploy.sh start-server
deploy/nas/build-and-deploy.sh fingerprint after-restore
```

Two behaviours to know before you rely on it:

* **The database returns exactly to the backup point.** Jobs, outbox, commands,
  attempts and their identity digests all match the pre-backup fingerprint.
* **The restore is additive for files and does not roll back the broker.**
  Input/result files created *after* the backup point are left on disk
  (unreferenced by the restored ledger), and JetStream keeps the messages it
  already accepted. Neither is harmful — the database is authoritative, the
  restored outbox has no rows to publish and the consumer has nothing pending —
  but a restored deployment is not byte-identical to the backup instant. If you
  need a clean instant, restore into an empty state directory instead of over a
  used one.

`verify` also fails on a backup directory that contains **files the manifest does
not describe** (J8-R1-03): an artifact with undescribed bytes is not
byte-reproducible, and because `restore` refuses a backup that does not verify,
the extra file blocks a restore instead of being silently carried over.

### Storage high-water mark (set, not unlimited)

`STT_HUB_STORAGE_HIGH_WATER_BYTES` is compared against the Server's **own**
storage directory (`state/storage`: inputs + results + the multipart spool).
Above the line, new intake answers `507 storage_full`; reads, in-flight Jobs and
retention keep working, and nothing is deleted.

The deployment sets **20 GiB (`21474836480`)** in `compose.env`; the derivation
is recorded in `deploy/nas/compose.env.example`. In one line: `/volume1` is
shared (576 GiB total, **256 GiB free** at decision time), the largest input is
250 MiB, and 20 GiB is `<8%` of free space while still absorbing ~11
maximum-size jobs/day sustained.

```sh
# what the container actually has
deploy/nas/build-and-deploy.sh status
ssh <user>@<nas-tailnet-ip> 'sudo /usr/local/bin/docker inspect stt-hub-server \
  --format "{{range .Config.Env}}{{println .}}{{end}}" | grep STORAGE_HIGH_WATER'
# the live verdict, from the panel document
ssh <user>@<nas-tailnet-ip> 'wget -q -O - --header "Authorization: Bearer $(cat …)" http://127.0.0.1:8188/operator.json'
```

Changing it is a compose-environment change plus a restart of **only** the
Server:

```sh
# on the NAS, edit /volume1/docker/stt-hub/compose.env (root, 0600)
sudo sed -i 's/^STT_HUB_STORAGE_HIGH_WATER_BYTES=.*/STT_HUB_STORAGE_HIGH_WATER_BYTES=21474836480/' \
  /volume1/docker/stt-hub/compose.env
deploy/nas/build-and-deploy.sh up          # recreates only what changed
deploy/nas/build-and-deploy.sh verify-endpoints
```

The change is reversible: set `0` (unlimited) and `up` again. Raising the ceiling
never touches existing data.

### Scheduled backups (DSM Task Scheduler)

Backups are taken by the same one-shot container the driver uses, so the task
does **not** depend on the workstation being awake. DSM → Control Panel →
**Task Scheduler** → Create → Scheduled Task → User-defined script, user
`root`, daily at a low-traffic hour (e.g. 03:20):

```sh
#!/bin/sh
# stt-hub online backup + verify. Runs on the NAS as root.
set -e
D=/usr/local/bin/docker
ROOT=/volume1/docker/stt-hub
LABEL="stt-$(date +%Y%m%d-%H%M)"
# 1. online snapshot (SQLite backup API + storage tree)
"$D" run --rm -u 10001:10001 \
  -v "$ROOT/state:/var/lib/stt-hub" -v "$ROOT/backups:/backups" \
  stt-hub-server:j8 \
  python -m stt_hub.operator_ops backup \
    --db /var/lib/stt-hub/jobs.db --storage /var/lib/stt-hub/storage \
    --out "/backups/$LABEL"
# 2. verify from a READ-ONLY mount (fails the task on tamper/missing/extra files)
"$D" run --rm -u 10001:10001 -v "$ROOT/backups:/backups:ro" stt-hub-server:j8 \
  python -m stt_hub.operator_ops verify --backup "/backups/$LABEL"
# 3. retention: keep the 7 newest labels, delete older ones.
#    Labels sort chronologically as 'stt-YYYYMMDD-HHMM', so this is exact.
#    Pruning is the ONLY deletion in this task.
cd "$ROOT/backups" || exit 1
ls -1d stt-* 2>/dev/null | sort -r | tail -n +8 | while read -r old; do
  rm -rf -- "$old"
done
```

Operational notes:

* **Failure alerts.** A non-zero exit makes DSM mark the task failed; enable
  Control Panel → Notification → Email so a failed `verify` reaches you. Treat
  *any* verify failure as "do not restore this label", and take a fresh backup
  rather than repairing in place.
* **Retention policy.** Seven daily labels is a starting point; size it to the
  volume (`df -h /volume1`) and keep a monthly copy elsewhere if the RPO needs
  more than a week. `inventory <label>` lists what a label holds without
  printing private names, and `backup` refuses to overwrite a non-empty label,
  so a date-stamped label never collides.
* **Restore drill.** Once a quarter, verify a label and restore it into an empty
  state directory (never over the live one) per §10, then compare
  `fingerprint before-restore`/`after-restore`. A backup that has never been
  restored is a hope, not a control.
* **Do not** schedule `restore`, `rollback-apply` or `down`; those are
  deliberate, attended operations.

## 11. Durability and RPO statement

State the scope honestly, because "the restart lost nothing" is a weaker claim
than "the power cut lost nothing":

* **What is covered:** a clean process restart, a container stop/start
  (`SIGTERM`), and a NATS container restart with messages pending. In all three,
  the SQLite ledger and the JetStream FileStore were byte-identical across the
  boundary, including a delivery that had been delivered but **not ACKed**
  (`num_ack_pending = 1` before and after the broker restart).
* **What is not covered:** a power cut or a kernel panic. The Server runs SQLite
  in WAL mode with the default synchronous setting and the broker is a
  **single node** with a file store on the same volume. There is no UPS, no
  battery-backed write cache and no second replica. Nothing in this deployment
  claims zero loss across an abrupt power loss; the honest statement is
  "process-crash and restart safe, power-cut loss not characterized".
* `/volume1` is a btrfs volume shared with every other container on the host; the
  deployment's own disk footprint at the time of measurement was a few hundred
  megabytes of inputs and results plus the 1 MiB database.

## 12. Troubleshooting

Each entry was a real failure on this host, with the fix that is now in the
tracked artifacts.

**1. Server exits 1 with `PermissionError: '/run/secrets/stt_hub_client_token'`.**
`docker compose` bind-mounts the host secret file; the container reads it as
uid 10001. The host file was root-owned. Fix: `chown 10001:10001` on every file
in `secrets/`, mode 0600, directory 0711. `gen-secrets` now does this.

**2. Server exits 1 with `MigrationError: migrations directory not found`.**
The wheel was built without `src/stt_hub/server/migrations/*.sql`, because
`packages.find` ships Python packages only. Fix: `[tool.setuptools.package-data]`
declares `"stt_hub.server" = ["migrations/*.sql"]`. Confirm with
`docker run --rm stt-hub-server:j8 ls /usr/local/lib/python3.12/site-packages/stt_hub/server/migrations`.

**3. A large upload answers `400 invalid_request` although the size is under
`STT_HUB_MAX_UPLOAD_BYTES`.** The container's `/tmp` is a 64 MiB tmpfs and the
root filesystem is read-only, so Starlette spooled the whole multipart file part
into RAM and hit ENOSPC (32 MiB worked, 64 MiB did not); the multipart parser
reports that as a parse error, which surfaces as the generic `invalid_request`.
Fix: `TMPDIR=/var/lib/stt-hub/storage/tmp` — the spool is disk-backed and
bounded by `STT_HUB_MAX_UPLOAD_BYTES` instead of by the tmpfs. The directory
must exist before start-up (`prepare` creates it), because `tempfile` silently
falls back to `/tmp` when its configured directory is missing.

**4. `verify` fails with `integrity_check failed: OperationalError: unable to
open database file`, and running it with a writable mount leaves
`db.sqlite3-shm`/`-wal` in the backup.** The online-backup snapshot inherited
the live database's WAL mode, and SQLite cannot open a WAL database read-only
without creating the `-shm` wal-index. Fix: `backup` forces
`PRAGMA journal_mode=DELETE` on the snapshot, so the artifact is one
self-contained file that verifies from read-only media.

**5. The worker cannot `begin`: `401 unauthorized` from `/internal/v1`.** The
`X-Worker-Id` header must equal the Server's `STT_HUB_WORKER_ID` (default `w1`)
*and* the bearer token must match `stt_hub_worker_token`, *and*
`X-Protocol-Version: 1` must be present. A Worker with a different id is
refused; set `STT_HUB_WORKER_ID` in `compose.env` and in the Worker's own
environment to the same value.

**6. The harness Worker keeps showing as offline in the panel.** Correct: the
panel reports the last observation, and a stopped Worker is `stale/offline`, not
healthy. Start it with `harness start`; remember to `harness stop` afterwards.

Other checks:

```sh
# container logs (never contains a token: start-up errors name variables, not values)
ssh <user>@<nas-tailnet-ip> 'sudo /usr/local/bin/docker logs --tail 50 stt-hub-server'
# broker state
ssh <user>@<nas-tailnet-ip> 'wget -q -O - http://127.0.0.1:8222/jsz?streams=1&consumers=1'
# is the deployment still isolated to its own ports?
ssh <user>@<nas-tailnet-ip> 'netstat -ltn | grep -E ":(8188|4222|8222)"'
```

## 13. Upgrade

```sh
git status --porcelain                    # must be clean; the image comes from HEAD
deploy/nas/build-and-deploy.sh build      # new image, same tag; prints the new image id
deploy/nas/build-and-deploy.sh up         # recreates only what changed
deploy/nas/build-and-deploy.sh verify-endpoints
deploy/nas/build-and-deploy.sh fingerprint after-upgrade
```

Migrations run at start-up. `fingerprint` before and after tells you whether the
upgrade touched the ledger; a schema migration is expected to change
`schema_meta`/`schema_versions` (visible in the backup manifest), not the job
rows.

## 14. Rollback

Two independent rollbacks, in increasing severity:

1. **Code rollback.** Check out the previous commit, `build`, `up`. The image
   tag is the same, so record the image id from `build` each time; the previous
   image stays on the host as a dangling image until pruned.
   `stt_hub.operator_ops rollback-preflight` / `rollback-apply` handle the
   *schema* half (it never rewrites migrations 001–004 and never drops a table).
2. **State rollback.** `stop-server` → `restore <label>` → `start-server`, using
   the backup taken immediately before the upgrade. Remember §10: the ledger
   returns to the backup point; storage files and the broker do not.

## 15. Boundaries this deployment must not cross

* **Garage.** The `garage` container and `garage-nginx-proxy` keep their
  localhost binding (`127.0.0.1:3900`, `127.0.0.1:3905`) and their existing
  Tailscale exposure. This deployment only creates one new bucket
  (`stt-hub-alpha`) and points at the existing Garage over the tailnet address.
  It never restarts, reconfigures, mounts or re-binds Garage, and never deletes
  or re-permissions an existing bucket or key. Verify with §16.
* **Other containers.** Nothing in this deployment starts, stops or reconfigures
  anything else on the host. The container inventory before and after must be
  identical except for the stt-hub containers.
* **Secrets.** No credential in git, in the image, in `compose.env`, in an
  `environment:` entry, in a log or in evidence.

## 16. Checking that nothing else was disturbed

```sh
# container inventory: compare against the pre-deployment baseline
ssh <user>@<nas-tailnet-ip> 'sudo /usr/local/bin/docker ps -a --format "{{.Names}}|{{.Image}}|{{.Status}}" | sort'

# Garage: bucket list, key list and per-bucket object counts, before and after
ssh <user>@<nas-tailnet-ip> 'sudo /usr/local/bin/docker exec garage /garage bucket list'
ssh <user>@<nas-tailnet-ip> 'sudo /usr/local/bin/docker exec garage /garage bucket info asset'
```

## 17. Removing the deployment

```sh
deploy/nas/build-and-deploy.sh harness stop     # remove the harness container first
deploy/nas/build-and-deploy.sh down             # stops and removes the two containers + the project network
```

`down` **keeps** `state/`, `nats/`, `secrets/` and `backups/`; deleting those is a
separate, deliberate act. Deleting the `stt-hub-alpha` Garage bucket and its key
is likewise separate and never automatic.
