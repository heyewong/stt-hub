#!/usr/bin/env bash
#
# stt-hub NAS deployment driver (J8).
#
# This script runs on the *workstation* and drives the NAS over SSH. It exists
# so the deployment is one reproducible sequence instead of a paragraph of
# copy-paste, and so the build context is provably the tracked tree: the image
# is built from `git archive HEAD`, never from the working tree, so a local
# `.env`, a database, a `secrets/` directory or any other untracked file cannot
# reach the image or the NAS.
#
# It never prints a credential. Secret generation happens *on the NAS*, writes
# to 0600 files and reports only that the file exists and its mode.
#
# Remote scripts are shipped as files (`scp`) rather than inlined into an SSH
# command line. Quoting a multi-line script through `ssh "sudo -S sh -c '...'"`
# is where a deployment driver silently changes meaning; a file has no such
# failure mode, and it is also what makes the exact remote step reviewable.
#
# Usage (see docs/program/runbook-nas-deploy.md for the full procedure):
#
#   deploy/nas/build-and-deploy.sh preflight        # host facts, reserved + candidate ports
#   deploy/nas/build-and-deploy.sh gen-secrets      # create any missing secret file
#   deploy/nas/build-and-deploy.sh build            # archive -> NAS -> docker build
#   deploy/nas/build-and-deploy.sh prepare          # dirs + ownership + compose.env
#   deploy/nas/build-and-deploy.sh up               # compose up -d
#   deploy/nas/build-and-deploy.sh status           # compose ps + health summary
#   deploy/nas/build-and-deploy.sh down             # compose down (keeps volumes)
#   deploy/nas/build-and-deploy.sh backup LABEL     # online backup into backups/LABEL
#   deploy/nas/build-and-deploy.sh verify LABEL     # verify a backup
#   deploy/nas/build-and-deploy.sh job-snapshot     # safe recent Job metadata
#   deploy/nas/build-and-deploy.sh job-cancel ID   # cancel one exact Job ID
#
# Environment overrides:
#
#   STT_HUB_NAS_HOST      ssh target                  (required, e.g. <user>@<nas-host>)
#   STT_HUB_NAS_ROOT      deployment root on the NAS   (default /volume1/docker/stt-hub)
#   STT_HUB_NAS_SUDO_PW   file holding the sudo password (default
#                         ~/.config/stt-hub/nas-sudo.pw). The password is read
#                         from a local file and piped to `sudo -S`; it is never
#                         an argument, never echoed and never in the repository.
#
# The script is deliberately *not* wired into CI: it performs a real deployment
# on a real host, which is an explicitly authorized, operator-visible action.

set -euo pipefail

NAS_HOST="${STT_HUB_NAS_HOST:-}"
NAS_ROOT="${STT_HUB_NAS_ROOT:-/volume1/docker/stt-hub}"
SUDO_PW_FILE="${STT_HUB_NAS_SUDO_PW:-$HOME/.config/stt-hub/nas-sudo.pw}"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

# Docker on this Synology is at an absolute path and is not on sudo's PATH.
DOCKER=/usr/local/bin/docker

say() { printf '==> %s\n' "$*"; }
die() { printf 'error: %s\n' "$*" >&2; exit 1; }

require_nas_host() {
  [[ -n "$NAS_HOST" ]] || die "STT_HUB_NAS_HOST is required; set it to the SSH target for the NAS"
}

nas() {
  require_nas_host
  ssh -o BatchMode=yes -o ConnectTimeout=15 "$NAS_HOST" "$@"
}

# Run a command on the NAS as root. The password comes from a local 0600 file
# and travels over stdin to `sudo -S`; it is never part of an argument list.
nas_sudo() {
  require_nas_host
  [[ -r "$SUDO_PW_FILE" ]] || die "missing sudo password file: $SUDO_PW_FILE"
  local pw
  pw="$(cat "$SUDO_PW_FILE")"
  printf '%s\n' "$pw" | ssh -o BatchMode=yes -o ConnectTimeout=15 "$NAS_HOST" \
    "sudo -S -p '' $*"
}

# Copy a local file to the NAS.
#
# `scp` is *not* used: the NAS's sshd has the SFTP subsystem disabled, so the
# modern scp (which speaks SFTP) fails with "Connection closed" while the
# legacy protocol needs `-O`. `ssh host 'cat > path' < local` needs neither and
# rides the one transport already proven to work.
copy_to_nas() {
  local local_file="$1" remote_path="$2"
  nas "cat > $remote_path" <"$local_file"
}

# Ship a local script to the NAS and run it as root. `$@` after the script path
# is passed through as positional parameters.
run_remote_script() {
  local local_script="$1"; shift
  local remote="/tmp/stt-hub-step-$$.sh"
  copy_to_nas "$local_script" "$remote"
  nas_sudo "sh $remote $(printf '%q ' "$@")"
  nas "rm -f $remote" >/dev/null 2>&1 || true
}

compose() {
  nas_sudo "$DOCKER compose --env-file $NAS_ROOT/compose.env -f $NAS_ROOT/app/deploy/nas/compose.yaml $*"
}

# --------------------------------------------------------------------------- #
# preflight
# --------------------------------------------------------------------------- #
cmd_preflight() {
  local script
  script="$(mktemp)"
  cat >"$script" <<REMOTE
set -e
echo "--- identity"
hostname
uname -a
echo "--- memory (MiB)"
free -m
echo "--- load / swap activity (DSM has no vmstat; /proc/vmstat deltas instead)"
cat /proc/loadavg
grep -E '^(pswpin|pswpout)' /proc/vmstat
sleep 3
echo "after 3s:"
grep -E '^(pswpin|pswpout)' /proc/vmstat
echo "--- disk"
df -h /volume1
echo "--- docker server"
$DOCKER version --format '{{.Server.Version}}'
echo "--- containers (baseline count)"
$DOCKER ps -aq | wc -l
echo "--- candidate ports"
for p in \${STT_HUB_SERVER_PORT:-8188} \${STT_HUB_NATS_PORT:-4222} \${STT_HUB_NATS_MONITOR_PORT:-8222}; do
  if netstat -ltn 2>/dev/null | awk '{print \$4}' | grep -q ":\$p\$"; then
    echo "port \$p: IN USE"
  else
    echo "port \$p: free"
  fi
done
echo "--- reserved ports that must stay untouched (must all be LISTEN)"
for p in 3900 3905 3010 8000 9100 9000 7890 7897 3000 5678 8080 8317 61208; do
  if netstat -ltn 2>/dev/null | awk '{print \$4}' | grep -q ":\$p\$"; then
    echo "reserved \$p: listening"
  else
    echo "reserved \$p: not listening"
  fi
done
REMOTE
  run_remote_script "$script"
  rm -f "$script"
}

# --------------------------------------------------------------------------- #
# gen-secrets
#
# Ownership, not just mode, is load-bearing here. `docker compose` outside swarm
# mode does **not** copy a `secrets: file:` into the container's tmpfs the way
# `docker service create` does: it bind-mounts the host file at
# `/run/secrets/<name>`. The container therefore reads the *host* file with the
# *container process's* uid, which is 10001 (the image's service user). A
# root-owned 0600 file is readable by the operator and by root and by nobody
# else, so the Server starts, fails to read its client token and exits 1 - which
# is exactly what happened on the first J8 attempt and is recorded in the
# evidence file.
#
# The fix keeps the file at 0600 and gives it to the account the container runs
# as. The operator retains access through sudo (the deployment root is 0700 and
# owned by the operator, so nothing about this is world-readable).
# --------------------------------------------------------------------------- #
cmd_gen_secrets() {
  local script
  script="$(mktemp)"
  cat >"$script" <<REMOTE
set -e
d=$NAS_ROOT/secrets
mkdir -p "\$d"
# 0711, not 0700: the directory holds 0600 files, but anything that mounts it
# as a *directory* (the smoke/verification containers mount it at /run/secrets)
# has to be able to traverse to a file it owns. Execute-without-read lets the
# container reach "stt_hub_client_token" and still denies it the ability to
# list what else is there; the files themselves stay unreadable to everyone but
# their owner.
chmod 711 "\$d"
gen() {
  if [ -s "\$d/\$1" ]; then
    echo "present \$1"
  else
    ( umask 077; openssl rand -hex 32 > "\$d/\$1" )
    echo "created \$1"
  fi
  # 0600 and owned by the container's uid: see the comment above this function.
  chmod 600 "\$d/\$1"
  chown 10001:10001 "\$d/\$1"
  echo "        mode \$(stat -c %a "\$d/\$1") owner \$(stat -c %u "\$d/\$1") bytes \$(stat -c %s "\$d/\$1")"
}
gen stt_hub_client_token
gen stt_hub_worker_token
gen stt_hub_operator_token
gen stt_hub_source_grant_secret
for f in stt_hub_garage_credentials stt_hub_worker_env; do
  if [ -s "\$d/\$f" ]; then
    chmod 600 "\$d/\$f"
    chown 10001:10001 "\$d/\$f"
    echo "present \$f mode \$(stat -c %a "\$d/\$f") owner \$(stat -c %u "\$d/\$f") (operator-supplied)"
  else
    echo "MISSING \$f (operator-supplied; see the runbook - not generated here)"
  fi
done
echo "--- directory listing (modes and owners only)"
ls -ln "\$d" | awk '{print \$1, \$3, \$4, \$9}'
REMOTE
  run_remote_script "$script"
  rm -f "$script"
}

# --------------------------------------------------------------------------- #
# harness-env
#
# Builds the `harness` profile's worker environment document from the worker
# token that already exists, so the token is copied host-side and never passes
# through this workstation, a log or a command line.
#
# Why a document at all: `stt_hub.worker.WorkerConfig.from_env` reads
# `STT_HUB_WORKER_TOKEN` directly and does **not** resolve a `_FILE` indirection
# for the Worker's own token (J4 behaviour). Passing it as a container
# `environment:` entry would put it in `docker inspect`, so the harness gets an
# `STT_HUB_ENV_FILE` instead - a file that `stt_hub.secrets.load_environ` parses
# into a mapping without ever writing to `os.environ`.
# --------------------------------------------------------------------------- #
cmd_harness_env() {
  local worker_id="${1:-w1}"
  [[ "$worker_id" =~ ^[A-Za-z0-9._-]+$ ]] || die "worker id must match [A-Za-z0-9._-]+"
  local script
  script="$(mktemp)"
  cat >"$script" <<REMOTE
set -e
d=$NAS_ROOT/secrets
umask 077
src="\$d/stt_hub_worker_token"
dst="\$d/stt_hub_worker_env"
[ -s "\$src" ] || { echo "no worker token at \$src; run \`gen-secrets\` first" >&2; exit 1; }
{
  echo "STT_HUB_WORKER_ID=$worker_id"
  printf 'STT_HUB_WORKER_TOKEN=%s\n' "\$(cat "\$src")"
  echo "STT_HUB_SERVER_URL=http://server:8080"
  echo "STT_HUB_NATS_URL=nats://nats:4222"
  echo "STT_HUB_WORKER_BACKEND=synthetic"
  echo "STT_HUB_WORKER_MODELS=whisperx-large-v3"
} > "\$dst"
chmod 600 "\$dst"
chown 10001:10001 "\$dst"
echo "wrote \$dst mode \$(stat -c %a \$dst) owner \$(stat -c %u \$dst); keys only:"
sed -n 's/^\(STT_HUB_[A-Z_]*\)=.*/\1/p' "\$dst" | sed 's/^/  /'
REMOTE
  run_remote_script "$script"
  rm -f "$script"
}

# --------------------------------------------------------------------------- #
# build
# --------------------------------------------------------------------------- #
cmd_build() {
  local sha tarball remote script
  sha="$(git -C "$REPO_ROOT" rev-parse HEAD)"
  if [[ -n "$(git -C "$REPO_ROOT" status --porcelain)" ]]; then
    say "WARNING: working tree is dirty; the image is built from HEAD ($sha), not from the tree"
  fi
  tarball="/tmp/stt-hub-${sha:0:12}.tgz"
  remote="/tmp/stt-hub-${sha:0:12}.tgz"

  say "archiving tracked files at $sha (git archive; no untracked file can be included)"
  git -C "$REPO_ROOT" archive --format=tar.gz -o "$tarball" HEAD
  say "archive size: $(wc -c <"$tarball") bytes"

  say "copying to the NAS"
  copy_to_nas "$tarball" "$remote"

  script="$(mktemp)"
  cat >"$script" <<REMOTE
set -e
mkdir -p $NAS_ROOT/app
rm -rf $NAS_ROOT/app
mkdir -p $NAS_ROOT/app
tar -xzf $remote -C $NAS_ROOT/app
rm -f $remote
cd $NAS_ROOT/app
$DOCKER build -f deploy/nas/Dockerfile -t stt-hub-server:j8 .
REMOTE
  say "unpacking into $NAS_ROOT/app and building the image on the NAS"
  run_remote_script "$script"
  rm -f "$script" "$tarball"

  say "image identity (no-trunc)"
  nas_sudo "$DOCKER images --no-trunc --format '{{.Repository}}:{{.Tag}} {{.ID}} {{.CreatedAt}} {{.Size}}' stt-hub-server"
}

# --------------------------------------------------------------------------- #
# prepare
#
# Creates the deployment root's directories with the ownership the two
# containers need, and installs `compose.env` from the tracked template if it
# does not exist. Idempotent, and deliberately non-destructive: an existing
# `compose.env` is never overwritten, because an operator's local address or
# port change must survive a re-run.
#
# Ownership is the part that is easy to get wrong on Synology:
#   state/    uid 10001 (the Server image's service user) - SQLite + artifacts
#   nats/     uid 1000  (the nats image's user)          - JetStream FileStore
#   secrets/  operator-owned directory, 0600 files owned by uid 10001 (the
#             container reads the *host* file through a compose bind mount, so
#             the container's uid must be able to read it - see gen-secrets)
#   backups/  uid 10001                                   - one-shot backup
# --------------------------------------------------------------------------- #
cmd_prepare() {
  local script
  script="$(mktemp)"
  cat >"$script" <<REMOTE
set -e
[ -d $NAS_ROOT/app/deploy/nas ] || { echo "$NAS_ROOT/app is not unpacked; run \`build\` first" >&2; exit 1; }
for d in state nats backups; do
  mkdir -p $NAS_ROOT/\$d
done
# The Server's spool directory must exist before the process starts: it is the
# TMPDIR the compose file points Python's `tempfile` at, and `tempfile` silently
# falls back to /tmp (a 64 MiB tmpfs) when the configured directory is missing -
# which is how a 64 MiB upload became a 400 on the first J8 attempt.
mkdir -p $NAS_ROOT/state/storage/tmp
chown 10001:10001 $NAS_ROOT/state
chmod 700 $NAS_ROOT/state
chown -R 10001:10001 $NAS_ROOT/state/storage
chmod 700 $NAS_ROOT/state/storage/tmp
chown 1000:1000 $NAS_ROOT/nats
chmod 700 $NAS_ROOT/nats
chown 10001:10001 $NAS_ROOT/backups
chmod 700 $NAS_ROOT/backups
if [ -f $NAS_ROOT/compose.env ]; then
  echo "compose.env present (left as is)"
else
  cp $NAS_ROOT/app/deploy/nas/compose.env.example $NAS_ROOT/compose.env
  chmod 600 $NAS_ROOT/compose.env
  echo "compose.env installed from the tracked template"
fi
echo "--- deployment root"
ls -la $NAS_ROOT
REMOTE
  say "preparing $NAS_ROOT"
  run_remote_script "$script"
  rm -f "$script"
}

# --------------------------------------------------------------------------- #
# up / restart / status / down
# --------------------------------------------------------------------------- #
cmd_up() {
  say "starting the deployment"
  compose "up -d"
  compose "ps"
}

# `compose restart` sends SIGTERM, waits `stop_grace_period`, and starts the
# container again with the same bind mounts. That is the "process restart"
# probe: SQLite, the outbox and the JetStream FileStore must all come back with
# the state they had. It is *not* a power-cut probe (see the runbook's RPO
# statement).
cmd_restart() {
  local service="${1:-server}"
  say "restarting $service (SIGTERM, then start)"
  compose "restart $service"
  compose "ps"
}

cmd_status() {
  local nas_lan_ip="${STT_HUB_NAS_LAN_IP:-}"
  local nas_tailnet_ip="${STT_HUB_NAS_TAILSCALE_IP:-}"
  [[ -n "$nas_lan_ip" ]] || die "STT_HUB_NAS_LAN_IP is required for the LAN health check"
  [[ -n "$nas_tailnet_ip" ]] || die "STT_HUB_NAS_TAILSCALE_IP is required for the tailnet health check"
  compose "ps"
  local script
  script="$(mktemp)"
  cat >"$script" <<REMOTE
echo "--- server /healthz (LAN address)"
wget -q -O - http://$nas_lan_ip:8188/healthz 2>/dev/null || echo "(LAN address unreachable)"
echo
echo "--- server /healthz (Tailscale address)"
wget -q -O - http://$nas_tailnet_ip:8188/healthz 2>/dev/null || echo "(tailnet address unreachable)"
echo
echo "--- nats /healthz (loopback monitoring)"
wget -q -O - http://127.0.0.1:8222/healthz 2>/dev/null || echo "(monitor endpoint unreachable)"
echo
echo "--- host headroom"
free -m | head -2
cat /proc/loadavg
REMOTE
  run_remote_script "$script"
  rm -f "$script"
}

cmd_down() {
  say "stopping the deployment (bind-mounted state is kept)"
  compose "down"
}

# --------------------------------------------------------------------------- #
# backup / verify
#
# The backup runs in a **separate one-shot container** rather than inside the
# running Server: `docker exec` would run it as the Server's uid inside the
# Server's own read-only root filesystem, and the backup output has to land on
# the host's backup directory. The one-shot container mounts the live state
# (read-write: SQLite's online-backup API opens the source database) and the
# backup directory, and runs as the same uid so the files it writes are the
# same identity the Server uses.
# --------------------------------------------------------------------------- #
cmd_backup() {
  local label="${1:-manual}"
  [[ "$label" =~ ^[A-Za-z0-9._-]+$ ]] || die "label must match [A-Za-z0-9._-]+"
  local script
  script="$(mktemp)"
  cat >"$script" <<REMOTE
set -e
mkdir -p $NAS_ROOT/backups
chown 10001:10001 $NAS_ROOT/backups
chmod 700 $NAS_ROOT/backups
$DOCKER run --rm -u 10001:10001 \\
  -v $NAS_ROOT/state:/var/lib/stt-hub \\
  -v $NAS_ROOT/backups:/backups \\
  stt-hub-server:j8 \\
  python -m stt_hub.operator_ops backup \\
    --db /var/lib/stt-hub/jobs.db \\
    --storage /var/lib/stt-hub/storage \\
    --out /backups/$label
REMOTE
  say "online backup -> $NAS_ROOT/backups/$label"
  run_remote_script "$script"
  rm -f "$script"
}

cmd_verify() {
  local label="${1:?usage: verify LABEL}"
  [[ "$label" =~ ^[A-Za-z0-9._-]+$ ]] || die "label must match [A-Za-z0-9._-]+"
  local script
  script="$(mktemp)"
  cat >"$script" <<REMOTE
set -e
$DOCKER run --rm -u 10001:10001 \\
  -v $NAS_ROOT/backups:/backups:ro \\
  stt-hub-server:j8 \\
  python -m stt_hub.operator_ops verify --backup /backups/$label
REMOTE
  say "verify $NAS_ROOT/backups/$label"
  run_remote_script "$script"
  rm -f "$script"
}

# `restore` refuses to run while the Server container is up. `operator_ops
# restore` is a filesystem operation with an explicit target and the J7 contract
# says it never touches a running Server; enforcing that here rather than
# documenting it is the difference between a rule and a hope. It also demands
# `--overwrite`, because restoring over an existing database is destructive and
# has to be an explicit choice.
cmd_restore() {
  local label="${1:?usage: restore LABEL}"
  [[ "$label" =~ ^[A-Za-z0-9._-]+$ ]] || die "label must match [A-Za-z0-9._-]+"
  local running
  running="$(nas_sudo "$DOCKER ps --filter name=stt-hub-server --filter status=running --format '{{.Names}}'" | tr -d '\r')"
  if [[ -n "$running" ]]; then
    die "the Server container is running ($running); stop it first: $0 stop-server"
  fi
  local script
  script="$(mktemp)"
  cat >"$script" <<REMOTE
set -e
$DOCKER run --rm -u 10001:10001 \\
  -v $NAS_ROOT/state:/var/lib/stt-hub \\
  -v $NAS_ROOT/backups:/backups:ro \\
  stt-hub-server:j8 \\
  python -m stt_hub.operator_ops restore \\
    --backup /backups/$label \\
    --db /var/lib/stt-hub/jobs.db \\
    --storage /var/lib/stt-hub/storage \\
    --overwrite
REMOTE
  say "restoring $NAS_ROOT/backups/$label over the live state"
  run_remote_script "$script"
  rm -f "$script"
}

cmd_inventory() {
  local label="${1:?usage: inventory LABEL}"
  [[ "$label" =~ ^[A-Za-z0-9._-]+$ ]] || die "label must match [A-Za-z0-9._-]+"
  local script
  script="$(mktemp)"
  cat >"$script" <<REMOTE
set -e
$DOCKER run --rm -u 10001:10001 \\
  -v $NAS_ROOT/backups:/backups:ro \\
  stt-hub-server:j8 \\
  python -m stt_hub.operator_ops inventory --backup /backups/$label
REMOTE
  say "inventory $NAS_ROOT/backups/$label"
  run_remote_script "$script"
  rm -f "$script"
}

cmd_stop_server() {
  say "stopping the Server only (NATS keeps running)"
  compose "stop server"
}

cmd_start_server() {
  say "starting the Server"
  compose "start server"
  sleep 15
  compose "ps"
}

# --------------------------------------------------------------------------- #
# garage-bucket
#
# Creates a bucket that belongs to stt-hub and a key scoped to it, and writes
# the credential document the Server mounts. Three hard rules, all enforced by
# the shape of the script rather than by operator discipline:
#
#   * `garage bucket create` only ever *adds* an alias. Nothing in this script
#     deletes, renames or re-permissions an existing bucket or key; the
#     existing aliases are listed before and after so the operator can see that
#     for themselves.
#   * the secret key is never printed. It is parsed out of `garage key create`'s
#     own output and written straight into the 0600 secret file; only the public
#     key id is echoed.
#   * no Garage *configuration* or *layout* is touched - no daemon.json, no
#     `garage layout`/`garage node` command, no container restart. This is a
#     tenant operation on an already-configured cluster, which is why it does
#     not need a decision proposal.
# --------------------------------------------------------------------------- #
cmd_garage_bucket() {
  local bucket="${1:-stt-hub-alpha}"
  local keyname="${2:-stt-hub-alpha}"
  [[ "$bucket" =~ ^[A-Za-z0-9._-]+$ ]] || die "bucket must match [A-Za-z0-9._-]+"
  [[ "$keyname" =~ ^[A-Za-z0-9._-]+$ ]] || die "key name must match [A-Za-z0-9._-]+"
  local script
  script="$(mktemp)"
  cat >"$script" <<REMOTE
set -e
D=$DOCKER
d=$NAS_ROOT/secrets
umask 077
cred="\$d/stt_hub_garage_credentials"

echo "--- buckets BEFORE"
\$D exec garage /garage bucket list 2>/dev/null

if \$D exec garage /garage bucket list 2>/dev/null | grep -qE "[[:space:]]$bucket([[:space:]]|\$)"; then
  echo "bucket $bucket already exists; left as is"
else
  echo "--- creating bucket $bucket (adds one alias, changes nothing existing)"
  \$D exec garage /garage bucket create $bucket 2>/dev/null
fi

if [ -s "\$cred" ]; then
  echo "credential document already present (mode \$(stat -c %a \$cred)); not regenerating"
else
  echo "--- creating key $keyname"
  out=\$(\$D exec garage /garage key create $keyname 2>/dev/null)
  id=\$(printf '%s\n' "\$out" | sed -n 's/^Key ID:[[:space:]]*//p' | tr -d '\r')
  sec=\$(printf '%s\n' "\$out" | sed -n 's/^Secret key:[[:space:]]*//p' | tr -d '\r')
  if [ -z "\$id" ] || [ -z "\$sec" ]; then
    echo "could not parse \`garage key create\` output; nothing written" >&2
    exit 1
  fi
  printf 'STT_HUB_GARAGE_ACCESS_KEY=%s\nSTT_HUB_GARAGE_SECRET_KEY=%s\n' "\$id" "\$sec" > "\$cred"
  chmod 600 "\$cred"
  echo "wrote \$cred for key id \$id (secret key never printed)"
fi

echo "--- granting read+write on $bucket to key $keyname"
\$D exec garage /garage bucket allow --read --write $bucket --key $keyname 2>&1 | grep -v "INFO" || true

echo "--- buckets AFTER"
\$D exec garage /garage bucket list 2>/dev/null
echo "--- $bucket info"
\$D exec garage /garage bucket info $bucket 2>/dev/null | grep -E "Bucket:|Size:|Objects:|Global alias:|Permissions|^RW|^RO"
REMOTE
  run_remote_script "$script"
  rm -f "$script"
}

# --------------------------------------------------------------------------- #
# verify-endpoints / smoke
#
# Both run a tracked Python script from the Server image on the compose network,
# with the secret directory mounted read-only. They are the *functional*
# acceptance steps: the endpoint check measures liveness on both published
# bindings, the readiness breakdown, the three-principal separation and the
# metrics surface; the smoke check drives one or more Jobs through
# public create -> outbox -> JetStream -> Worker begin/source/complete -> public
# result. Neither prints a credential.
# --------------------------------------------------------------------------- #
cmd_verify_endpoints() {
  local nas_lan_ip="${STT_HUB_NAS_LAN_IP:-}"
  local nas_tailnet_ip="${STT_HUB_NAS_TAILSCALE_IP:-}"
  [[ -n "$nas_lan_ip" ]] || die "STT_HUB_NAS_LAN_IP is required for endpoint verification"
  [[ -n "$nas_tailnet_ip" ]] || die "STT_HUB_NAS_TAILSCALE_IP is required for endpoint verification"
  local script
  script="$(mktemp)"
  cat >"$script" <<REMOTE
set -e
$DOCKER run --rm --network stt-hub_default -u 10001:10001 \\
  -v $NAS_ROOT/secrets:/run/secrets:ro \\
  -v $NAS_ROOT/app/deploy/nas:/smoke:ro \\
  stt-hub-server:j8 python /smoke/verify_endpoints.py \\
    --server http://server:8080 \\
    --public http://$nas_lan_ip:8188 \\
    --public http://$nas_tailnet_ip:8188
REMOTE
  say "verifying endpoints (liveness, readiness breakdown, panel auth, metrics)"
  run_remote_script "$script"
  rm -f "$script"
}

cmd_smoke() {
  local jobs="${1:-1}"
  local no_wait=""
  [[ "$jobs" =~ ^[0-9]+$ ]] || die "job count must be a number"
  if [[ "${2:-}" == "--no-wait" ]]; then
    no_wait="--no-wait"
  elif [[ -n "${2:-}" ]]; then
    die "usage: smoke [JOBS] [--no-wait]"
  fi
  local script
  script="$(mktemp)"
  cat >"$script" <<REMOTE
set -e
$DOCKER run --rm --network stt-hub_default -u 10001:10001 \\
  -v $NAS_ROOT/secrets:/run/secrets:ro \\
  -v $NAS_ROOT/app/deploy/nas:/smoke:ro \\
  stt-hub-server:j8 python /smoke/smoke_public_e2e.py \\
    --server http://server:8080 --jobs $jobs $no_wait
REMOTE
  if [[ -n "$no_wait" ]]; then
    say "creating $jobs Job(s) without waiting (deliberate backlog)"
  else
    say "driving $jobs Job(s) through the NAS transport"
  fi
  run_remote_script "$script"
  rm -f "$script"
}

cmd_job_snapshot() {
  local script
  script="$(mktemp)"
  cat >"$script" <<REMOTE
set -e
$DOCKER exec stt-hub-server python -c '
import json
from pathlib import Path
import httpx

token = Path("/run/secrets/stt_hub_operator_token").read_text(encoding="utf-8").strip()
body = httpx.get(
    "http://127.0.0.1:8080/operator.json",
    headers={"Authorization": "Bearer " + token},
    timeout=10,
).json()
for job in (body.get("jobs") or [])[:10]:
    print(json.dumps({
        "job_id": job.get("job_id"),
        "status": job.get("status"),
        "created_at": job.get("created_at"),
        "size_bytes": job.get("size_bytes"),
        "input_sha256_prefix": str(job.get("input_sha256") or "")[:12],
        "active_attempt_phase": job.get("active_attempt_phase"),
        "progress": job.get("progress"),
        "progress_source": job.get("progress_source"),
        "attempt_count": job.get("attempt_count"),
        "last_activity_age_seconds": job.get("last_activity_age_seconds"),
        "error_present": job.get("error") is not None,
    }, sort_keys=True))
'
REMOTE
  say "reading safe recent Job metadata (ids, states, timing and hashes only)"
  run_remote_script "$script"
  rm -f "$script"
}

cmd_job_cancel() {
  local job_id="${1:?usage: job-cancel tr_<32 lowercase hex chars>}"
  [[ "$job_id" =~ ^tr_[0-9a-f]{32}$ ]] || die "job id must match tr_<32 lowercase hex chars>"
  local script
  script="$(mktemp)"
  cat >"$script" <<REMOTE
set -e
$DOCKER exec stt-hub-server python -c '
import json
from pathlib import Path
import httpx

job_id = "$job_id"
token = Path("/run/secrets/stt_hub_client_token").read_text(encoding="utf-8").strip()
response = httpx.post(
    "http://127.0.0.1:8080/v1/transcriptions/" + job_id + "/cancel",
    headers={"Authorization": "Bearer " + token},
    timeout=10,
)
body = response.json()
error = body.get("error") or {}
print(json.dumps({
    "http_status": response.status_code,
    "job_status": body.get("status"),
    "error_code": error.get("code"),
}, sort_keys=True))
'
REMOTE
  say "cancelling one exact Job through the public route (status only)"
  run_remote_script "$script"
  rm -f "$script"
}

# --------------------------------------------------------------------------- #
# resources
#
# One snapshot of what the two containers actually cost on this host: container
# memory/CPU, the main process's VmRSS/VmHWM and thread count, the JetStream
# stream state, the host's free memory / load / swap-in+swap-out counters and
# the deployment's disk footprint. Repeated snapshots taken while a backlog is
# created and drained are what the J8 resource evidence is built from; this
# command exists so the *shape* of the measurement is reproducible and so a
# later operator can re-measure the same numbers.
# --------------------------------------------------------------------------- #
cmd_resources() {
  local label="${1:-snapshot}"
  [[ "$label" =~ ^[A-Za-z0-9._-]+$ ]] || die "label must match [A-Za-z0-9._-]+"
  local script
  script="$(mktemp)"
  cat >"$script" <<REMOTE
echo "=== snapshot $label \$(date -u +%Y-%m-%dT%H:%M:%SZ) ==="
echo "--- docker stats"
$DOCKER stats --no-stream --format '{{.Name}} mem={{.MemUsage}} cpu={{.CPUPerc}}' stt-hub-server stt-hub-nats
echo "--- main process"
for c in stt-hub-server stt-hub-nats; do
  p=\$($DOCKER inspect -f '{{.State.Pid}}' \$c)
  echo "\$c pid=\$p"
  grep -E '^(VmRSS|VmHWM|Threads)' /proc/\$p/status 2>/dev/null | sed 's/^/  /'
done
echo "--- container CPU time"
$DOCKER stats --no-stream --format '{{.Name}} cpu={{.CPUPerc}}' stt-hub-server stt-hub-nats
echo "--- jetstream stream state"
wget -q -O - http://127.0.0.1:8222/jsz?streams=1 2>/dev/null | tr ',' '\n' | grep -E '"(name|messages|bytes|consumer_count|num_pending)"' | head -20
echo "--- host"
free -m
cat /proc/loadavg
grep -E '^(pswpin|pswpout)' /proc/vmstat
echo "--- deployment disk (KiB)"
du -sk $NAS_ROOT/state $NAS_ROOT/nats 2>/dev/null
REMOTE
  run_remote_script "$script"
  rm -f "$script"
}

# --------------------------------------------------------------------------- #
# fingerprint
#
# One durable-state fingerprint: jobs/outbox/commands/attempts counts by state,
# SQLite + WAL sizes, stored input/result file counts, and the JetStream stream
# and durable-consumer counters read from the broker's own monitoring endpoint.
# Comparing two fingerprints is how "a restart / a SIGTERM / a restore did not
# lose or duplicate anything" is stated as a fact instead of an assurance.
# --------------------------------------------------------------------------- #
cmd_fingerprint() {
  local label="${1:-fingerprint}"
  [[ "$label" =~ ^[A-Za-z0-9._-]+$ ]] || die "label must match [A-Za-z0-9._-]+"
  local script
  script="$(mktemp)"
  cat >"$script" <<REMOTE
set -e
$DOCKER run --rm --network stt-hub_default -u 10001:10001 \\
  -v $NAS_ROOT/state:/var/lib/stt-hub:ro \\
  -v $NAS_ROOT/app/deploy/nas:/smoke:ro \\
  stt-hub-server:j8 python /smoke/state_fingerprint.py \\
    --monitor http://nats:8222 --label "$label"
REMOTE
  run_remote_script "$script"
  rm -f "$script"
}

# --------------------------------------------------------------------------- #
# harness
#
# Starts/stops the `harness` profile's synthetic Worker. This is evidence
# tooling, not part of the deployment: the harness runs the GPU-free
# deterministic backend so the NAS *transport* can be exercised end to end
# without the 4070. `stop` removes the container rather than only stopping it,
# so a later `up` cannot silently bring a second consumer back.
# --------------------------------------------------------------------------- #
cmd_harness() {
  local action="${1:?usage: harness start|stop|logs|ps}"
  case "$action" in
    start)
      say "starting the synthetic harness Worker (profile: harness)"
      compose "--profile harness up -d worker-harness"
      compose "ps"
      ;;
    stop)
      say "stopping and removing the synthetic harness Worker"
      compose "--profile harness stop worker-harness" || true
      compose "--profile harness rm -f worker-harness" || true
      compose "ps"
      ;;
    logs)
      nas_sudo "$DOCKER logs --tail 60 stt-hub-worker-harness"
      ;;
    ps)
      # `|| true`: the honest answer to "is the harness running" is one line or
      # nothing at all, not a non-zero exit that reads like a driver failure.
      nas_sudo "$DOCKER ps -a --filter name=stt-hub-worker-harness --format '{{.Names}} {{.Status}}'" || true
      ;;
    *)
      die "usage: harness start|stop|logs|ps"
      ;;
  esac
}

case "${1:-}" in
  preflight) shift; cmd_preflight "$@" ;;
  gen-secrets) shift; cmd_gen_secrets "$@" ;;
  harness-env) shift; cmd_harness_env "$@" ;;
  harness) shift; cmd_harness "$@" ;;
  build) shift; cmd_build "$@" ;;
  prepare) shift; cmd_prepare "$@" ;;
  up) shift; cmd_up "$@" ;;
  verify-endpoints) shift; cmd_verify_endpoints "$@" ;;
  smoke) shift; cmd_smoke "$@" ;;
  job-snapshot) shift; cmd_job_snapshot "$@" ;;
  job-cancel) shift; cmd_job_cancel "$@" ;;
  resources) shift; cmd_resources "$@" ;;
  fingerprint) shift; cmd_fingerprint "$@" ;;
  restart) shift; cmd_restart "$@" ;;
  status) shift; cmd_status "$@" ;;
  down) shift; cmd_down "$@" ;;
  backup) shift; cmd_backup "$@" ;;
  verify) shift; cmd_verify "$@" ;;
  restore) shift; cmd_restore "$@" ;;
  inventory) shift; cmd_inventory "$@" ;;
  stop-server) shift; cmd_stop_server "$@" ;;
  start-server) shift; cmd_start_server "$@" ;;
  garage-bucket) shift; cmd_garage_bucket "$@" ;;
  *)
    sed -n '3,45p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
    exit 2
    ;;
esac
