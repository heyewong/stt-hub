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
#
# Environment overrides:
#
#   STT_HUB_NAS_HOST      ssh target                  (default huanghe@<forgejo-host>)
#   STT_HUB_NAS_ROOT      deployment root on the NAS   (default /volume1/docker/stt-hub)
#   STT_HUB_NAS_SUDO_PW   file holding the sudo password (default
#                         ~/.config/stt-hub/nas-sudo.pw). The password is read
#                         from a local file and piped to `sudo -S`; it is never
#                         an argument, never echoed and never in the repository.
#
# The script is deliberately *not* wired into CI: it performs a real deployment
# on a real host, which is an explicitly authorized, operator-visible action.

set -euo pipefail

NAS_HOST="${STT_HUB_NAS_HOST:-huanghe@<forgejo-host>}"
NAS_ROOT="${STT_HUB_NAS_ROOT:-/volume1/docker/stt-hub}"
SUDO_PW_FILE="${STT_HUB_NAS_SUDO_PW:-$HOME/.config/stt-hub/nas-sudo.pw}"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

# Docker on this Synology is at an absolute path and is not on sudo's PATH.
DOCKER=/usr/local/bin/docker

say() { printf '==> %s\n' "$*"; }
die() { printf 'error: %s\n' "$*" >&2; exit 1; }

nas() {
  ssh -o BatchMode=yes -o ConnectTimeout=15 "$NAS_HOST" "$@"
}

# Run a command on the NAS as root. The password comes from a local 0600 file
# and travels over stdin to `sudo -S`; it is never part of an argument list.
nas_sudo() {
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
# --------------------------------------------------------------------------- #
cmd_gen_secrets() {
  local script
  script="$(mktemp)"
  cat >"$script" <<REMOTE
set -e
d=$NAS_ROOT/secrets
mkdir -p "\$d"
chmod 700 "\$d"
gen() {
  if [ -s "\$d/\$1" ]; then
    echo "present \$1 mode \$(stat -c %a "\$d/\$1") bytes \$(stat -c %s "\$d/\$1")"
  else
    ( umask 077; openssl rand -hex 32 > "\$d/\$1" )
    echo "created \$1 mode \$(stat -c %a "\$d/\$1") bytes \$(stat -c %s "\$d/\$1")"
  fi
}
gen stt_hub_client_token
gen stt_hub_worker_token
gen stt_hub_operator_token
gen stt_hub_source_grant_secret
for f in stt_hub_garage_credentials stt_hub_worker_env; do
  if [ -s "\$d/\$f" ]; then
    echo "present \$f mode \$(stat -c %a "\$d/\$f") (operator-supplied)"
  else
    echo "MISSING \$f (operator-supplied; see the runbook - not generated here)"
  fi
done
echo "--- directory listing (modes only)"
ls -l "\$d" | awk '{print \$1, \$9}'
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
#   secrets/  root/operator, 0600 files                   - see gen-secrets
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
chown 10001:10001 $NAS_ROOT/state
chmod 700 $NAS_ROOT/state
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
# up / status / down
# --------------------------------------------------------------------------- #
cmd_up() {
  say "starting the deployment"
  compose "up -d"
  compose "ps"
}

cmd_status() {
  compose "ps"
  local script
  script="$(mktemp)"
  cat >"$script" <<REMOTE
echo "--- nats /healthz"
wget -q -O - http://127.0.0.1:8222/healthz 2>/dev/null || echo "(monitor endpoint unreachable)"
echo
echo "--- server /healthz"
wget -q -O - http://127.0.0.1:8188/healthz 2>/dev/null || echo "(server unreachable)"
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

case "${1:-}" in
  preflight) shift; cmd_preflight "$@" ;;
  gen-secrets) shift; cmd_gen_secrets "$@" ;;
  build) shift; cmd_build "$@" ;;
  prepare) shift; cmd_prepare "$@" ;;
  up) shift; cmd_up "$@" ;;
  status) shift; cmd_status "$@" ;;
  down) shift; cmd_down "$@" ;;
  backup) shift; cmd_backup "$@" ;;
  verify) shift; cmd_verify "$@" ;;
  garage-bucket) shift; cmd_garage_bucket "$@" ;;
  *)
    sed -n '3,45p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
    exit 2
    ;;
esac
