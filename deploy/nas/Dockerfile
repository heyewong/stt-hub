# stt-hub Server image for the NAS deployment (J8).
#
# Built **on the deployment host**, not in CI and not on a workstation: the
# workstation that authors this repository is arm64 and the NAS is x86_64
# (Synology DS216+II, Celeron N3060). `deploy/nas/build-and-deploy.sh` builds
# this file from a `git archive` of the tracked tree, so the build context
# contains no `.env`, no local state and no credential.
#
# Build (from the unpacked archive root, which is the build context):
#
#   docker build -f deploy/nas/Dockerfile -t stt-hub-server:j8 .
#
# Base image is pinned by **manifest-list** digest exactly as it was pulled on
# the NAS (`docker pull python:3.12-slim` -> Digest: sha256:78387bc3...), so a
# rebuild resolves the same manifest for the same platform. The tag is kept
# alongside the digest only to make the file readable.
#
# What this image is: **one** process. `pyproject.toml` declares the Server's
# runtime closure and nothing else - no worker stack, no WhisperX, no torch, no
# GPU libraries, no queue/broker sidecar. The Worker is a separate deployment on
# the 4070 host; the same source tree contains it, but nothing here starts it.
# The optional `harness` profile in `deploy/nas/compose.yaml` runs the
# *synthetic* (no-GPU) backend out of this same image for transport-level
# acceptance on the NAS; it is a test harness, not a second production Worker.

FROM python:3.12-slim@sha256:78387bc3881b8273120a12ebe6c1ab22b018ccc2c9adf565ae1ac9b536e184ea

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# Dependency layer first: it changes only when a pin changes, so the expensive
# `pip install` is cached across source-only rebuilds. No index URL, no
# credential and no network proxy setting is written here; the build uses
# whatever index the host's pip defaults to, and the runbook records what that
# was for the recorded build.
COPY deploy/nas/requirements.txt /app/requirements.txt
RUN python -m pip install --no-cache-dir -r /app/requirements.txt

# Source layer. `--no-deps` because the closure above is already installed and
# resolved; installing the package must not be able to pull a different version
# of something already pinned.
COPY pyproject.toml README.md /app/
COPY src /app/src
RUN python -m pip install --no-cache-dir --no-deps .

# Fixed non-root identity, and the state directory the Server writes to. The
# compose file bind-mounts the host directory over `/var/lib/stt-hub`, so the
# host directory must be owned by this uid (the runbook's `chown 10001:10001`
# step); the `mkdir`/`chown` here only makes the image self-consistent when it
# is run without that mount.
RUN groupadd --system --gid 10001 stt-hub \
 && useradd --system --uid 10001 --gid 10001 --no-create-home \
      --home-dir /var/lib/stt-hub --shell /usr/sbin/nologin stt-hub \
 && mkdir -p /var/lib/stt-hub/storage/tmp \
 && chown -R 10001:10001 /var/lib/stt-hub

USER 10001:10001

# One uvicorn worker, bound inside the container network only. The host-side
# binding is the compose `ports:` entry, which is what decides whether this is
# reachable from the LAN, from Tailscale, or from neither.
#
# `STT_HUB_SINGLE_PROCESS=true` (set by compose) is what makes the single
# process the whole topology; `stt_hub.asgi` refuses anything else, and refuses
# a non-1 `--workers`/`WEB_CONCURRENCY`/`UVICORN_WORKERS` through
# `Settings.from_env`.
EXPOSE 8080

CMD ["python", "-m", "uvicorn", "stt_hub.asgi:app", \
     "--host", "0.0.0.0", "--port", "8080", "--workers", "1", \
     "--no-server-header", "--log-level", "info"]
