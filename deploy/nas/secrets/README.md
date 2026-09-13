# NAS deployment secret files (J8)

This directory is a **template**, not a credential store. It documents the six
files the NAS deployment mounts as docker secrets and how each is consumed.
No value and no example value belongs here; the real files are generated on the
NAS by `deploy/nas/build-and-deploy.sh --gen-secrets` (or by the `openssl`
one-liners in `docs/program/runbook-nas-deploy.md`) and are never copied back
into this repository.

Installed location on the NAS: `/volume1/docker/stt-hub/secrets/`
Directory mode `0711`, every file mode `0600`, owned by **uid 10001** - the
account the Server image runs as.

The directory is `0711` rather than `0700` for a specific reason. `docker
compose` outside swarm mode does not copy a `secrets: file:` into a per-service
tmpfs the way `docker service create` does; it bind-mounts the *host* file at
`/run/secrets/<name>`. The container therefore reads the host file as its own
uid, which is 10001. A root-owned 0600 file is readable by the operator and by
root and by nobody else, so the Server starts, cannot read its client token and
exits 1 - which is what the first J8 deployment did. The file stays `0600` and
is given to uid 10001; the directory is `0711` so a container that mounts the
directory (the smoke and verification scripts) can traverse to the file it owns
without being able to list what else is there.

| File | Shape | Consumed by | Variable it fills |
| --- | --- | --- | --- |
| `stt_hub_client_token` | bare value | Server | `STT_HUB_CLIENT_TOKEN_FILE` |
| `stt_hub_worker_token` | bare value | Server | `STT_HUB_WORKER_TOKEN_FILE` |
| `stt_hub_operator_token` | bare value | Server | `STT_HUB_OPERATOR_TOKEN_FILE` |
| `stt_hub_source_grant_secret` | bare value | Server | `STT_HUB_SOURCE_GRANT_SECRET_FILE` |
| `stt_hub_garage_credentials` | `KEY=VALUE` document | Server | `STT_HUB_GARAGE_ACCESS_KEY_FILE` + `STT_HUB_GARAGE_SECRET_KEY_FILE` |
| `stt_hub_worker_env` | `KEY=VALUE` document | worker harness | `STT_HUB_ENV_FILE` |

## Which shape, and why it matters

`stt_hub.secrets.load_secret` supports two shapes and picks between them by
structure, never by guessing:

* **bare value** - the whole file is the secret. Tokens are allowed to contain
  `=` and other punctuation, so a single-token file is read verbatim minus one
  trailing newline. Use this for the four single-value secrets.
* **`KEY=VALUE` document** - the content is read as a document when its first
  non-comment line is an assignment for a known `STT_`-prefixed variable. This
  is the only way one mounted file can carry several credentials, which is why
  the Garage access key and secret key share `stt_hub_garage_credentials`.

The Garage document is a strict list:

```
STT_HUB_GARAGE_ACCESS_KEY=...
STT_HUB_GARAGE_SECRET_KEY=...
```

Do **not** add `STT_HUB_GARAGE_SESSION_TOKEN=` and do not invent a dummy token:
the session token is the one optional member, and its absence is the ordinary
long-lived-key deployment. An empty or fake short-lived credential is a
credential Garage rejects at runtime.

## `stt_hub_worker_env` is not a byte-identical twin of the others

`stt_hub.worker.WorkerConfig.from_env` reads `STT_HUB_WORKER_TOKEN` **directly**
- it does not resolve a `<VAR>_FILE` indirection for the Worker's own token
(this is J4 behaviour; the Server side does support `_FILE` for the same
variable, which is why the Server uses `stt_hub_worker_token`). Passing the
token as a container `environment:` entry would put the value in
`docker inspect`, so the harness container instead receives this file through
`STT_HUB_ENV_FILE`: `stt_hub.secrets.load_environ` parses it into a mapping and
hands it to the Worker configuration **without ever writing to `os.environ`**,
so the value never appears in `/proc/<pid>/environ`, `ps e` or
`docker inspect`.

The file's keys must all be in `stt_hub.secrets._ALLOWED_ENV_KEYS`, and no
value may be empty (`read_env_file` refuses both). A minimal document:

```
STT_HUB_WORKER_ID=nas-harness-1
STT_HUB_WORKER_TOKEN=...
STT_HUB_SERVER_URL=http://server:8080
STT_HUB_NATS_URL=nats://nats:4222
STT_HUB_WORKER_BACKEND=synthetic
STT_HUB_WORKER_MODELS=whisperx-large-v3
```

## Rotation

Replace the file in place, keep mode `0600`, and restart only the service that
consumes it (`docker compose restart server`, or re-run the harness container).
The ranked contract resolves the explicit environment value first, then
`<VAR>_FILE`, then `$CREDENTIALS_DIRECTORY`; because the compose file never
sets an explicit `<VAR>`, replacing the file is the whole rotation. Rotation of
the Garage credential also requires the matching `garage key` change on the
Garage side, and rotation of the worker token requires restarting whichever
Worker process presents it.
