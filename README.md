# stt-hub

`stt-hub` is a self-hosted speech-to-text facade for a Homelab. Clients submit
asynchronous jobs to one stable northbound API; Nyralei API + Kafka + the RTX
4070 Worker form the execution plane behind that facade.

The current PoC deployment target is:

- Facade: always-on Gen8 Linux host, northbound API and SQLite durable job state;
  Nyralei owns the execution API/Kafka path.
- Object storage: NAS Garage, used through the existing private overlay path.
- Worker: Windows workstation with an RTX 4070 and a WhisperX backend.
- Clients: PlugScribe, Barn integration agents, and future Homelab services.

The project name is provisional. Repository and protocol boundaries are not.

Licensed under [GPL-3.0-only](LICENSE); see [licensing notes](docs/licensing.md)
for upstream fork, patch, and model-weight boundaries.

## Status

PoC Gate A completed on 2026-09-11. The current direction is Nyralei as the
execution plane behind a thin `stt-hub` facade, with a small reversible
WhisperX/NLTK compatibility fork. A single RTX 4070 Worker is validated under
at-least-once semantics. Garage conditional claim/fencing is not yet safe for
multiple Workers. Character alignment is not a public granularity option in M1:
the facade returns `unsupported_option` for char requests. M2 may expose it via
the small Nyralei/WhisperX fork's `return_char_alignments` setting, followed by
separate contract and golden-corpus validation.

Recommended reading order:

- [M1 implementation package](docs/m1/README.md)
- [Architecture](docs/architecture.md)
- [API contract](docs/api.md)
- [Operations checklist](docs/operations.md)
- [PoC acceptance report](poc/reports/acceptance-report.md)
- [Architecture decision](poc/reports/architecture-decision.md)
- [Delivery plan](docs/roadmap.md)
- [WhisperX/NLTK compatibility patch](poc/patches/README.md)

## Design principles

1. Clients request transcription, never a particular machine or Python library.
2. The northbound facade contract is independent of Nyralei's execution API.
3. Facade job state, idempotency, and result locators survive process restarts.
4. Nyralei owns execution, Kafka delivery, Worker lifecycle, and retry semantics.
5. The first version stays operationally small: no Redis, Celery, RabbitMQ, or
   Kubernetes.
6. Large-media paths may bypass the Control Plane through a pre-signed URL; file
   upload remains available for simple clients.

The checked-in `src/stt_hub/worker` and old scheduler code predate Gate A. They
are preserved only as prototype material until M1 WP0 isolates or replaces
them; they are not the selected architecture.
