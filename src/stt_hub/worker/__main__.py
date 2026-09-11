"""Windows-friendly command-line entrypoint for the default WhisperX worker."""

from __future__ import annotations

from stt_hub.backends.whisperx import WhisperXBackend
from .models import WorkerSettings
from .runtime import WorkerRuntime


def main() -> None:
    settings = WorkerSettings.from_env()
    runtime = WorkerRuntime.from_settings(settings, WhisperXBackend())
    try:
        runtime.run_forever()
    except KeyboardInterrupt:
        runtime.stop()


if __name__ == "__main__":
    main()
