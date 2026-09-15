"""Fixtures for the J4 integration slice: a real broker and a real Server process.

Both fixtures are function-scoped and isolated: every test gets its own broker
container with its own temporary volume and dynamically chosen loopback port
(``tests/nats_broker.py``, the J3 recipe), and its own ``uvicorn`` Server
subprocess over its own SQLite file and storage root (``tests/server_process.py``).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Iterator

import pytest

from nats_broker import NatsBroker, broker_or_skip
from server_process import ServerProcess, start_server_process


@pytest.fixture()
def nats_broker(tmp_path: Path, loopback: None) -> Iterator[NatsBroker]:
    """One isolated real broker for this test, or a skip when docker is absent."""
    broker = broker_or_skip(tmp_path, prefix="stt-hub-j4")
    try:
        yield broker
    finally:
        broker.destroy()


@pytest.fixture()
def start_server(tmp_path: Path, loopback: None) -> Iterator[Any]:
    """Factory: start a real Server subprocess, always torn down afterwards."""

    started: list[ServerProcess] = []

    def start(
        *,
        db_path: Path | None = None,
        storage_root: Path | None = None,
        source_grant_ttl_seconds: float | None = None,
        nats_url: str | None = None,
        publish_interval_seconds: float | None = None,
        speech_sync_wait_seconds: float | None = None,
    ) -> ServerProcess:
        process = start_server_process(
            tmp_path=tmp_path,
            db_path=db_path,
            storage_root=storage_root,
            source_grant_ttl_seconds=source_grant_ttl_seconds,
            nats_url=nats_url,
            publish_interval_seconds=publish_interval_seconds,
            speech_sync_wait_seconds=speech_sync_wait_seconds,
        )
        started.append(process)
        return process

    try:
        yield start
    finally:
        for process in started:
            process.stop()
