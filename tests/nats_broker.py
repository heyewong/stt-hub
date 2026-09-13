"""Shared real-``nats-server`` broker fixture for the J3/J4 broker gates.

Extracted verbatim (semantics unchanged) from ``tests/server/test_jetstream_broker.py``
when J4 needed the same isolated real broker for a second integration slice
(``tests/integration/``). It lives at the top of the ``tests`` tree on purpose:
the ``tests`` directory is not a package (no ``__init__.py`` anywhere), so
``pytest`` puts this directory on ``sys.path`` when it imports the top-level
``tests/conftest.py`` and every test module in the session can import it -
without turning the suite into packages, which would change module identities
for every existing test.

The recipe is the one the technical lead measured and recorded (J3 evidence
section 3.2):

    nats:2.10-alpine
    sha256:b83efabe3e7def1e0a4a31ec6e078999bb17c80363f881df35edc70fcb6bb927
    docker run -d --name <unique> -p 127.0.0.1:<free port>:4222
        -v <per-test tmpdir>:/data nats:2.10-alpine -js -sd /data

No ``--rm``: the outage/restart slices stop a container and start it again, and
``--rm`` deletes a container the moment it exits. Isolation is unchanged - the
teardown always destroys the container and its temporary volume, including after
a failed test.

Docker or the pinned digest being unavailable is a **skip**, never a failure: a
machine without docker must still be able to run the local suite.
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

import pytest

__all__ = [
    "NATS_IMAGE",
    "NATS_IMAGE_DIGEST",
    "DOCKER_CANDIDATES",
    "NatsBroker",
    "find_docker",
    "docker",
    "free_loopback_port",
    "wait_for_port",
    "running_broker",
    "broker_or_skip",
]

NATS_IMAGE = "nats:2.10-alpine"
#: The immutable digest this gate was written against. A local image with a
#: different digest is not silently used: the test skips and says so.
NATS_IMAGE_DIGEST = "sha256:b83efabe3e7def1e0a4a31ec6e078999bb17c80363f881df35edc70fcb6bb927"
DOCKER_CANDIDATES = (
    "/usr/local/bin/docker",
    "/opt/homebrew/bin/docker",
    "/usr/bin/docker",
)


def find_docker() -> str | None:
    found = shutil.which("docker")
    if found:
        return found
    for candidate in DOCKER_CANDIDATES:
        if os.path.isfile(candidate) and os.access(candidate, os.X_OK):
            return candidate
    return None


def docker(*args: str, timeout: float = 60.0) -> subprocess.CompletedProcess[bytes]:
    found = find_docker()
    assert found is not None
    return subprocess.run(
        [found, *args],
        capture_output=True,
        timeout=timeout,
        check=False,
    )


def free_loopback_port() -> int:
    """A currently free port on 127.0.0.1 (the broker is published there only)."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


def wait_for_port(port: int, *, timeout: float = 20.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return True
        except OSError:
            time.sleep(0.1)
    return False


@dataclass
class NatsBroker:
    """A running, isolated ``nats-server`` container."""

    docker: str
    name: str
    port: int
    data_dir: Path

    @property
    def url(self) -> str:
        return f"nats://127.0.0.1:{self.port}"

    def restart(self) -> None:
        proc = docker("restart", self.name)
        assert proc.returncode == 0, proc.stderr.decode("utf-8", "replace")[-400:]
        assert wait_for_port(self.port), "broker did not come back after restart"

    def stop(self) -> None:
        docker("stop", self.name)

    def start(self) -> None:
        docker("start", self.name)
        assert wait_for_port(self.port)

    def destroy(self) -> None:
        docker("rm", "-f", self.name)


def broker_or_skip(tmp_path: Path, *, prefix: str = "stt-hub-test") -> NatsBroker:
    """Start one isolated real broker, or ``pytest.skip`` with the reason.

    Callers must request the ``loopback`` fixture: the suite's egress guard
    refuses every connection unless the test holds the hatch, and both the
    readiness probe and the client connect to 127.0.0.1.
    """
    found = find_docker()
    if found is None:
        pytest.skip(
            "docker is unavailable (no 'docker' on PATH and none of the known "
            "absolute paths exist), so the real-broker gate cannot run"
        )
    version = docker("version", "--format", "{{.Server.Version}}")
    if version.returncode != 0:
        pytest.skip(
            "the docker CLI is present but no daemon answered 'docker version', "
            "so the real-broker gate cannot run"
        )
    inspect = docker("image", "inspect", NATS_IMAGE, "--format", "{{index .RepoDigests 0}}")
    if inspect.returncode != 0:
        pytest.skip(
            f"the pinned image {NATS_IMAGE} is not present locally and this gate "
            "does not pull images from the network"
        )
    if NATS_IMAGE_DIGEST not in inspect.stdout.decode("utf-8", "replace"):
        pytest.skip(
            f"the local {NATS_IMAGE} image is not the pinned digest "
            f"{NATS_IMAGE_DIGEST}; refusing to treat another build as the gate"
        )

    name = f"{prefix}-{uuid.uuid4().hex[:12]}"
    data_dir = tmp_path / "nats-data"
    data_dir.mkdir()
    port = free_loopback_port()
    run = docker(
        "run",
        "-d",
        "--name",
        name,
        "-p",
        f"127.0.0.1:{port}:4222",
        "-v",
        f"{data_dir}:/data",
        NATS_IMAGE,
        "-js",
        "-sd",
        "/data",
    )
    if run.returncode != 0:
        pytest.skip(
            "could not start the isolated nats-server container: "
            + run.stderr.decode("utf-8", "replace")[-200:]
        )
    broker = NatsBroker(docker=found, name=name, port=port, data_dir=data_dir)
    if not wait_for_port(port):
        broker.destroy()
        pytest.skip("the isolated nats-server did not accept a loopback connection")
    return broker


@contextmanager
def running_broker(tmp_path: Path, *, prefix: str = "stt-hub-test") -> Iterator[NatsBroker]:
    """``broker_or_skip`` with guaranteed teardown (including after a failure)."""
    broker = broker_or_skip(tmp_path, prefix=prefix)
    try:
        yield broker
    finally:
        broker.destroy()
