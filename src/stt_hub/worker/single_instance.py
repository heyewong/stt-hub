"""A per-Worker process lock shared by the Worker and the wake gate.

The lock is advisory and held for the life of the Worker process.  The gate
uses the same file to answer "is a Worker already running?" without guessing
from a state file that is written only after the model has loaded.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import BinaryIO

__all__ = ["SingleInstanceLock"]


class SingleInstanceLock:
    """An OS-level exclusive lock on one file, released when the process ends."""

    def __init__(
        self, path: str | os.PathLike[str], *, pid_path: str | os.PathLike[str] | None = None
    ) -> None:
        self.path = Path(path)
        # Windows byte-range locks make the locked bytes unreadable to other
        # processes. A separate, atomically replaced PID file lets the wake gate
        # identify the process without weakening the exclusive lock itself.
        self.pid_path = Path(pid_path) if pid_path is not None else None
        self._handle: BinaryIO | None = None
        self._locked = False

    def acquire(self) -> bool:
        if self._locked:
            return True
        self.path.parent.mkdir(parents=True, exist_ok=True)
        handle = open(self.path, "a+b")
        try:
            handle.seek(0)
            if handle.read(1) == b"":
                handle.write(b"0")
                handle.flush()
            handle.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            handle.close()
            return False
        self._handle = handle
        self._locked = True
        try:
            handle.seek(0)
            handle.truncate()
            handle.write(str(os.getpid()).encode("ascii"))
            handle.flush()
        except OSError:
            pass
        if self.pid_path is not None:
            try:
                self.pid_path.parent.mkdir(parents=True, exist_ok=True)
                temporary = self.pid_path.with_name(self.pid_path.name + ".tmp")
                temporary.write_text(str(os.getpid()), encoding="ascii")
                os.replace(temporary, self.pid_path)
            except OSError:
                pass
        return True

    def release(self) -> None:
        handle, self._handle = self._handle, None
        if handle is None:
            return
        try:
            handle.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        finally:
            handle.close()
            self._locked = False

    def __enter__(self) -> "SingleInstanceLock":
        if not self.acquire():
            raise RuntimeError("another process holds the Worker lock")
        return self

    def __exit__(self, *_exc: object) -> None:
        self.release()
