"""A per-Worker process lock shared by the Worker and the wake gate.

The lock is advisory and held for the life of the Worker process.  The gate
uses the same file to answer "is a Worker already running?" without guessing
from a state file that is written only after the model has loaded.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import BinaryIO

__all__ = ["SingleInstanceLock", "lock_is_held"]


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
        # O_CREAT without O_TRUNC: two processes racing on a fresh lock file
        # must not erase each other's byte before either has locked it.  Append
        # mode is deliberately avoided: on Windows `msvcrt.locking` follows the
        # OS file pointer, and an append handle keeps that pointer at EOF.  The
        # old code therefore locked the *last* byte, so two processes could
        # hold "the" lock at different offsets when the PID length changed.
        descriptor = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o600)
        handle = os.fdopen(descriptor, "r+b")
        try:
            # Python's buffered file object keeps its own logical position;
            # after `read(1)` the CRT descriptor can still sit at EOF.  Windows
            # `msvcrt.locking` uses that descriptor position, so seek the OS
            # descriptor explicitly or the lock lands on the last byte.
            if os.fstat(descriptor).st_size == 0:
                os.write(descriptor, b"0")
            os.lseek(descriptor, 0, os.SEEK_SET)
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
        # The lock file is now a fixed one-byte sentinel.  Rewriting it while
        # holding byte 0 is illegal on Windows (the locked range is not
        # writable) and was the reason the old code locked EOF instead.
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
            os.lseek(handle.fileno(), 0, os.SEEK_SET)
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


def lock_is_held(path: str | os.PathLike[str]) -> bool | None:
    """Answer "is another process holding this lock?" without writing to it.

    The wake gate must not use :meth:`SingleInstanceLock.acquire` as a probe.
    Acquiring rewrites the file with the prober's PID and touches its mtime,
    which destroys the only evidence the startup watchdog has about the real
    Worker.  A read-only probe keeps the lock file as the Worker left it.

    Returns ``None`` when the probe itself failed.  Callers should treat that
    as "possibly held" rather than risk starting a second Worker.
    """
    target = Path(path)
    try:
        descriptor = os.open(target, os.O_RDWR)
    except FileNotFoundError:
        return False
    except OSError:
        return None
    handle = os.fdopen(descriptor, "r+b")
    try:
        os.lseek(descriptor, 0, os.SEEK_SET)
        if os.name == "nt":
            import msvcrt

            try:
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            except OSError:
                return True
            try:
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            except OSError:
                pass
            return False
        import fcntl

        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            return True
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        return False
    except OSError:
        return None
    finally:
        handle.close()
