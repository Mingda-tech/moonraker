"""Coordination with KlipperScreen USB updates; never unlink the shared lock."""
from __future__ import annotations

import contextlib
import functools
import json
import os
import pathlib
import re
import stat
from typing import Any, Dict, Iterator, Optional

from . import ServerError

SOFTWARE_UPDATE_GATE_VERSION = 1

try:
    import fcntl
except ImportError:  # Tooling may import this; production mutation needs flock.
    fcntl = None  # type: ignore

LOCK_PATH = pathlib.Path("/run/lock/mingda-software-update.lock")
MARKER_PATH = pathlib.Path("/var/lib/klipperscreen-updates/maintenance.json")
IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
READ_ONLY_METHODS = frozenset({
    "info", "list_endpoints", "objects/list", "objects/query",
    "objects/subscribe", "gcode/help", "gcode/subscribe_output",
    "register_remote_method",
})


class SoftwareUpdateGate:
    def __init__(self, lock_path: pathlib.Path = LOCK_PATH,
                 marker_path: pathlib.Path = MARKER_PATH,
                 require_root: bool = True) -> None:
        self.lock_path = pathlib.Path(lock_path)
        self.marker_path = pathlib.Path(marker_path)
        self.require_root = require_root

    def ensure_available(self) -> None:
        """Missing is normal; unreadable or invalid markers fail closed."""
        fd = -1
        try:
            flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
            flags |= getattr(os, "O_NONBLOCK", 0)
            try:
                fd = os.open(self.marker_path, flags)
            except FileNotFoundError:
                if os.path.lexists(self.marker_path):
                    raise ValueError("invalid maintenance marker")
                return
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode) or info.st_size > 16384:
                raise ValueError("invalid maintenance marker file")
            if self.require_root and (
                info.st_uid != 0 or stat.S_IMODE(info.st_mode) & 0o022
            ):
                raise ValueError("maintenance marker is not root controlled")
            with os.fdopen(fd, "rb") as source:
                fd = -1
                value = json.loads(source.read(16385))
            if (not isinstance(value, dict)
                    or not isinstance(value.get("jobId"), str)
                    or not IDENTIFIER.fullmatch(value["jobId"])
                    or not isinstance(value.get("phase"), str)
                    or not IDENTIFIER.fullmatch(value["phase"])
                    or type(value.get("allowServiceStart")) is not bool):
                raise ValueError("invalid maintenance marker contents")
        except (OSError, ValueError, TypeError) as exc:
            raise ServerError(
                "SOFTWARE_UPDATE_GATE_UNAVAILABLE: maintenance state cannot be verified", 503,
            ) from exc
        finally:
            if fd >= 0:
                os.close(fd)
        # allowServiceStart belongs only to the root executor's startup gate.
        raise ServerError("SOFTWARE_UPDATE_MAINTENANCE: printer update in progress", 409)

    @contextlib.contextmanager
    def mutation(self) -> Iterator[None]:
        fd = -1
        try:
            if fcntl is None:
                raise OSError("flock is not available")
            flags = os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
            if not self.require_root:
                flags |= os.O_CREAT
            try:
                fd = os.open(self.lock_path, flags, 0o660)
            except FileNotFoundError:
                # Moonraker runs unprivileged and must never create a user-owned
                # root lock. When no root updater has initialized the shared lock
                # on this host/boot, fall back to the maintenance marker check;
                # a dangling symlink still fails closed.
                if not self.require_root or os.path.lexists(self.lock_path):
                    raise
                fd = -1
            if fd >= 0:
                info = os.fstat(fd)
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    raise OSError("invalid shared update lock")
                if self.require_root and info.st_uid != 0:
                    raise OSError("shared update lock is not root controlled")
                # The root installer owns permissions; never unlink this inode.
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            if fd >= 0:
                os.close(fd)
            raise ServerError(
                "SOFTWARE_UPDATE_BUSY: cannot acquire shared software update lock", 409,
            ) from exc
        except OSError as exc:
            if fd >= 0:
                os.close(fd)
            raise ServerError(
                "SOFTWARE_UPDATE_GATE_UNAVAILABLE: shared software update lock cannot be verified", 503,
            ) from exc
        try:
            self.ensure_available()  # Check AFTER taking the lock.
            yield
        finally:
            if fd >= 0:
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                finally:
                    os.close(fd)


DEFAULT_GATE = SoftwareUpdateGate()


def software_update_mutation(function):
    """Hold the cross-process lock across every await in a software mutation."""
    @functools.wraps(function)
    async def guarded(*args, **kwargs):
        with DEFAULT_GATE.mutation():
            return await function(*args, **kwargs)
    return guarded


def software_update_file_request(function):
    """Directory GETs remain available; POST/DELETE hold the mutation lease."""
    @functools.wraps(function)
    async def guarded(self, request):
        if request.get_request_type().name == "GET":
            return await function(self, request)
        with DEFAULT_GATE.mutation():
            return await function(self, request)
    return guarded


def software_update_status() -> Dict[str, Any]:
    """Capability of the loaded process, not just a version found on disk."""
    try:
        DEFAULT_GATE.ensure_available()
    except ServerError as exc:
        if exc.status_code != 409:
            raise
        return {"gateVersion": SOFTWARE_UPDATE_GATE_VERSION, "maintenance": True}
    return {"gateVersion": SOFTWARE_UPDATE_GATE_VERSION, "maintenance": False}


def check_printer_request(method: str,
                          params: Optional[Dict[str, Any]] = None) -> None:
    if method == "emergency_stop" or method in READ_ONLY_METHODS:
        return
    if method == "gcode/script" and params is not None:
        script = params.get("script")
        if isinstance(script, str) and script.strip().upper() == "M112":
            return
    DEFAULT_GATE.ensure_available()
