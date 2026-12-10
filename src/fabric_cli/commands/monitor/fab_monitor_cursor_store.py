# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Persistent cursor store with atomic replacement and cross-platform OS file locks."""

import hashlib
import json
import os
import sys
import tempfile
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Optional

from fabric_cli.core import fab_constant, fab_state_config
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.errors import ErrorMessages
from fabric_cli.utils.fab_secure_io import (
    OWNER_ONLY_FILE_MODE,
    chmod_if_posix,
    create_restricted_dir,
)

if sys.platform == "win32":
    import msvcrt
else:
    import fcntl


@dataclass(frozen=True)
class CursorKey:
    """Immutable identity key for a rule event cursor."""

    workspace_id: str
    artifact_id: str
    rule_id: str
    consumer: str = "default"

    def normalized(self) -> "CursorKey":
        return CursorKey(
            workspace_id=self.workspace_id.lower(),
            artifact_id=self.artifact_id.lower(),
            rule_id=self.rule_id.lower(),
            consumer=self.consumer,
        )

    def storage_key(self) -> str:
        norm = self.normalized()
        return f"{norm.workspace_id}:{norm.artifact_id}:{norm.rule_id}:{norm.consumer}"


@dataclass(frozen=True)
class CursorRecord:
    """Persisted cursor state for a single (workspace, artifact, rule, consumer)."""

    workspace_id: str
    artifact_id: str
    rule_id: str
    consumer: str
    cursor: str
    previous_cursor: Optional[str]
    updated_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "workspaceId": self.workspace_id,
            "artifactId": self.artifact_id,
            "ruleId": self.rule_id,
            "consumer": self.consumer,
            "cursor": self.cursor,
            "previousCursor": self.previous_cursor,
            "updatedAt": self.updated_at,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "CursorRecord":
        return cls(
            workspace_id=str(data["workspaceId"]),
            artifact_id=str(data["artifactId"]),
            rule_id=str(data["ruleId"]),
            consumer=str(data["consumer"]),
            cursor=str(data["cursor"]),
            previous_cursor=(
                str(data["previousCursor"])
                if data.get("previousCursor") is not None
                else None
            ),
            updated_at=str(data.get("updatedAt", "")),
        )


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _try_lock_fd(fd: int) -> bool:
    """Acquire an exclusive non-blocking OS lock on an open file descriptor."""
    if sys.platform == "win32":
        try:
            if os.fstat(fd).st_size == 0:
                os.lseek(fd, 0, os.SEEK_SET)
                os.write(fd, b"0")
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            return True
        except OSError:
            return False
    else:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return True
        except OSError:
            return False


def _unlock_fd(fd: int) -> None:
    """Release an OS lock on an open file descriptor."""
    if sys.platform == "win32":
        try:
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        except OSError:
            pass
    else:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            pass


class ConsumerLock:
    """Context manager holding a non-blocking OS file lock for a cursor key."""

    def __init__(
        self,
        lock_path: str,
        *,
        consumer: str,
        rule_id: str,
        wait_timeout_sec: float = 0.0,
    ) -> None:
        self._lock_path = lock_path
        self._consumer = consumer
        self._rule_id = rule_id
        self._wait_timeout_sec = wait_timeout_sec
        self._fd: Optional[int] = None

    def acquire(self) -> None:
        create_restricted_dir(os.path.dirname(self._lock_path))
        fd = os.open(
            self._lock_path,
            os.O_RDWR | os.O_CREAT,
            OWNER_ONLY_FILE_MODE,
        )
        chmod_if_posix(self._lock_path, OWNER_ONLY_FILE_MODE)

        deadline = time.monotonic() + self._wait_timeout_sec
        while True:
            if _try_lock_fd(fd):
                self._fd = fd
                return
            if time.monotonic() >= deadline:
                os.close(fd)
                raise FabricCLIError(
                    ErrorMessages.Monitor.cursor_locked(self._consumer, self._rule_id),
                    fab_constant.ERROR_CURSOR_LOCKED,
                )
            time.sleep(0.02)

    def release(self) -> None:
        if self._fd is not None:
            fd = self._fd
            self._fd = None
            try:
                _unlock_fd(fd)
            finally:
                try:
                    os.close(fd)
                except OSError:
                    pass

    def __enter__(self) -> "ConsumerLock":
        self.acquire()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.release()


class CursorStore:
    """Manages persistent event cursors under `~/.config/fab/events/cursors.json`."""

    STORE_LOCK_TIMEOUT_SEC = 5.0

    def __init__(self, base_dir: Optional[str] = None) -> None:
        if base_dir is not None:
            self._events_dir = base_dir
        else:
            self._events_dir = os.path.join(
                fab_state_config.config_location(), "events"
            )
        self._locks_dir = os.path.join(self._events_dir, "locks")
        self._cursors_file = os.path.join(self._events_dir, "cursors.json")

    @property
    def cursors_file(self) -> str:
        return self._cursors_file

    def consumer_lock(self, key: CursorKey) -> ConsumerLock:
        """Create a non-blocking per-consumer lock to prevent overlapping watchers."""
        digest = hashlib.sha256(key.storage_key().encode("utf-8")).hexdigest()[:32]
        lock_path = os.path.join(self._locks_dir, f"consumer-{digest}.lock")
        return ConsumerLock(
            lock_path,
            consumer=key.consumer,
            rule_id=key.rule_id,
            wait_timeout_sec=0.0,
        )

    def _store_lock(self) -> ConsumerLock:
        lock_path = os.path.join(self._locks_dir, "store.lock")
        return ConsumerLock(
            lock_path,
            consumer="store",
            rule_id="cursors.json",
            wait_timeout_sec=self.STORE_LOCK_TIMEOUT_SEC,
        )

    def _read_all_unlocked(self) -> dict[str, dict[str, Any]]:
        if not os.path.exists(self._cursors_file):
            return {}
        try:
            with open(self._cursors_file, "r", encoding="utf-8") as f:
                data = json.load(f)
        except (OSError, json.JSONDecodeError):
            return {}
        if not isinstance(data, dict):
            return {}
        return {str(k): v for k, v in data.items() if isinstance(v, dict)}

    def _write_all_atomic_unlocked(self, data: dict[str, dict[str, Any]]) -> None:
        create_restricted_dir(self._events_dir)
        tmp_path: Optional[str] = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=self._events_dir,
                prefix="cursors.",
                suffix=".tmp",
                delete=False,
            ) as tmp_file:
                tmp_path = tmp_file.name
                chmod_if_posix(tmp_path, OWNER_ONLY_FILE_MODE)
                json.dump(data, tmp_file, indent=2, sort_keys=True)
                tmp_file.write("\n")
                tmp_file.flush()
                os.fsync(tmp_file.fileno())
            os.replace(tmp_path, self._cursors_file)
            chmod_if_posix(self._cursors_file, OWNER_ONLY_FILE_MODE)
            tmp_path = None
        finally:
            if tmp_path is not None and os.path.exists(tmp_path):
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass

    def get_cursor(self, key: CursorKey) -> Optional[CursorRecord]:
        """Return the stored CursorRecord for `key`, or None if absent."""
        with self._store_lock():
            all_records = self._read_all_unlocked()
            raw = all_records.get(key.storage_key())
            if raw is None or "cursor" not in raw:
                return None
            return CursorRecord.from_dict(raw)

    def save_cursor(
        self,
        key: CursorKey,
        new_cursor: str,
        *,
        record_previous: bool = True,
    ) -> CursorRecord:
        """Atomically persist `new_cursor` for `key`.

        When `record_previous` is True (e.g., after emitting a non-empty event batch)
        and an existing cursor differs from `new_cursor`, the prior cursor is preserved
        in `previousCursor` to support `fab monitor cursor rewind`.
        """
        norm = key.normalized()
        storage_key = norm.storage_key()
        with self._store_lock():
            all_records = self._read_all_unlocked()
            existing = all_records.get(storage_key)

            previous_cursor: Optional[str] = None
            if existing is not None:
                old_cursor = existing.get("cursor")
                old_prev = existing.get("previousCursor")
                if record_previous and old_cursor and old_cursor != new_cursor:
                    previous_cursor = str(old_cursor)
                elif old_prev is not None:
                    previous_cursor = str(old_prev)

            record = CursorRecord(
                workspace_id=norm.workspace_id,
                artifact_id=norm.artifact_id,
                rule_id=norm.rule_id,
                consumer=norm.consumer,
                cursor=new_cursor,
                previous_cursor=previous_cursor,
                updated_at=_utc_now_iso(),
            )
            all_records[storage_key] = record.to_dict()
            self._write_all_atomic_unlocked(all_records)
            return record

    def rewind_cursor(self, key: CursorKey, display_path: str) -> CursorRecord:
        """Atomically rewind `cursor` back to `previousCursor`."""
        norm = key.normalized()
        storage_key = norm.storage_key()
        with self.consumer_lock(norm):
            with self._store_lock():
                all_records = self._read_all_unlocked()
                existing = all_records.get(storage_key)
                if existing is None or not existing.get("cursor"):
                    raise FabricCLIError(
                        ErrorMessages.Monitor.cursor_not_found(
                            display_path, norm.consumer
                        ),
                        fab_constant.ERROR_NOT_FOUND,
                    )
                prev = existing.get("previousCursor")
                if not prev:
                    raise FabricCLIError(
                        ErrorMessages.Monitor.cursor_no_previous(
                            display_path, norm.consumer
                        ),
                        fab_constant.ERROR_INVALID_OPERATION,
                    )
                record = CursorRecord(
                    workspace_id=norm.workspace_id,
                    artifact_id=norm.artifact_id,
                    rule_id=norm.rule_id,
                    consumer=norm.consumer,
                    cursor=str(prev),
                    previous_cursor=None,
                    updated_at=_utc_now_iso(),
                )
                all_records[storage_key] = record.to_dict()
                self._write_all_atomic_unlocked(all_records)
                return record

    def reset_cursor(self, key: CursorKey) -> bool:
        """Atomically remove the stored cursor entry for `key`.

        Returns:
            True if a cursor existed and was removed, False if none existed.
        """
        norm = key.normalized()
        storage_key = norm.storage_key()
        with self.consumer_lock(norm):
            with self._store_lock():
                all_records = self._read_all_unlocked()
                if storage_key not in all_records:
                    return False
                del all_records[storage_key]
                self._write_all_atomic_unlocked(all_records)
                return True
