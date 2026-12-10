# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Persistent per-rule local cursor store with atomic replacement and OS file locks."""

import hashlib
import json
import os
import re
import sys
import tempfile
import time
import uuid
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
    write_restricted_file,
)

if sys.platform == "win32":
    import msvcrt
else:
    import fcntl

_INVALID_SEGMENT_CHARS_RE = re.compile(r'[<>:"/\\|?*\x00-\x1f]')


def validate_consumer_name(
    consumer: str, *, error_code: str = fab_constant.ERROR_INVALID_INPUT
) -> str:
    """Validate a monitor consumer name for safe per-rule local filename storage."""
    if (
        not consumer
        or not consumer.strip()
        or consumer != consumer.strip()
        or consumer.startswith(".")
        or consumer.endswith(".")
        or ".." in consumer
        or _INVALID_SEGMENT_CHARS_RE.search(consumer) is not None
    ):
        raise FabricCLIError(
            ErrorMessages.Monitor.invalid_consumer(consumer),
            error_code,
        )
    return consumer


def _validate_path_segment(value: str, label: str) -> str:
    """Validate a workspace/artifact/rule ID path segment against traversal."""
    if (
        not value
        or not value.strip()
        or value != value.strip()
        or value in (".", "..")
        or ".." in value
        or _INVALID_SEGMENT_CHARS_RE.search(value) is not None
    ):
        raise FabricCLIError(
            f"Invalid {label} segment '{value}' for local cursor storage",
            fab_constant.ERROR_INVALID_INPUT,
        )
    return value


def format_cursor_output(record: "CursorRecord") -> dict[str, Optional[str]]:
    """Return snake_case cursor fields required by `fab_ui` (`show_key_value_list=True`)."""
    return {
        "workspace_id": record.workspace_id,
        "artifact_id": record.artifact_id,
        "rule_id": record.rule_id,
        "consumer": record.consumer,
        "cursor": record.cursor,
        "previous_cursor": record.previous_cursor,
        "updated_at": record.updated_at,
        "storage": "local",
    }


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


@dataclass(frozen=True)
class PollerMetadata:
    """Process metadata for an active local `fab monitor subscribe` poller."""

    pid: int
    token: str
    workspace_id: str
    artifact_id: str
    rule_id: str
    consumer: str
    started_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "pid": self.pid,
            "token": self.token,
            "workspaceId": self.workspace_id,
            "artifactId": self.artifact_id,
            "ruleId": self.rule_id,
            "consumer": self.consumer,
            "startedAt": self.started_at,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "PollerMetadata":
        return cls(
            pid=int(data["pid"]),
            token=str(data["token"]),
            workspace_id=str(data["workspaceId"]),
            artifact_id=str(data["artifactId"]),
            rule_id=str(data["ruleId"]),
            consumer=str(data["consumer"]),
            started_at=str(data.get("startedAt", "")),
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
    """Manages persistent local cursors under `~/.config/fab/monitor/<ws>/<art>/<rule>/<consumer>.json`."""

    STORE_LOCK_TIMEOUT_SEC = 5.0

    def __init__(self, base_dir: Optional[str] = None) -> None:
        if base_dir is not None:
            self._monitor_dir = base_dir
        else:
            self._monitor_dir = os.path.join(
                fab_state_config.config_location(), "monitor"
            )
        self._locks_dir = os.path.join(self._monitor_dir, ".locks")

    @property
    def base_dir(self) -> str:
        return self._monitor_dir

    def rule_dir(self, workspace_id: str, artifact_id: str, rule_id: str) -> str:
        """Return the per-rule local cursor directory path."""
        ws_seg = _validate_path_segment(workspace_id.lower(), "workspace_id")
        art_seg = _validate_path_segment(artifact_id.lower(), "artifact_id")
        rule_seg = _validate_path_segment(rule_id.lower(), "rule_id")
        path = os.path.join(self._monitor_dir, ws_seg, art_seg, rule_seg)
        self._ensure_within_base_dir(path)
        return path

    def cursor_file_path(self, key: CursorKey) -> str:
        """Return the local JSON file path for `(workspace_id, artifact_id, rule_id, consumer)`."""
        norm = key.normalized()
        consumer = validate_consumer_name(norm.consumer)
        target = os.path.join(
            self.rule_dir(norm.workspace_id, norm.artifact_id, norm.rule_id),
            f"{consumer}.json",
        )
        self._ensure_within_base_dir(target)
        return target

    def _ensure_within_base_dir(self, path: str) -> None:
        base_real = os.path.realpath(self._monitor_dir)
        target_real = os.path.realpath(path)
        if os.path.commonpath([base_real, target_real]) != base_real:
            raise FabricCLIError(
                "Local cursor path escapes the configured monitor storage directory",
                fab_constant.ERROR_INVALID_PATH,
            )

    def _ensure_rule_dirs(
        self, workspace_id: str, artifact_id: str, rule_id: str
    ) -> str:
        ws_seg = _validate_path_segment(workspace_id.lower(), "workspace_id")
        art_seg = _validate_path_segment(artifact_id.lower(), "artifact_id")
        rule_seg = _validate_path_segment(rule_id.lower(), "rule_id")
        create_restricted_dir(self._monitor_dir)
        ws_dir = os.path.join(self._monitor_dir, ws_seg)
        create_restricted_dir(ws_dir)
        art_dir = os.path.join(ws_dir, art_seg)
        create_restricted_dir(art_dir)
        r_dir = os.path.join(art_dir, rule_seg)
        create_restricted_dir(r_dir)
        return r_dir

    def _prune_empty_rule_dirs(self, rule_dir_path: str) -> None:
        """Best-effort cleanup of empty `<rule>/<artifact>/<workspace>` directories."""
        base_real = os.path.realpath(self._monitor_dir)
        current = rule_dir_path
        for _ in range(3):
            if os.path.realpath(current) == base_real:
                break
            try:
                os.rmdir(current)
            except OSError:
                break
            current = os.path.dirname(current)

    def _consumer_digest(self, key: CursorKey) -> str:
        return hashlib.sha256(key.storage_key().encode("utf-8")).hexdigest()[:32]

    def _consumer_lock_path(self, key: CursorKey) -> str:
        return os.path.join(
            self._locks_dir, f"consumer-{self._consumer_digest(key)}.lock"
        )

    def _file_lock_path(self, key: CursorKey) -> str:
        return os.path.join(self._locks_dir, f"file-{self._consumer_digest(key)}.lock")

    def poller_metadata_path(self, key: CursorKey) -> str:
        return os.path.join(
            self._locks_dir, f"consumer-{self._consumer_digest(key)}.poller.json"
        )

    def stop_sentinel_path(self, key: CursorKey) -> str:
        return os.path.join(
            self._locks_dir, f"consumer-{self._consumer_digest(key)}.stop"
        )

    def consumer_lock(
        self, key: CursorKey, *, wait_timeout_sec: float = 0.0
    ) -> ConsumerLock:
        """Create a per-consumer OS file lock to prevent overlapping watchers."""
        validate_consumer_name(key.consumer)
        lock_path = self._consumer_lock_path(key)
        return ConsumerLock(
            lock_path,
            consumer=key.consumer,
            rule_id=key.rule_id,
            wait_timeout_sec=wait_timeout_sec,
        )

    def _file_lock(self, key: CursorKey) -> ConsumerLock:
        """Short-lived per-consumer file lock preventing concurrent write corruption."""
        return ConsumerLock(
            self._file_lock_path(key),
            consumer=key.consumer,
            rule_id=key.rule_id,
            wait_timeout_sec=self.STORE_LOCK_TIMEOUT_SEC,
        )

    def is_consumer_locked(self, key: CursorKey) -> bool:
        """Return True when another watcher currently holds the OS lock for `key`."""
        lock_path = self._consumer_lock_path(key)
        if not os.path.exists(lock_path):
            return False
        lock = self.consumer_lock(key, wait_timeout_sec=0.0)
        try:
            lock.acquire()
        except FabricCLIError as exc:
            if exc.status_code == fab_constant.ERROR_CURSOR_LOCKED:
                return True
            raise
        else:
            lock.release()
            return False

    def register_poller(
        self,
        key: CursorKey,
        *,
        pid: Optional[int] = None,
        token: Optional[str] = None,
    ) -> PollerMetadata:
        """Record active local poller metadata and clear any stale stop sentinel.

        Callers should hold `consumer_lock(key)` when invoking this method.
        """
        norm = key.normalized()
        create_restricted_dir(self._locks_dir)
        self._remove_file_silent(self.stop_sentinel_path(norm))

        meta = PollerMetadata(
            pid=pid if pid is not None else os.getpid(),
            token=token if token is not None else uuid.uuid4().hex,
            workspace_id=norm.workspace_id,
            artifact_id=norm.artifact_id,
            rule_id=norm.rule_id,
            consumer=norm.consumer,
            started_at=_utc_now_iso(),
        )
        self._write_json_atomic(
            self._locks_dir,
            self.poller_metadata_path(norm),
            meta.to_dict(),
            prefix="poller.",
        )
        return meta

    def get_poller_metadata(self, key: CursorKey) -> Optional[PollerMetadata]:
        """Read recorded poller metadata for `key`, or None if missing/malformed."""
        meta_path = self.poller_metadata_path(key)
        if not os.path.exists(meta_path):
            return None
        try:
            with open(meta_path, "r", encoding="utf-8") as f:
                raw = json.load(f)
            if not isinstance(raw, dict):
                return None
            return PollerMetadata.from_dict(raw)
        except (OSError, json.JSONDecodeError, KeyError, TypeError, ValueError):
            return None

    def unregister_poller(self, key: CursorKey, *, token: Optional[str] = None) -> None:
        """Remove poller metadata (and matching stop sentinel) on poller exit."""
        norm = key.normalized()
        meta_path = self.poller_metadata_path(norm)
        if token is not None:
            current = self.get_poller_metadata(norm)
            if current is None or current.token == token:
                self._remove_file_silent(meta_path)
            if self.is_stop_requested(norm, token=token):
                self._remove_file_silent(self.stop_sentinel_path(norm))
        else:
            self._remove_file_silent(meta_path)
            self._remove_file_silent(self.stop_sentinel_path(norm))

    def request_stop(self, key: CursorKey, *, token: Optional[str] = None) -> str:
        """Create a stop sentinel signaling an active local poller to exit cleanly."""
        norm = key.normalized()
        create_restricted_dir(self._locks_dir)
        stop_path = self.stop_sentinel_path(norm)
        payload = json.dumps(
            {"requestedAt": _utc_now_iso(), "token": token},
            sort_keys=True,
        )
        write_restricted_file(stop_path, f"{payload}\n")
        return stop_path

    def is_stop_requested(self, key: CursorKey, *, token: Optional[str] = None) -> bool:
        """Return True if a stop sentinel targeting this poller exists on disk."""
        stop_path = self.stop_sentinel_path(key)
        if not os.path.exists(stop_path):
            return False
        if token is None:
            return True
        try:
            with open(stop_path, "r", encoding="utf-8") as f:
                raw = json.load(f)
        except (OSError, json.JSONDecodeError):
            return True
        if not isinstance(raw, dict):
            return True
        target_token = raw.get("token")
        return target_token is None or str(target_token) == token

    def clear_poller_state(self, key: CursorKey) -> None:
        """Best-effort cleanup of stale poller metadata and stop sentinel files."""
        norm = key.normalized()
        self._remove_file_silent(self.stop_sentinel_path(norm))
        self._remove_file_silent(self.poller_metadata_path(norm))

    @staticmethod
    def _remove_file_silent(path: str) -> None:
        try:
            os.remove(path)
        except OSError:
            pass

    @staticmethod
    def _write_json_atomic(
        target_dir: str,
        target_path: str,
        data: dict[str, Any],
        *,
        prefix: str,
    ) -> None:
        create_restricted_dir(target_dir)
        tmp_path: Optional[str] = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=target_dir,
                prefix=prefix,
                suffix=".tmp",
                delete=False,
            ) as tmp_file:
                tmp_path = tmp_file.name
                chmod_if_posix(tmp_path, OWNER_ONLY_FILE_MODE)
                json.dump(data, tmp_file, indent=2, sort_keys=True)
                tmp_file.write("\n")
                tmp_file.flush()
                os.fsync(tmp_file.fileno())
            os.replace(tmp_path, target_path)
            chmod_if_posix(target_path, OWNER_ONLY_FILE_MODE)
            tmp_path = None
        finally:
            if tmp_path is not None and os.path.exists(tmp_path):
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass

    def _read_cursor_file_unlocked(self, cursor_path: str) -> Optional[CursorRecord]:
        if not os.path.exists(cursor_path):
            return None
        try:
            with open(cursor_path, "r", encoding="utf-8") as f:
                data = json.load(f)
        except (OSError, json.JSONDecodeError):
            return None
        if not isinstance(data, dict) or "cursor" not in data:
            return None
        try:
            return CursorRecord.from_dict(data)
        except (KeyError, TypeError, ValueError):
            return None

    def _write_cursor_record_unlocked(self, record: CursorRecord) -> None:
        rule_dir = self._ensure_rule_dirs(
            record.workspace_id, record.artifact_id, record.rule_id
        )
        consumer = validate_consumer_name(record.consumer)
        target_path = os.path.join(rule_dir, f"{consumer}.json")
        self._ensure_within_base_dir(target_path)
        self._write_json_atomic(
            rule_dir,
            target_path,
            record.to_dict(),
            prefix=f".{consumer}.",
        )

    def get_cursor(self, key: CursorKey) -> Optional[CursorRecord]:
        """Return the stored CursorRecord for `key`, or None if absent."""
        norm = key.normalized()
        cursor_path = self.cursor_file_path(norm)
        if not os.path.exists(cursor_path):
            return None
        with self._file_lock(norm):
            return self._read_cursor_file_unlocked(cursor_path)

    def list_cursors(
        self, workspace_id: str, artifact_id: str, rule_id: str
    ) -> list[CursorRecord]:
        """List all saved local consumer cursor records for a specific rule."""
        target_dir = self.rule_dir(workspace_id, artifact_id, rule_id)
        if not os.path.isdir(target_dir):
            return []
        records: list[CursorRecord] = []
        try:
            entries = os.listdir(target_dir)
        except OSError:
            return []
        for entry in entries:
            if entry.startswith(".") or not entry.endswith(".json"):
                continue
            full_path = os.path.join(target_dir, entry)
            if not os.path.isfile(full_path):
                continue
            record = self._read_cursor_file_unlocked(full_path)
            if record is not None:
                records.append(record)
        records.sort(key=lambda r: r.consumer.lower())
        return records

    def _save_cursor_unlocked(
        self,
        norm: CursorKey,
        new_cursor: str,
        *,
        record_previous: bool = True,
    ) -> CursorRecord:
        cursor_path = self.cursor_file_path(norm)
        with self._file_lock(norm):
            existing = self._read_cursor_file_unlocked(cursor_path)
            previous_cursor: Optional[str] = None
            if existing is not None:
                if (
                    record_previous
                    and existing.cursor
                    and existing.cursor != new_cursor
                ):
                    previous_cursor = existing.cursor
                elif existing.previous_cursor is not None:
                    previous_cursor = existing.previous_cursor

            record = CursorRecord(
                workspace_id=norm.workspace_id,
                artifact_id=norm.artifact_id,
                rule_id=norm.rule_id,
                consumer=norm.consumer,
                cursor=new_cursor,
                previous_cursor=previous_cursor,
                updated_at=_utc_now_iso(),
            )
            self._write_cursor_record_unlocked(record)
            return record

    def save_cursor(
        self,
        key: CursorKey,
        new_cursor: str,
        *,
        record_previous: bool = True,
    ) -> CursorRecord:
        """Atomically persist `new_cursor` for `key`.

        Callers running a subscription loop already hold `consumer_lock(key)`.
        When `record_previous` is True (e.g., after emitting a non-empty event batch)
        and an existing cursor differs from `new_cursor`, the prior cursor is preserved
        in `previousCursor` to support rewinding via `fab set .../.cursor -q cursor -i previous`.
        """
        norm = key.normalized()
        validate_consumer_name(norm.consumer)
        return self._save_cursor_unlocked(
            norm, new_cursor, record_previous=record_previous
        )

    def set_cursor(self, key: CursorKey, new_cursor: str) -> CursorRecord:
        """Atomically update `cursor` for `key` while holding the per-consumer lock."""
        norm = key.normalized()
        validate_consumer_name(norm.consumer)
        with self.consumer_lock(norm):
            return self._save_cursor_unlocked(norm, new_cursor, record_previous=True)

    def restore_cursor(
        self,
        key: CursorKey,
        cursor: str,
        *,
        previous_cursor: Optional[str] = None,
    ) -> CursorRecord:
        """Atomically write a restored cursor record under the per-consumer lock."""
        norm = key.normalized()
        validate_consumer_name(norm.consumer)
        with self.consumer_lock(norm):
            with self._file_lock(norm):
                record = CursorRecord(
                    workspace_id=norm.workspace_id,
                    artifact_id=norm.artifact_id,
                    rule_id=norm.rule_id,
                    consumer=norm.consumer,
                    cursor=cursor,
                    previous_cursor=previous_cursor,
                    updated_at=_utc_now_iso(),
                )
                self._write_cursor_record_unlocked(record)
                return record

    def rewind_cursor(self, key: CursorKey, display_path: str) -> CursorRecord:
        """Atomically rewind `cursor` back to `previousCursor`."""
        norm = key.normalized()
        validate_consumer_name(norm.consumer)
        cursor_path = self.cursor_file_path(norm)
        with self.consumer_lock(norm):
            with self._file_lock(norm):
                existing = self._read_cursor_file_unlocked(cursor_path)
                if existing is None or not existing.cursor:
                    raise FabricCLIError(
                        ErrorMessages.Monitor.cursor_not_found(
                            display_path, norm.consumer
                        ),
                        fab_constant.ERROR_NOT_FOUND,
                    )
                if not existing.previous_cursor:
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
                    cursor=existing.previous_cursor,
                    previous_cursor=None,
                    updated_at=_utc_now_iso(),
                )
                self._write_cursor_record_unlocked(record)
                return record

    def _delete_cursor_file_unlocked(self, norm: CursorKey) -> bool:
        cursor_path = self.cursor_file_path(norm)
        with self._file_lock(norm):
            if not os.path.exists(cursor_path):
                return False
            try:
                os.remove(cursor_path)
            except FileNotFoundError:
                return False
            self._prune_empty_rule_dirs(os.path.dirname(cursor_path))
            return True

    def reset_cursor(self, key: CursorKey, *, wait_timeout_sec: float = 0.0) -> bool:
        """Atomically remove the stored cursor entry for `key`.

        Returns:
            True if a cursor existed and was removed, False if none existed.
        """
        norm = key.normalized()
        validate_consumer_name(norm.consumer)
        with self.consumer_lock(norm, wait_timeout_sec=wait_timeout_sec):
            return self._delete_cursor_file_unlocked(norm)

    def delete_cursor_and_cleanup(
        self, key: CursorKey, *, wait_timeout_sec: float = 0.0
    ) -> bool:
        """Clear poller/stop metadata and delete any stored cursor under the consumer lock.

        Returns:
            True if a cursor existed and was removed, False if none existed.
        """
        norm = key.normalized()
        validate_consumer_name(norm.consumer)
        with self.consumer_lock(norm, wait_timeout_sec=wait_timeout_sec):
            self.clear_poller_state(norm)
            return self._delete_cursor_file_unlocked(norm)
