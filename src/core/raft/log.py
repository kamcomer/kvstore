import json
import os
from collections.abc import Iterator
from io import TextIOWrapper
from pathlib import Path

from ..exceptions import LogError
from ..logging import get_logger
from ..types import Command, LogDetails, LogEntry, WriteAheadLogResponse

logger = get_logger(__name__)


class WriteAheadLog:
    def __init__(self, name: str = "store_log.kvs", path: str = ".") -> None:
        self.path = Path(path)
        self.path.mkdir(parents=True, exist_ok=True)
        self.log_name = name
        self.log_path = self.path / name
        self.snapshot_path = self.path / f"{name}.snapshot.json"
        self.details = LogDetails()
        # Last entry folded into the snapshot; earlier entries are gone from the log
        self.snapshot_index = 0
        self.snapshot_term = 0

        self.file_handle: TextIOWrapper | None = None
        self.open()

    def __enter__(self) -> "WriteAheadLog":
        return self

    def __exit__(self):
        self.close()
        return False

    def open(self) -> None:
        self.file_handle = open(self.log_path, "a+")
        self.file_handle.seek(0)
        self.details = LogDetails()
        snapshot = self.load_snapshot()
        if snapshot:
            self.snapshot_index = snapshot["last_included_index"]
            self.snapshot_term = snapshot["last_included_term"]
            self.details.index = self.snapshot_index
            self.details.term = self.snapshot_term

        entry = None
        for line in self.file_handle:
            self.details.length += 1
            entry = LogEntry(**json.loads(line))

        if entry and entry.index > self.snapshot_index:
            self.details.index = entry.index
            self.details.term = entry.term

        self.file_handle.seek(0, 2)

    def get_last(self) -> LogEntry:
        if not self.file_handle:
            raise LogError

        entry = self.replay_log_from(self.details.index)
        if not entry:
            raise LogError
        return entry

    def append(self, term: int, cmd: Command) -> WriteAheadLogResponse:
        if not self.file_handle:
            raise LogError

        try:
            self.details.term = term
            self.details.index += 1
            self.details.length += 1
            entry = LogEntry(index=self.details.index, term=term, cmd=cmd)

            self.file_handle.write(entry.serialize())
            self.file_handle.write("\n")
            self.file_handle.flush()
            os.fsync(self.file_handle.fileno())
            return WriteAheadLogResponse.ok()
        except OSError as e:
            logger.error(f"Failed to append command to log: {e}")
            raise LogError

    def append_entries(self, entries: list[LogEntry]) -> None:
        """Append entries copied from the leader, keeping their index and term."""
        if not self.file_handle:
            raise LogError
        if not entries:
            return

        try:
            for entry in entries:
                self.file_handle.write(entry.serialize())
                self.file_handle.write("\n")
            self.file_handle.flush()
            os.fsync(self.file_handle.fileno())
        except OSError as e:
            logger.error(f"Failed to append entries to log: {e}")
            raise LogError
        self.details.index = entries[-1].index
        self.details.term = entries[-1].term
        self.details.length += len(entries)

    def entries_from(self, index: int, limit: int | None = None) -> list[LogEntry]:
        """Read up to `limit` entries, starting at `index`."""
        entries: list[LogEntry] = []
        for entry in self.replay_log():
            if limit is not None and len(entries) >= limit:
                break
            if entry.index >= index:
                entries.append(entry)
        return entries

    def truncate_from(self, index: int) -> None:
        """Drop the entry at `index` and everything after it."""
        self._rewrite([e for e in self.replay_log() if e.index < index])

    def install_snapshot(self, index: int, term: int, state: dict) -> None:
        """Replace the log up to `index` with a snapshot sent by the leader."""
        entry = self.replay_log_from(index)
        keep_tail = entry is not None and entry.term == term
        self.save_snapshot(index, term, state)
        if keep_tail:
            self.compact_up_to(index)
        else:
            self._rewrite([])

    def replay_log(self) -> Iterator[LogEntry]:
        if not self.file_handle:
            raise LogError

        self.file_handle.seek(0)
        for line in self.file_handle:
            yield LogEntry.deserialize(line)

    def load_snapshot(self) -> dict | None:
        if not self.snapshot_path.exists():
            return None

        try:
            with open(self.snapshot_path, "r", encoding="utf-8") as f:
                data = json.load(f)
        except (OSError, json.JSONDecodeError) as exc:
            logger.error("Failed to load snapshot: %s", exc)
            raise LogError

        required_keys = {"last_included_index", "last_included_term", "state"}
        if not required_keys.issubset(data):
            raise LogError
        return data

    def save_snapshot(self, index: int, term: int, state: dict) -> None:
        tmp_path = self.snapshot_path.with_suffix(".tmp")
        payload = {
            "last_included_index": index,
            "last_included_term": term,
            "state": state,
        }
        try:
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(payload, f)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, self.snapshot_path)
            self.snapshot_index = index
            self.snapshot_term = term
        except OSError as exc:
            logger.error("Failed to save snapshot: %s", exc)
            raise LogError

    def compact_up_to(self, index: int) -> None:
        self._rewrite([e for e in self.replay_log() if e.index > index])

    def _rewrite(self, entries: list[LogEntry]) -> None:
        # Swap in a finished file, so a crash can't leave a half-written log
        tmp_path = self.log_path.with_name(f"{self.log_name}.tmp")
        try:
            with open(tmp_path, "w", encoding="utf-8") as f:
                for entry in entries:
                    f.write(entry.serialize())
                    f.write("\n")
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, self.log_path)
        except OSError as exc:
            logger.error("Failed to rewrite log: %s", exc)
            raise LogError

        self.close()
        self.open()

    def close(self):
        if self.file_handle and not self.file_handle.closed:
            self.file_handle.close()
            self.file_handle = None

    def replay_log_from(self, index: int) -> LogEntry | None:
        """Replay log starting from a specific index."""
        if not self.file_handle:
            raise LogError

        self.file_handle.seek(0)
        for line in self.file_handle:
            entry = LogEntry.deserialize(line)
            if entry.index == index:
                return entry
        return None
