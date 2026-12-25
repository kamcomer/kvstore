import json
import os
from pathlib import Path

from ..exceptions import LogError
from ..logging import get_logger

logger = get_logger(__name__)


class HardState:
    """Durable copy of the term and vote, which Raft needs to survive a restart.

    A node that forgets its vote can vote twice in one term, which lets two
    leaders be elected.
    """

    def __init__(self, name: str, path: str = ".") -> None:
        self.dir = Path(path)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.path = self.dir / f"{name}.state.json"

    def load(self) -> tuple[int, int | None]:
        if not self.path.exists():
            return 0, None
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            return data["term"], data["voted_for"]
        except (OSError, ValueError, KeyError, TypeError) as exc:
            logger.error("Failed to load term and vote: %s", exc)
            raise LogError from exc

    def save(self, term: int, voted_for: int | None) -> None:
        tmp_path = self.path.with_suffix(".tmp")
        try:
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump({"term": term, "voted_for": voted_for}, f)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, self.path)
            # The rename itself is only durable once the directory is synced
            dir_fd = os.open(self.dir, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except OSError as exc:
            logger.error("Failed to save term and vote: %s", exc)
            raise LogError from exc
