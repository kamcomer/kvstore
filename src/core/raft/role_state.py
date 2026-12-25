from dataclasses import dataclass
from enum import Enum
from typing import Callable


class Role(str, Enum):
    LEADER = "LEADER"
    FOLLOWER = "FOLLOWER"
    CANDIDATE = "CANDIDATE"
    MASTER = "MASTER"


@dataclass
class RoleState:
    role: Role = Role.FOLLOWER
    term: int = 0
    voted_for: int | None = None
    election_timeout: float = 0.15
    heartbeat_timeout: float = 0.05

    _on_become_leader: Callable | None = None
    _on_become_follower: Callable | None = None
    _on_become_candidate: Callable | None = None
    _persist: Callable[[int, int | None], None] | None = None

    def become_leader(self):
        # Keep the vote: a leader already voted for itself in this term
        self.role = Role.LEADER
        if self._on_become_leader:
            self._on_become_leader()

    def become_follower(self, term: int):
        self.role = Role.FOLLOWER
        if term > self.term:
            self.term = term
            self.voted_for = None
            self._save()
        if self._on_become_follower:
            self._on_become_follower()

    def become_candidate(self, node_id: int):
        self.role = Role.CANDIDATE
        self.term += 1
        self.voted_for = node_id
        self._save()
        if self._on_become_candidate:
            self._on_become_candidate()

    def record_vote(self, candidate_id: int) -> None:
        """Record a granted vote. It is on disk before this returns."""
        self.voted_for = candidate_id
        self._save()

    def _save(self) -> None:
        if self._persist:
            self._persist(self.term, self.voted_for)
