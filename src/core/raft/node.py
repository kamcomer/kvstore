import asyncio
import functools
import random
import time
from typing import Any

from ..config import settings
from ..exceptions import LogError
from ..logging import get_logger
from ..metrics import get_metrics
from ..peer_http_client import PeerHttpClient
from ..types import (
    Command,
    LogDetails,
    LogEntry,
    NodeDetails,
    RpcRequest,
    RpcResponse,
)
from ..util.timer import TimerTask
from .election_strategy import ElectionStrategy
from .hard_state import HardState
from .heartbeat_strategy import HeartbeatStrategy
from .key_value_store import KeyValueStore
from .log import WriteAheadLog
from .role_state import Role, RoleState

ROLE_LABEL_KEY = "kvstore-role"
ROLE_LABEL_LEADER = "leader"
ROLE_LABEL_FOLLOWER = "follower"


try:
    from kubernetes import client as k8s_client, config as k8s_config
    from kubernetes.client import ApiException
except ImportError:  # pragma: no cover - optional dep
    k8s_client = None
    k8s_config = None
    ApiException = None

logger = get_logger(__name__)

DEFAULT_ELECTION_TIMEOUT_MAX = 2.0
DEFAULT_ELECTION_TIMEOUT_MIN = 1.0
DEFAULT_HEARTBEAT_TIMEOUT = 0.1
# Entries sent to a follower in one request while it catches up
SYNC_BATCH_SIZE = 200


class Node:
    def __init__(
        self,
        id: int,
        port: int = 0,
        host: str = "0.0.0.0",
        data_dir: str = ".",
    ) -> None:
        self.id = id
        self.port = port
        self.host = host
        self.role_state = RoleState(
            heartbeat_timeout=DEFAULT_HEARTBEAT_TIMEOUT,
            election_timeout=random.uniform(
                DEFAULT_ELECTION_TIMEOUT_MIN, DEFAULT_ELECTION_TIMEOUT_MAX
            ),
        )

        self.pod_name = settings.POD_NAME
        self.namespace = settings.NAMESPACE
        self._k8s_api = None
        self._k8s_config_loaded = False

        self.election_task = TimerTask(ElectionStrategy(self))
        self.heartbeat_task = TimerTask(HeartbeatStrategy(self))

        self.role_state._on_become_leader = self._become_leader
        self.role_state._on_become_follower = self._step_down
        self.role_state._on_become_candidate = self._step_down

        self.log = WriteAheadLog(f"kvs_store_{self.id}", path=data_dir)
        self.hard_state = HardState(f"kvs_store_{self.id}", path=data_dir)
        self._restore_term_and_vote()
        self.role_state._persist = self.hard_state.save
        self.store = KeyValueStore()

        self.commit_index = 0
        self.last_applied = 0
        self._restore_state_from_storage()

        self.peers: list[PeerHttpClient] = []
        self.match_index: dict[int, int] = {}
        self.next_index: dict[int, int] = {}
        self._sync_tasks: dict[int, asyncio.Task[bool]] = {}

        logger.info(f"Node initialized: {self.details}")

        self._schedule_role_label(ROLE_LABEL_FOLLOWER)

        self.election_task.start()

    # STATE CHANGE METHODS
    ############################################################################
    def _become_leader(self) -> None:
        old_role = self.role_state.role
        logger.info(
            f"Node {self.id}: Becoming LEADER (was {old_role}, term {self.role_state.term})"
        )
        self.election_task.stop()
        self.heartbeat_task.start()
        logger.info(f"Node {self.id}: Now LEADER, election stopped, heartbeat started")
        self._schedule_role_label(ROLE_LABEL_LEADER)

        self.match_index = {peer.id: 0 for peer in self.peers}
        self.next_index = {
            peer.id: self.log.details.index + 1 for peer in self.peers
        }
        # Entries from earlier terms only commit once one from this term does.
        # Heartbeats notice that followers lack this entry and send it.
        self.log.append(self.role_state.term, Command(op="NOOP", key="", val=None))

        metrics = get_metrics()
        metrics.increment_counter_sync("raft_role_changes.leader")
        if hasattr(self, "_election_start_time"):
            duration_ms = (time.perf_counter() - self._election_start_time) * 1000
            metrics.record_timing_sync("raft_election_duration_ms", duration_ms)
            delattr(self, "_election_start_time")

    def _step_down(self) -> None:
        old_role = self.role_state.role
        logger.info(
            f"Node {self.id}: Stepping down from {old_role} to FOLLOWER (term {self.role_state.term})"
        )
        self.heartbeat_task.stop()
        self.election_task.start()
        logger.info(
            f"Node {self.id}: Now FOLLOWER, heartbeat stopped, election started"
        )
        self._schedule_role_label(ROLE_LABEL_FOLLOWER)
        self.commit_index = 0

        metrics = get_metrics()
        metrics.increment_counter_sync("raft_role_changes.follower")

    # K8S
    ############################################################################
    def _schedule_role_label(self, label: str) -> None:
        if not self.pod_name:
            return
        try:
            asyncio.create_task(self._patch_role_label(label))
        except RuntimeError:
            logger.debug("Event loop unavailable; skipping label patch (%s)", label)

    async def _get_k8s_api(self):
        if (
            not self.pod_name
            or not self.namespace
            or k8s_client is None
            or k8s_config is None
        ):
            return None

        if self._k8s_api:
            return self._k8s_api

        loop = asyncio.get_running_loop()
        try:
            await loop.run_in_executor(None, k8s_config.load_incluster_config)
            self._k8s_config_loaded = True
            self._k8s_api = k8s_client.CoreV1Api()
            return self._k8s_api
        except Exception as exc:  # pragma: no cover - best effort
            logger.warning("Failed to load in-cluster config: %s", exc)
            return None

    async def _patch_role_label(self, label_value: str) -> None:
        api = await self._get_k8s_api()
        if api is None:
            return

        body = {"metadata": {"labels": {ROLE_LABEL_KEY: label_value}}}
        loop = asyncio.get_running_loop()
        try:
            await loop.run_in_executor(
                None,
                functools.partial(
                    api.patch_namespaced_pod,
                    self.pod_name,
                    self.namespace,
                    body,
                ),
            )
            logger.info(
                "Patched pod %s label %s=%s",
                self.pod_name,
                ROLE_LABEL_KEY,
                label_value,
            )
        except Exception as exc:
            logger.warning("Unable to patch pod label: %s", exc)

    # RPC HANDLER METHODS
    ############################################################################
    async def _handle_ping(self, req: RpcRequest) -> RpcResponse:
        if req.term > self.role_state.term:
            self.role_state.become_follower(req.term)
        self.election_task.reset()
        return RpcResponse.ok(self.id, self.role, {"Success": "Ping success"})

    async def _handle_client_get(self, req: RpcRequest) -> RpcResponse:
        if not req.payload:
            return RpcResponse.err(self.id, self.role, {"Error": "No command provided"})

        cmd = Command(**req.payload) if isinstance(req.payload, dict) else req.payload
        val = self.store.value_store.get(cmd.key)
        return RpcResponse.ok(self.id, self.role, {"val": val})

    async def _handle_client_write(self, req: RpcRequest) -> RpcResponse:
        if not self.is_leader:
            return RpcResponse.err(
                self.id,
                self.role,
                {
                    "Error": f"Sent CLIENT WRITE command to follower node, should send to Leader node at {self.leader_address}"
                },
            )

        if not req.payload:
            return RpcResponse.err(self.id, self.role, {"Error": "No command provided"})

        cmd = Command(**req.payload) if isinstance(req.payload, dict) else req.payload

        next_index = self.log.details.index + 1
        responses = await self.send_to_all_peers(
            RpcRequest.append_entry(
                self.id,
                self.role,
                self.role_state.term,
                self.log.details.index,
                self.log.details.term,
                cmd,
            )
        )

        follower_acks = 0
        acked_peer_ids: list[int] = []
        for res in responses:
            if res.status == "ACK":
                follower_acks += 1
                acked_peer_ids.append(res.node_id)

        if self._has_majority(follower_acks):
            self.log.append(self.role_state.term, cmd)
            for peer_id in acked_peer_ids:
                self.match_index[peer_id] = next_index
            self.match_index[self.id] = self.log.details.index
            self._update_commit_index()
            return RpcResponse.ok(
                self.id, self.role, {"Success": "Client Write Success"}
            )

        logger.debug("Less than half of the peers acknowledged")
        return RpcResponse.err(
            self.id, self.role, {"Error": "Majority of peers did not acknowledge"}
        )

    async def _handle_append_entry(self, req: RpcRequest) -> RpcResponse:
        if not req.payload:
            return RpcResponse.err(self.id, self.role, {"Error": "No command provided"})
        if req.term < self.role_state.term:
            return RpcResponse.err(
                self.id,
                self.role,
                {"Error": f"Stale leader term, {req.term}<{self.role_state.term}"},
            )
        if req.term > self.role_state.term:
            self.role_state.become_follower(req.term)
        logger.debug(f"AppendEntry from leader {req.node_id}, term {req.term}")
        cmd = Command(**req.payload) if isinstance(req.payload, dict) else req.payload
        self.log.append(req.term, cmd)
        return RpcResponse.ack(self.id, self.role)

    async def _handle_vote_request(self, req: RpcRequest) -> RpcResponse:
        try:
            vote = self.cast_vote(
                req.node_id, req.term, req.last_log_index, req.last_log_term
            )
            return RpcResponse.vote_response(self.id, self.role, vote)
        except LogError:
            return RpcResponse.err(
                self.id, self.role, {"Error": "Issue validating log"}
            )

    # PEER METHODS
    ############################################################################
    async def send_to_all_peers(self, request: RpcRequest) -> list[RpcResponse]:
        if len(self.peers) == 0:
            raise ValueError("No peers registered")

        responses = []
        for peer in self.peers:
            try:
                responses.append(await peer.send_rpc(request))
            except (ConnectionError, TimeoutError, OSError) as e:
                logger.warning(f"Failed to send rpc to peer {peer.id}: %s", e)
                responses.append(RpcResponse.err(peer.id, peer.role, {"Error": str(e)}))

        return responses

    async def send_to_peer(self, peer_id: int, request: RpcRequest) -> RpcResponse:
        if len(self.peers) == 0:
            raise ValueError("No peers registered")

        for peer in self.peers:
            if peer.id == peer_id:
                return await peer.send_rpc(request)

        raise ValueError("Target Peer not registered")

    async def register_peers(self, peers: list[NodeDetails]) -> None:
        for peer in peers:
            if self.id == peer.id:
                continue
            await self.register_peer(peer)

    async def register_peer(self, peer_details: NodeDetails) -> bool:
        if any(peer.id == peer_details.id for peer in self.peers):
            logger.debug(
                "Peer already registered: node=%s peer_id=%s",
                self.id,
                peer_details.id,
            )
            return True

        logger.info(f"Registering peer: {peer_details}")
        peer = PeerHttpClient(peer_details)
        res = await peer.send_rpc(
            RpcRequest.ping(
                self.id,
                self.role,
                self.role_state.term,
                self.log.details.index,
                self.log.details.term,
            )
        )
        if res.is_ok:
            logger.info(f"Successfully registered peer: {peer_details.address}")
            self.peers.append(peer)
            return True

        logger.warning(f"Failed to register peer: {peer}")
        await peer.close()
        return False

    # REPLICATION: LEADER SIDE
    ############################################################################
    def sync_lagging_peers(self) -> None:
        """Start sending missing entries to every peer known to be behind."""
        if not self.is_leader:
            return
        for peer in self.peers:
            if self.match_index.get(peer.id, 0) < self.log.details.index:
                self.sync_peer(peer)

    def sync_peer(self, peer: PeerHttpClient) -> asyncio.Task[bool]:
        """Bring a peer's log up to date, joining a sync already under way."""
        task = self._sync_tasks.get(peer.id)
        if task is None or task.done():
            task = asyncio.create_task(self._sync_peer(peer))
            self._sync_tasks[peer.id] = task
        return task

    async def _sync_peer(self, peer: PeerHttpClient) -> bool:
        term = self.role_state.term
        try:
            while self.is_leader and self.role_state.term == term:
                last_index = self.log.details.index
                if self.match_index.get(peer.id, 0) >= last_index:
                    return True

                next_index = self.next_index.get(peer.id, last_index + 1)
                request, sent_up_to = self._build_sync_request(next_index)
                response = await peer.send_rpc(request)

                if not self.is_leader or self.role_state.term != term:
                    return False
                if response.is_ack:
                    self.next_index[peer.id] = sent_up_to + 1
                    self.update_match_index(peer.id, sent_up_to)
                    continue

                payload = response.payload or {}
                if payload.get("term", 0) > term:
                    self.role_state.become_follower(payload["term"])
                    return False
                if "last_log_index" not in payload or next_index <= 1:
                    return False
                # The logs differ before next_index, so step back and try again
                self.next_index[peer.id] = max(
                    1, min(next_index - 1, payload["last_log_index"] + 1)
                )
        except (LogError, ConnectionError, TimeoutError, OSError) as exc:
            logger.warning("Failed to sync peer %s: %s", peer.id, exc)
        return False

    def _build_sync_request(self, next_index: int) -> tuple[RpcRequest, int]:
        """Return the next request for a peer, and the last index it covers."""
        if next_index <= self.log.snapshot_index:
            snapshot = self.log.load_snapshot()
            if snapshot is None:
                raise LogError("Snapshot file is missing")
            index = snapshot["last_included_index"]
            return (
                RpcRequest.install_snapshot(
                    self.id,
                    self.role,
                    self.role_state.term,
                    index,
                    snapshot["last_included_term"],
                    snapshot["state"],
                ),
                index,
            )

        prev_index = next_index - 1
        prev_term = self._term_at(prev_index)
        if prev_term is None:
            raise LogError(f"No entry at index {prev_index}")
        entries = self.log.entries_from(next_index, SYNC_BATCH_SIZE)
        return (
            RpcRequest.append_entries(
                self.id,
                self.role,
                self.role_state.term,
                prev_index,
                prev_term,
                entries,
                self.commit_index,
            ),
            prev_index + len(entries),
        )

    # REPLICATION: FOLLOWER SIDE
    ############################################################################
    def _term_at(self, index: int) -> int | None:
        """Term of a log entry, or None if this node doesn't have it."""
        if index == 0:
            return 0
        if index == self.log.details.index:
            return self.log.details.term
        if index > self.log.details.index:
            return None
        entry = self.log.replay_log_from(index)
        if entry:
            return entry.term
        if index == self.log.snapshot_index:
            return self.log.snapshot_term
        return None

    def append_from_leader(
        self,
        prev_index: int,
        prev_term: int,
        entries: list[LogEntry],
        leader_commit: int,
    ) -> bool:
        """Store entries that follow `prev_index`. False if the logs don't match there."""
        # Anything inside the snapshot is committed, so it matches every leader
        if (
            prev_index >= self.log.snapshot_index
            and self._term_at(prev_index) != prev_term
        ):
            return False

        last_index = prev_index + len(entries)
        entries = [e for e in entries if e.index > self.log.snapshot_index]
        if entries:
            existing = self.log.entries_from(entries[0].index, len(entries))
            for mine, theirs in zip(existing, entries):
                if mine.term != theirs.term:
                    self._truncate_log(theirs.index)
                    break
            self.log.append_entries(
                [e for e in entries if e.index > self.log.details.index]
            )

        self.advance_commit(min(leader_commit, last_index))
        return True

    def install_snapshot(self, index: int, term: int, state: dict[str, Any]) -> None:
        if index <= self.log.snapshot_index:
            return
        self.log.install_snapshot(index, term, state)
        # Entries after the snapshot are kept only when they follow on from it
        self.commit_index = max(index, min(self.commit_index, self.log.details.index))
        self._rebuild_store(self.commit_index)

    def advance_commit(self, index: int) -> None:
        """Commit up to `index`, which must be known to match the leader's log."""
        if index > self.commit_index:
            self.commit_index = index
            self._apply_committed()

    def _truncate_log(self, index: int) -> None:
        logger.info("Node %s: Dropping entries from index %s", self.id, index)
        self.log.truncate_from(index)
        # After a restart the store can hold entries that never committed
        if self.last_applied >= index:
            self.commit_index = min(self.commit_index, index - 1)
            self._rebuild_store(index - 1)

    def _rebuild_store(self, up_to: int) -> None:
        """Reload the snapshot, then apply log entries up to an index."""
        snapshot = self.log.load_snapshot()
        self.store.value_store = dict(snapshot["state"]) if snapshot else {}
        self.last_applied = self.log.snapshot_index
        for entry in self.log.replay_log():
            if self.last_applied < entry.index <= up_to:
                self.store.apply(entry.cmd)
                self.last_applied = entry.index

    async def close_peer_sessions(self) -> None:
        for peer in self.peers:
            try:
                await peer.close()
            except Exception as exc:  # pragma: no cover - best effort cleanup
                logger.warning(
                    "Failed closing peer session: node=%s peer=%s err=%s",
                    self.id,
                    peer.id,
                    exc,
                )

    async def shutdown(self) -> None:
        logger.info("Node %s shutdown started", self.id)
        self.heartbeat_task.stop()
        self.election_task.stop()
        for task in self._sync_tasks.values():
            task.cancel()
        await asyncio.gather(*self._sync_tasks.values(), return_exceptions=True)
        await self.close_peer_sessions()
        self.log.close()
        logger.info("Node %s shutdown complete", self.id)

    def _restore_term_and_vote(self) -> None:
        term, voted_for = self.hard_state.load()
        # Data written before votes were saved has only the log's term
        if self.log.details.term > term:
            term, voted_for = self.log.details.term, None
        self.role_state.term = term
        self.role_state.voted_for = voted_for

    def _restore_state_from_storage(self) -> None:
        snapshot = self.log.load_snapshot()
        if snapshot:
            self.store.value_store = dict(snapshot.get("state", {}))
            self.commit_index = snapshot["last_included_index"]
            self.last_applied = snapshot["last_included_index"]

        for entry in self.log.replay_log():
            if entry.index <= self.last_applied:
                continue
            self.store.apply(entry.cmd)
            self.last_applied = entry.index

        if self.last_applied > self.commit_index:
            self.commit_index = self.last_applied

    def _maybe_create_snapshot(self) -> None:
        if not settings.SNAPSHOT_ENABLED:
            return
        if self.last_applied <= 0:
            return
        log_length = getattr(self.log.details, "length", 0)
        if log_length < settings.SNAPSHOT_THRESHOLD:
            return
        if not all(
            hasattr(self.log, attr)
            for attr in ("replay_log_from", "save_snapshot", "compact_up_to")
        ):
            return

        entry = self.log.replay_log_from(self.last_applied)
        snapshot_term = entry.term if entry else self.log.details.term
        logger.info(
            "Creating snapshot: node=%s index=%s term=%s wal_length=%s",
            self.id,
            self.last_applied,
            snapshot_term,
            log_length,
        )
        self.log.save_snapshot(
            self.last_applied,
            snapshot_term,
            dict(self.store.value_store),
        )
        self.log.compact_up_to(self.last_applied)

    # Utility
    ###########################################################################
    def cast_vote(
        self,
        candidate_id: int,
        candidate_term: int,
        candidate_last_log_index: int,
        candidate_last_log_term: int,
    ) -> bool:
        """Answer a vote request. A refusal leaves an earlier vote in place."""
        if candidate_term > self.role_state.term:
            self.role_state.become_follower(candidate_term)
        vote = self.get_vote_decision(
            candidate_id,
            candidate_term,
            candidate_last_log_index,
            candidate_last_log_term,
        )
        if vote:
            self.role_state.record_vote(candidate_id)
        return vote

    def get_vote_decision(
        self,
        candidate_id: int,
        candidate_term: int,
        candidate_last_log_index: int,
        candidate_last_log_term: int,
    ) -> bool:
        logger.info(
            f"Vote decision: candidate={candidate_id}, candidate_term={candidate_term}, my_log_term={self.log.details.term}, my_role_term={self.role_state.term}"
        )

        if candidate_term < self.role_state.term:
            logger.info(
                f"Vote NO: candidate_term {candidate_term} < my_term {self.role_state.term}"
            )
            return False

        # Compare with None, because 0 is a valid node id
        if self.role_state.voted_for not in (None, candidate_id):
            logger.info(f"Vote NO: already voted for {self.role_state.voted_for}")
            return False

        if candidate_last_log_term < self.log.details.term:
            logger.info(
                f"Vote NO: candidate_last_log_term {candidate_last_log_term} < log_term {self.log.details.term}"
            )
            return False
        if (
            candidate_last_log_term == self.log.details.term
            and candidate_last_log_index < self.log.details.index
        ):
            logger.info(
                f"Vote NO: candidate_last_log_index {candidate_last_log_index} < log_index {self.log.details.index}"
            )
            return False

        logger.info(f"Vote YES for candidate {candidate_id}")
        return True

    # CLASS PROPS
    ############################################################################
    @property
    def details(self) -> NodeDetails:
        return NodeDetails(
            id=self.id,
            role=self.role_state.role,
            host=self.host,
            port=self.port,
        )

    @property
    def log_details(self) -> LogDetails:
        return self.log.details

    @property
    def role(self) -> str:
        return self.role_state.role

    @property
    def term(self) -> int:
        return self.role_state.term

    @property
    def is_leader(self) -> bool:
        return self.role_state.role == Role.LEADER

    @property
    def is_candidate(self) -> bool:
        return self.role_state.role == Role.CANDIDATE

    @property
    def is_follower(self) -> bool:
        return self.role_state.role == Role.FOLLOWER

    @property
    def address(self) -> tuple[str, int]:
        return (self.host, self.port)

    @property
    def leader_address(self) -> tuple[str, int] | None:
        if self.is_leader:
            return self.address
        for peer in self.peers:
            if peer.role == Role.LEADER:
                return peer.address
        return None

    def update_match_index(self, peer_id: int, match_idx: int) -> None:
        """Update match index for a peer and check for new commits."""
        self.match_index[peer_id] = match_idx
        self._update_commit_index()

    def _update_commit_index(self) -> None:
        """Update commit index based on majority replication."""
        if not self.is_leader:
            return

        local_index = self.log.details.index
        candidate_indexes = {local_index, *self.match_index.values()}

        for candidate in sorted(candidate_indexes, reverse=True):
            if candidate <= self.commit_index:
                continue
            # The leader is the 1, so leave out its own entry in match_index
            replicated_count = 1 + sum(
                1
                for peer_id, idx in self.match_index.items()
                if peer_id != self.id and idx >= candidate
            )
            if replicated_count >= self._quorum_size():
                # Raft only counts replicas for entries from the leader's own term
                if self._term_at(candidate) != self.role_state.term:
                    return
                old_commit = self.commit_index
                self.commit_index = candidate
                logger.info(
                    f"Node {self.id}: Commit index updated from {old_commit} to {self.commit_index}"
                )
                self._apply_committed()
                return

    def _quorum_size(self) -> int:
        total_nodes = len(self.peers) + 1
        return total_nodes // 2 + 1

    def _has_majority(self, follower_acks: int) -> bool:
        return (1 + follower_acks) >= self._quorum_size()

    def _apply_committed(self) -> None:
        """Apply all committed entries to the state machine."""
        applied_any = False
        missing = self.commit_index - self.last_applied
        if missing <= 0:
            return
        for entry in self.log.entries_from(self.last_applied + 1, missing):
            # Never skip an entry: a gap means it hasn't arrived yet
            if entry.index != self.last_applied + 1:
                break
            self.store.apply(entry.cmd)
            self.last_applied = entry.index
            applied_any = True
            logger.info(
                f"Node {self.id}: Applied entry index {self.last_applied}, cmd={entry.cmd}"
            )
        if applied_any:
            self._maybe_create_snapshot()
