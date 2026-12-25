from typing import Any

from fastapi import APIRouter, Request, HTTPException

from ...core.config import settings
from ...core.exceptions import LogError
from ...core.logging import get_logger
from ...core.metrics import get_metrics
from ...core.types import Command, LogEntry
from ...core.raft.role_state import Role
from ..services import collect_peer_readiness

logger = get_logger(__name__)

router = APIRouter(tags=["internal"])


def get_node(request: Request):
    """Get node from app state."""
    node = request.app.state.node
    if node is None:
        raise HTTPException(status_code=503, detail="Node not initialized")
    return node


@router.get("/health")
async def health_check(request: Request) -> dict[str, str]:
    return {"status": "healthy"}


@router.get("/ready")
async def ready_check(request: Request) -> dict[str, Any]:
    node = request.app.state.node
    if node is None:
        raise HTTPException(status_code=503, detail="Not ready")

    issues: list[str] = []

    if node.role not in {Role.LEADER, Role.FOLLOWER, Role.CANDIDATE}:
        issues.append(f"invalid_role:{node.role}")
    if node.term < 0:
        issues.append("invalid_term")
    if node.commit_index > node.log.details.index:
        issues.append("commit_index_ahead_of_log")
    if node.last_applied > node.commit_index:
        issues.append("last_applied_ahead_of_commit")

    timeout = max(settings.RPC_HTTP_TOTAL_TIMEOUT_SEC, 0.1)
    reachable_peers, peer_errors = await collect_peer_readiness(node.peers, timeout)

    total_nodes = len(node.peers) + 1
    quorum = total_nodes // 2 + 1
    reachable_nodes = 1 + reachable_peers

    if node.is_leader and reachable_nodes < quorum:
        issues.append(
            f"leader_without_quorum:reachable_nodes={reachable_nodes},required={quorum}"
        )

    if (
        node.role in {Role.FOLLOWER, Role.CANDIDATE}
        and settings.CLUSTER_SIZE > 1
        and len(node.peers) > 0
        and reachable_peers == 0
    ):
        issues.append("no_reachable_peers")

    if issues:
        detail = {
            "status": "not_ready",
            "issues": issues,
            "reachable_peers": reachable_peers,
            "total_peers": len(node.peers),
            "peer_errors": peer_errors,
        }
        raise HTTPException(status_code=503, detail=detail)

    return {
        "status": "ready",
        "role": node.role,
        "term": node.term,
        "reachable_peers": reachable_peers,
        "total_peers": len(node.peers),
    }


@router.get("/leader")
async def leader_info(request: Request) -> dict[str, Any]:
    node = get_node(request)

    if node.is_leader:
        return {
            "leader_id": node.id,
            "address": f"{node.host}:{node.port}",
        }

    return {"leader_id": None, "status": "unknown"}


@router.post("/ping")
async def ping(request: Request) -> dict[str, Any]:
    """Peer registration endpoint."""
    node = get_node(request)
    logger.debug(
        f"Ping from node {node.id}: role_state.role={node.role_state.role}, is_leader={node.is_leader}"
    )
    return {
        "status": "ok",
        "node_id": node.id,
        "role": node.role,
    }


@router.post("/vote")
async def request_vote(
    request: Request,
    candidate_id: int,
    term: int,
    last_log_index: int,
    last_log_term: int,
) -> dict[str, Any]:
    """Election vote request."""
    node = get_node(request)

    try:
        vote = node.cast_vote(candidate_id, term, last_log_index, last_log_term)
    except LogError:
        # A vote that isn't on disk must not be given
        vote = False

    return {
        "vote": vote,
        "term": node.role_state.term,
        "node_id": node.id,
    }


def _reject_stale_leader(node, term: int) -> dict[str, Any] | None:
    """Follow a leader with a current term. Return the refusal for an older one."""
    if term < node.role_state.term:
        return {"success": False, "term": node.role_state.term}
    if term > node.role_state.term:
        node.role_state.become_follower(term)
    node.election_task.reset()
    return None


@router.post("/append")
async def append_entries(
    request: Request,
    leader_id: int,
    term: int,
    prev_log_index: int,
    prev_log_term: int,
    leader_commit: int = 0,
    entries: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Log replication append entries."""
    node = get_node(request)

    if refusal := _reject_stale_leader(node, term):
        return refusal

    # Entries without a term come from a leader on an older version
    parsed = [
        LogEntry(index=index, term=entry.get("term", term), cmd=Command(**entry))
        for index, entry in enumerate(entries or [], start=prev_log_index + 1)
    ]
    success = node.append_from_leader(
        prev_log_index, prev_log_term, parsed, leader_commit
    )
    return {
        "success": success,
        "term": node.role_state.term,
        "last_log_index": node.log.details.index,
        "peer_id": node.id,
    }


@router.post("/snapshot")
async def install_snapshot(
    request: Request,
    leader_id: int,
    term: int,
    last_included_index: int,
    last_included_term: int,
    state: dict[str, Any],
) -> dict[str, Any]:
    """Replace this node's data when the entries it needs were compacted away."""
    node = get_node(request)

    if refusal := _reject_stale_leader(node, term):
        return refusal

    node.install_snapshot(last_included_index, last_included_term, state)
    return {"success": True, "term": node.role_state.term}


@router.post("/heartbeat")
async def heartbeat(
    request: Request,
    leader_id: int,
    term: int,
    last_log_index: int,
    last_log_term: int,
    commit_index: int = 0,
) -> dict[str, Any]:
    """Leader heartbeat/keepalive."""
    node = get_node(request)

    if refusal := _reject_stale_leader(node, term):
        return refusal

    # Only trust the commit index once this log is known to match the leader's
    if (
        node.log.details.index >= last_log_index
        and node._term_at(last_log_index) == last_log_term
    ):
        node.advance_commit(min(commit_index, last_log_index))

    return {
        "success": True,
        "term": node.role_state.term,
    }


@router.get("/metrics")
async def get_metrics_endpoint() -> dict[str, Any]:
    """Get collected metrics."""
    metrics = get_metrics()
    return metrics.get_all_metrics()
