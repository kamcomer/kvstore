import asyncio

from fastapi import HTTPException

from ...core.types import Command


def leader_unavailable_error(node) -> HTTPException:
    leader_addr = node.leader_address
    return HTTPException(
        status_code=409,
        detail={
            "error": "not_leader",
            "leader_address": (
                {"host": leader_addr[0], "port": leader_addr[1]}
                if leader_addr
                else None
            ),
        },
    )


async def replicate_and_commit(node, cmd: Command, logger) -> bool:
    """Write to the leader's log, then wait until a majority has the entry.

    False means the write isn't confirmed. It stays in the log, so it can still
    commit later if this node remains leader.
    """
    term = node.role_state.term
    node.log.append(term, cmd)
    index = node.log.details.index

    if len(node.peers) == 0:
        node._update_commit_index()
        return True

    pending = {node.sync_peer(peer) for peer in node.peers}
    while pending and node.commit_index < index:
        _, pending = await asyncio.wait(
            pending, return_when=asyncio.FIRST_COMPLETED
        )

    committed = (
        node.is_leader and node.role_state.term == term and node.commit_index >= index
    )
    if not committed:
        logger.warning("Entry %s did not reach a majority", index)
    return committed
