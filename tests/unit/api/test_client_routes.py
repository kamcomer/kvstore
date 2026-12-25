import asyncio
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from fastapi import HTTPException

from src.api.routes.client import KvSetRequest, delete_value, set_value
from src.api.schemas.client import KvSetRequest as SchemaKvSetRequest


def _request_for(node):
    return SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(node=node)))


def _leader_node():
    node = SimpleNamespace()
    node.id = 1
    node.role = "LEADER"
    node.is_leader = True
    node.leader_address = ("127.0.0.1", 8080)
    node.role_state = SimpleNamespace(term=3, role="LEADER")
    node.log = SimpleNamespace(
        details=SimpleNamespace(index=4, term=3),
        append=Mock(side_effect=lambda _term, _cmd: setattr(node.log.details, "index", node.log.details.index + 1)),
    )
    node.store = SimpleNamespace(value_store={})
    node.peers = [SimpleNamespace(id=2), SimpleNamespace(id=3)]
    node.match_index = {}
    node.commit_index = 4

    async def replicate(peer):
        # Only peer 2 answers, which makes a majority of three
        if peer.id == 2:
            node.commit_index = node.log.details.index
            return True
        return False

    node.sync_peer = Mock(side_effect=lambda p: asyncio.create_task(replicate(p)))
    node._update_commit_index = Mock()
    return node


def test_kv_set_request_route_reexport_matches_schema_type():
    assert KvSetRequest is SchemaKvSetRequest


@pytest.mark.asyncio
async def test_set_value_non_leader_returns_409_with_leader_info():
    node = SimpleNamespace(
        id=2,
        is_leader=False,
        role_state=SimpleNamespace(role="FOLLOWER"),
        leader_address=("127.0.0.1", 8080),
    )

    with pytest.raises(HTTPException) as exc:
        await set_value(_request_for(node), KvSetRequest(key="k", val="v"))

    assert exc.value.status_code == 409
    assert exc.value.detail["error"] == "not_leader"
    assert exc.value.detail["leader_address"]["port"] == 8080


@pytest.mark.asyncio
async def test_set_value_replicates_via_peer_rpc_and_commits_on_majority():
    node = _leader_node()

    payload = await set_value(_request_for(node), KvSetRequest(key="k", val="v"))

    assert payload["status"] == "ok"
    node.log.append.assert_called_once()
    assert [c.args[0].id for c in node.sync_peer.call_args_list] == [2, 3]


@pytest.mark.asyncio
async def test_set_value_returns_500_without_majority():
    node = _leader_node()
    node.sync_peer = Mock(
        side_effect=lambda _: asyncio.create_task(asyncio.sleep(0, False))
    )

    with pytest.raises(HTTPException) as exc:
        await set_value(_request_for(node), KvSetRequest(key="k", val="v"))

    assert exc.value.status_code == 500


@pytest.mark.asyncio
async def test_delete_value_single_node_commits_without_peer_rpc():
    node = _leader_node()
    node.peers = []

    payload = await delete_value(_request_for(node), "k")

    assert payload["status"] == "ok"
    node.sync_peer.assert_not_called()
    node.log.append.assert_called_once()
