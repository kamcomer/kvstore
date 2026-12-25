"""A node that missed writes gets them back from the leader.

The nodes are real and talk through the real client and route handlers. Only the
network between them is replaced, so a test can take a node offline.
"""

import asyncio
import json
from types import SimpleNamespace

import aiohttp
import pytest

from src.api.routes import internal
from src.api.services import replicate_and_commit
from src.core.logging import get_logger
from src.core.peer_http_client import PeerHttpClient
from src.core.raft import node as node_module
from src.core.raft.node import Node
from src.core.types import Command, NodeDetails, RpcRequest

ROUTES = {
    "/internal/v1/append": (internal.append_entries, "entries"),
    "/internal/v1/snapshot": (internal.install_snapshot, "state"),
    "/internal/v1/heartbeat": (internal.heartbeat, None),
}


class Cluster:
    def __init__(self, root, size=3):
        self.root = root
        self.offline: set[int] = set()
        self.nodes: dict[int, Node] = {}
        self.size = size
        for i in range(size):
            self.start(i)

    def start(self, i: int) -> Node:
        node = Node(i, data_dir=str(self.root / f"node{i}"))
        for j in range(self.size):
            if j != i:
                node.peers.append(self._link(i, j))
        self.nodes[i] = node
        return node

    def restart(self, i: int) -> Node:
        self.nodes[i].log.close()
        return self.start(i)

    def _link(self, source: int, target: int) -> PeerHttpClient:
        client = PeerHttpClient(
            NodeDetails(id=target, role="FOLLOWER", host="test", port=target)
        )
        client._max_retries = 0

        async def request_once(endpoint, params=None, payload=None):
            await asyncio.sleep(0)
            if {source, target} & self.offline:
                raise aiohttp.ClientConnectionError("offline")
            handler, body = ROUTES[endpoint]
            node = self.nodes[target]
            request = SimpleNamespace(
                app=SimpleNamespace(state=SimpleNamespace(node=node))
            )
            kwargs = {body: json.loads(json.dumps(payload))} if body else {}
            return await handler(request, **params, **kwargs)

        client._request_once = request_once
        return client

    def elect(self, i: int) -> Node:
        """Make a node leader in a new term, without running the timers."""
        node = self.nodes[i]
        node.role_state.term = max(n.role_state.term for n in self.nodes.values())
        node.role_state.become_candidate(i)
        node.role_state.become_leader()
        return node

    async def heartbeat(self, leader: Node) -> None:
        """Run two rounds: one to sync followers, one to tell them what committed."""
        for _ in range(2):
            await leader.send_to_all_peers(
                RpcRequest.heartbeat(
                    leader.id,
                    leader.role,
                    leader.term,
                    leader.log_details.index,
                    leader.log_details.term,
                    leader.commit_index,
                )
            )
            leader.sync_lagging_peers()
            await asyncio.gather(*leader._sync_tasks.values())

    def data(self, i: int) -> dict:
        return self.nodes[i].store.value_store

    def log(self, i: int) -> list[tuple]:
        entries = self.nodes[i].log.replay_log()
        return [(e.index, e.term, e.cmd.op, e.cmd.key, e.cmd.val) for e in entries]


async def put(leader: Node, key: str, val="v") -> bool:
    return await replicate_and_commit(
        leader, Command(op="SET", key=key, val=val), get_logger("test")
    )


@pytest.fixture
def cluster(tmp_path, monkeypatch):
    monkeypatch.setattr("src.core.raft.node.TimerTask.start", lambda self: None)
    c = Cluster(tmp_path)
    yield c
    for node in c.nodes.values():
        node.log.close()


@pytest.mark.asyncio
async def test_restarted_follower_gets_missed_writes_without_a_new_write(cluster):
    leader = cluster.elect(0)
    assert await put(leader, "before")
    await cluster.heartbeat(leader)

    cluster.offline.add(2)
    assert await put(leader, "missed-1")
    assert await put(leader, "missed-2")
    cluster.restart(2)
    assert "missed-1" not in cluster.data(2)

    cluster.offline.clear()
    await cluster.heartbeat(leader)

    assert cluster.data(2) == cluster.data(0)
    assert cluster.log(2) == cluster.log(0)


@pytest.mark.asyncio
async def test_catch_up_spans_several_batches(cluster, monkeypatch):
    monkeypatch.setattr(node_module, "SYNC_BATCH_SIZE", 3)
    leader = cluster.elect(0)
    cluster.offline.add(2)
    for i in range(10):
        assert await put(leader, f"k{i}", i)

    cluster.offline.clear()
    await cluster.heartbeat(leader)

    assert cluster.data(2) == {f"k{i}": i for i in range(10)}


@pytest.mark.asyncio
async def test_catch_up_uses_a_snapshot_when_entries_were_compacted(
    cluster, monkeypatch
):
    monkeypatch.setattr("src.core.raft.node.settings.SNAPSHOT_THRESHOLD", 5)
    leader = cluster.elect(0)
    cluster.offline.add(2)
    for i in range(12):
        assert await put(leader, f"k{i}", i)
    assert leader.log.snapshot_index > 0

    cluster.offline.clear()
    await cluster.heartbeat(leader)

    assert cluster.data(2) == {f"k{i}": i for i in range(12)}
    assert cluster.nodes[2].log.snapshot_index > 0
    assert cluster.restart(2).store.value_store == {f"k{i}": i for i in range(12)}


@pytest.mark.asyncio
async def test_writes_continue_after_every_node_compacts_its_log(cluster, monkeypatch):
    monkeypatch.setattr("src.core.raft.node.settings.SNAPSHOT_THRESHOLD", 5)
    leader = cluster.elect(0)

    for i in range(20):
        assert await put(leader, f"k{i}", i)
        await cluster.heartbeat(leader)

    for i in range(3):
        assert cluster.nodes[i].log.snapshot_index > 0
        assert cluster.data(i) == {f"k{n}": n for n in range(20)}


@pytest.mark.asyncio
async def test_old_leader_drops_writes_that_never_committed(cluster):
    old = cluster.elect(0)
    assert await put(old, "shared")
    await cluster.heartbeat(old)

    cluster.offline.add(0)
    assert await put(old, "lost") is False
    new = cluster.elect(1)
    assert await put(new, "kept")

    # Restarting applies the old leader's whole log, including the lost write
    assert "lost" in cluster.restart(0).store.value_store
    cluster.offline.clear()
    await cluster.heartbeat(new)

    assert cluster.data(0) == {"shared": "v", "kept": "v"}
    assert cluster.log(0) == cluster.log(1)


@pytest.mark.asyncio
async def test_write_is_not_committed_by_the_leader_alone(cluster):
    leader = cluster.elect(0)
    cluster.offline.update({1, 2})

    assert await put(leader, "k") is False

    assert leader.commit_index == 0
    assert cluster.data(0) == {}


@pytest.mark.asyncio
async def test_concurrent_writes_get_their_own_log_entries(cluster):
    leader = cluster.elect(0)

    results = await asyncio.gather(*(put(leader, f"k{i}", i) for i in range(20)))
    await cluster.heartbeat(leader)

    assert all(results)
    for i in range(3):
        assert cluster.data(i) == {f"k{n}": n for n in range(20)}
        assert cluster.log(i) == cluster.log(0)


@pytest.mark.asyncio
async def test_new_leader_commits_entries_from_the_previous_term(cluster):
    old = cluster.elect(0)
    assert await put(old, "k")
    # The old leader stops before telling anyone that the write committed
    cluster.offline.add(0)
    new = cluster.elect(1 if cluster.nodes[1].log.details.index == 2 else 2)
    await cluster.heartbeat(new)

    assert new.store.value_store == {"k": "v"}


@pytest.mark.asyncio
async def test_repeated_append_does_not_duplicate_entries(cluster):
    node = cluster.nodes[1]
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(node=node)))
    entries = [{"index": 1, "term": 1, "op": "SET", "key": "k", "val": "v"}]

    for _ in range(2):
        res = await internal.append_entries(request, 0, 1, 0, 0, 1, entries)
        assert res["success"] is True

    assert len(cluster.log(1)) == 1
    assert node.commit_index == 1


@pytest.mark.asyncio
async def test_follower_does_not_commit_past_a_gap(cluster):
    node = cluster.nodes[1]
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(node=node)))

    await internal.heartbeat(request, 0, 1, last_log_index=5, last_log_term=1, commit_index=5)

    assert node.commit_index == 0
    assert node.last_applied == 0


@pytest.mark.asyncio
async def test_stale_leader_is_refused_and_steps_down(cluster):
    old = cluster.elect(0)
    cluster.nodes[1].role_state.become_follower(9)
    old.log.append(old.term, Command(op="SET", key="k", val="v"))

    await old.sync_peer(old.peers[0])

    assert old.is_leader is False
    assert old.term == 9
    assert cluster.log(1) == []
