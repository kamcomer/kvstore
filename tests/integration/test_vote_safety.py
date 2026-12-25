"""A node must vote for at most one candidate per term, across refusals and restarts."""

from types import SimpleNamespace

import pytest

from src.api.routes.internal import request_vote
from src.core.exceptions import LogError
from src.core.raft.election_strategy import ElectionStrategy
from src.core.raft.hard_state import HardState
from src.core.raft.node import Node
from src.core.raft.role_state import Role
from src.core.types import Command, RpcResponse


@pytest.fixture
def make_node(tmp_path, monkeypatch):
    # These tests drive votes directly, so the background timers stay off
    monkeypatch.setattr("src.core.raft.node.TimerTask.start", lambda self: None)
    nodes = []

    def make(node_id: int = 9) -> Node:
        node = Node(node_id, data_dir=str(tmp_path))
        nodes.append(node)
        return node

    yield make
    for node in nodes:
        node.log.close()


async def _ask(node: Node, candidate_id: int, term: int) -> bool:
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(node=node)))
    res = await request_vote(request, candidate_id, term, 0, 0)
    return res["vote"]


@pytest.mark.asyncio
async def test_refusing_a_candidate_keeps_the_earlier_vote(make_node):
    node = make_node()

    assert await _ask(node, 1, term=5) is True
    assert await _ask(node, 2, term=5) is False
    assert await _ask(node, 2, term=5) is False
    assert await _ask(node, 1, term=5) is True


@pytest.mark.asyncio
async def test_vote_for_node_zero_counts(make_node):
    node = make_node()

    assert await _ask(node, 0, term=5) is True
    assert await _ask(node, 2, term=5) is False


@pytest.mark.asyncio
async def test_new_term_allows_a_new_vote(make_node):
    node = make_node()

    assert await _ask(node, 1, term=5) is True
    assert await _ask(node, 2, term=6) is True


@pytest.mark.asyncio
async def test_leader_does_not_vote_for_another_candidate_in_its_term(make_node):
    node = make_node()
    node.role_state.become_candidate(node.id)
    node.role_state.become_leader()

    assert await _ask(node, 2, term=node.role_state.term) is False


@pytest.mark.asyncio
async def test_vote_survives_restart(make_node):
    assert await _ask(make_node(), 1, term=5) is True

    restarted = make_node()

    assert restarted.role_state.term == 5
    assert await _ask(restarted, 2, term=5) is False
    assert await _ask(restarted, 1, term=5) is True


def test_candidacy_survives_restart(make_node):
    make_node().role_state.become_candidate(9)

    restarted = make_node()

    assert restarted.role_state.term == 1
    assert restarted.role_state.voted_for == 9


def test_term_falls_back_to_log_for_older_data(make_node):
    make_node().log.append(4, Command(op="SET", key="k", val="v"))

    restarted = make_node()

    assert restarted.role_state.term == 4
    assert restarted.role_state.voted_for is None


@pytest.mark.asyncio
async def test_vote_is_refused_when_it_cannot_be_saved(make_node):
    node = make_node()

    def fail(term, voted_for):
        raise LogError("disk full")

    node.role_state._persist = fail

    assert await _ask(node, 1, term=5) is False


def test_corrupt_state_file_stops_startup(tmp_path):
    state = HardState("n", path=str(tmp_path))
    state.path.write_text("{", encoding="utf-8")

    with pytest.raises(LogError):
        state.load()


@pytest.mark.asyncio
@pytest.mark.parametrize("newer_term_arrives", [False, True])
async def test_ballots_only_count_for_their_own_term(make_node, newer_term_arrives):
    node = make_node()
    node.peers = [SimpleNamespace(id=1), SimpleNamespace(id=2)]

    async def ballots(_request):
        if newer_term_arrives:
            node.role_state.become_follower(node.role_state.term + 1)
        return [RpcResponse.vote_response(i, Role.FOLLOWER, True) for i in (1, 2)]

    node.send_to_all_peers = ballots

    await ElectionStrategy(node)._start_election()

    assert node.is_leader is not newer_term_arrives
