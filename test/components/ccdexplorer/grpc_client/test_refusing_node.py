"""A node that keeps refusing requests is left for the next one.

On 2026-12-30 the mini's mainnet node answered RESOURCE_EXHAUSTED ("Too many
concurrent requests") to every request for about three hours, then again after
a redeploy, while ccd-10's node answered everything. The client retried a
refusal on the same node, so every caller stayed on the refusing node:
heartbeat stalled, the bot failed ~800 blocks, the indexers retried hundreds of
times.

One refusal is still retried in place; it may be a moment's load. A second in
a row, in the same call or the next one, moves the net to its next node and
gives the refusing node the 30s cooldown an unreachable node gets.
"""

import threading

import grpc
import pytest

from ccdexplorer.grpc_client.core import GRPCClient, NET


class FakeRpcError(grpc.RpcError):
    def __init__(self, code: grpc.StatusCode):
        super().__init__()
        self._code = code

    def code(self):
        return self._code


REFUSED = grpc.StatusCode.RESOURCE_EXHAUSTED


class Node:
    """A node's GetConsensusInfo: answers, or refuses the next `refuse` calls."""

    def __init__(self, name: str, refuse: int = 0):
        self.name = name
        self.refuse = refuse
        self.calls = 0

    def __call__(self, request, timeout=None):
        self.calls += 1
        if self.refuse:
            self.refuse -= 1
            raise FakeRpcError(REFUSED)
        return f"answer from {self.name}"


def make_client(*nodes: Node) -> GRPCClient:
    c = GRPCClient.__new__(GRPCClient)
    c.hosts = {NET.MAINNET: [{"host": n.name, "port": 20000} for n in nodes]}
    c.host_index = {NET.MAINNET: 0}
    c._was_ready = {NET.MAINNET: True}
    c._down_until = {}
    c._cooldown_s = 30.0
    c._throttled_in_a_row = {NET.MAINNET: 0}
    c._reconnect_lock = {NET.MAINNET: threading.Lock()}
    c._backoff = lambda attempt: None
    c.check_connection = lambda net, attempts=1, timeout_s=0.5: True

    def connect(net):
        node = nodes[c.host_index[net]]
        c.stub_mainnet = type("Stub", (), {"GetConsensusInfo": staticmethod(node)})()

    c._connect_net = connect
    connect(NET.MAINNET)
    return c


def call(c: GRPCClient, retries: int = 2):
    return c.stub_on_net(NET.MAINNET, "GetConsensusInfo", None, retries=retries)


def test_a_single_refusal_is_retried_on_the_same_node():
    mini, ccd10 = Node("mini", refuse=1), Node("ccd-10")
    c = make_client(mini, ccd10)

    assert call(c) == "answer from mini"
    assert c.host_index[NET.MAINNET] == 0
    assert ccd10.calls == 0


def test_a_second_refusal_in_a_row_moves_to_the_next_node():
    mini, ccd10 = Node("mini", refuse=99), Node("ccd-10")
    c = make_client(mini, ccd10)

    assert call(c) == "answer from ccd-10"
    assert mini.calls == 2
    assert c.host_index[NET.MAINNET] == 1


def test_the_refusing_node_is_put_in_cooldown():
    c = make_client(Node("mini", refuse=99), Node("ccd-10"))
    call(c)

    assert (NET.MAINNET, 0) in c._down_until


def test_the_move_sticks_for_the_next_call():
    mini, ccd10 = Node("mini", refuse=2), Node("ccd-10")
    c = make_client(mini, ccd10)
    call(c)

    assert call(c) == "answer from ccd-10"
    assert mini.calls == 2


def test_refusals_count_across_calls_that_do_not_retry():
    """A caller with retries=0 gets its refusal raised, but the second one in a
    row still moves the net, so the next call goes elsewhere."""
    mini, ccd10 = Node("mini", refuse=99), Node("ccd-10")
    c = make_client(mini, ccd10)

    with pytest.raises(grpc.RpcError):
        call(c, retries=0)
    assert c.host_index[NET.MAINNET] == 0
    with pytest.raises(grpc.RpcError):
        call(c, retries=0)

    assert call(c, retries=0) == "answer from ccd-10"


def test_an_answer_resets_the_count():
    mini = Node("mini", refuse=1)
    c = make_client(mini, Node("ccd-10"))

    with pytest.raises(grpc.RpcError):
        call(c, retries=0)
    assert call(c, retries=0) == "answer from mini"
    mini.refuse = 1
    with pytest.raises(grpc.RpcError):
        call(c, retries=0)

    assert c.host_index[NET.MAINNET] == 0


def test_a_single_node_is_never_left():
    only = Node("ccd-10", refuse=99)
    c = make_client(only)

    with pytest.raises(grpc.RpcError):
        call(c)

    assert only.calls == 3
    assert c.host_index[NET.MAINNET] == 0
    assert c._down_until == {}
