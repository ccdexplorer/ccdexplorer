"""The block analyser asks the other nodes when its own does not have a block yet.

It is triggered by heartbeat storing a block, and heartbeat only stores a block
one of the nodes has finalized -- so a node answering "block not found" is
behind, not right. On 2026-12-29 the analyser sat on ccd-10's node while it
received or processed blocks 4-12 seconds late, and 56 blocks between 04:30
and 05:40 UTC (and three more at 09:00) were recorded as failures that the mini's
node could have answered at once. A node that cannot be reached already made
the client switch; one that is behind now does too.
"""

import grpc
import pytest

from ccdexplorer.domain.generic import NET
from ccdexplorer.ms_block_analyser.node_fallback import fetch_block_events

BLOCK = "ab" * 32


class RpcError(grpc.RpcError):
    def __init__(self, code):
        self._code = code

    def code(self):
        return self._code


class Client:
    """Three nodes; `has_block` says which ones already have it."""

    def __init__(self, has_block, hosts=("ccd-200", "ccd-10", "ccd-100"), start=1):
        self.hosts = {NET.MAINNET: [{"host": h, "port": 20000} for h in hosts]}
        self.index = start
        self.has_block = has_block
        self.asked: list[str] = []

    @property
    def node(self):
        return self.hosts[NET.MAINNET][self.index]["host"]

    def get_block_transaction_events(self, block_hash, net):
        self.asked.append(self.node)
        if callable(self.has_block):
            answer = self.has_block(self.node, len(self.asked))
        else:
            answer = self.node in self.has_block
        if answer is True:
            return f"events from {self.node}"
        raise answer if isinstance(answer, Exception) else RpcError(grpc.StatusCode.NOT_FOUND)

    def switch_node(self, net):
        self.index = (self.index + 1) % len(self.hosts[net])
        return self.node

    def current_node(self, net):
        return self.node


def _no_sleep(seconds):
    pass


def test_the_current_node_is_asked_first_and_nothing_else_when_it_has_the_block():
    client = Client(has_block={"ccd-10"})

    assert fetch_block_events(client, BLOCK, NET.MAINNET, sleep=_no_sleep) == "events from ccd-10"
    assert client.asked == ["ccd-10"]


def test_a_node_that_is_behind_hands_over_to_the_next():
    """The 2026-12-29 case: ccd-10 does not have it yet, the next node does."""
    client = Client(has_block={"ccd-100", "ccd-200"})

    assert fetch_block_events(client, BLOCK, NET.MAINNET, sleep=_no_sleep) == "events from ccd-100"
    assert client.asked == ["ccd-10", "ccd-100"]


def test_the_switch_sticks():
    client = Client(has_block={"ccd-100"})
    fetch_block_events(client, BLOCK, NET.MAINNET, sleep=_no_sleep)

    assert client.node == "ccd-100"


def test_every_node_is_tried_before_waiting():
    client = Client(has_block={"ccd-200"})
    slept = []

    fetch_block_events(client, BLOCK, NET.MAINNET, sleep=slept.append)

    assert client.asked == ["ccd-10", "ccd-100", "ccd-200"]
    assert slept == []


def test_if_no_node_has_it_yet_it_waits_and_goes_round_once_more():
    def has_block(node, call):
        return call > 3 and node == "ccd-10"

    client = Client(has_block=has_block)
    slept = []

    assert (
        fetch_block_events(client, BLOCK, NET.MAINNET, sleep=slept.append) == "events from ccd-10"
    )
    assert client.asked == ["ccd-10", "ccd-100", "ccd-200", "ccd-10"]
    assert slept == [1.0]


def test_still_not_found_after_two_rounds_is_raised():
    client = Client(has_block=set())

    with pytest.raises(grpc.RpcError) as raised:
        fetch_block_events(client, BLOCK, NET.MAINNET, sleep=_no_sleep)

    assert raised.value.code() == grpc.StatusCode.NOT_FOUND
    assert len(client.asked) == 6


def test_other_errors_are_not_a_reason_to_switch():
    """The client already handles unreachable nodes itself; anything else is a real fault."""
    client = Client(has_block=lambda node, call: RpcError(grpc.StatusCode.INTERNAL))

    with pytest.raises(grpc.RpcError) as raised:
        fetch_block_events(client, BLOCK, NET.MAINNET, sleep=_no_sleep)

    assert raised.value.code() == grpc.StatusCode.INTERNAL
    assert client.asked == ["ccd-10"]


def test_a_single_node_is_asked_again_after_the_wait():
    client = Client(has_block=lambda node, call: call == 2, hosts=("ccd-10",), start=0)
    slept = []

    assert (
        fetch_block_events(client, BLOCK, NET.MAINNET, sleep=slept.append) == "events from ccd-10"
    )
    assert slept == [1.0]
