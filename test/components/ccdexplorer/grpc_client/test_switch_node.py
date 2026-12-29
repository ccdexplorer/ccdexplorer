"""GRPCClient.switch_node: move a net to its next node on request.

For a caller that knows better than the client that the current node is the
wrong one to ask -- the block analyser, when its node is behind. The node is
not down, so it is not put in the 30s cooldown that an unreachable one gets.
"""

import threading

from ccdexplorer.domain.generic import NET
from ccdexplorer.grpc_client import GRPCClient


def _client(hosts=("ccd-200", "ccd-10", "ccd-100"), start=1):
    client = GRPCClient.__new__(GRPCClient)
    client.hosts = {NET.MAINNET: [{"host": h, "port": 20000} for h in hosts]}
    client.host_index = {NET.MAINNET: start}
    client._down_until = {}
    client._was_ready = {NET.MAINNET: True}
    client._reconnect_lock = {NET.MAINNET: threading.Lock()}
    client.connected = []
    client._connect_net = lambda net: client.connected.append(
        client.hosts[net][client.host_index[net]]["host"]
    )
    return client


def test_moves_to_the_next_node_and_reconnects():
    client = _client()

    assert client.switch_node(NET.MAINNET).startswith("ccd-100:20000")
    assert client.host_index[NET.MAINNET] == 2
    assert client.connected == ["ccd-100"]


def test_wraps_around():
    client = _client(start=2)
    client.switch_node(NET.MAINNET)

    assert client.host_index[NET.MAINNET] == 0


def test_the_node_it_left_is_not_put_in_cooldown():
    client = _client()
    client.switch_node(NET.MAINNET)

    assert client._down_until == {}


def test_the_new_channel_is_probed_before_use():
    client = _client()
    client.switch_node(NET.MAINNET)

    assert client._was_ready[NET.MAINNET] is False


def test_a_single_node_stays_put():
    client = _client(hosts=("ccd-10",), start=0)
    client.switch_node(NET.MAINNET)

    assert client.host_index[NET.MAINNET] == 0
    assert client.connected == []
