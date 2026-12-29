"""Asking the other nodes for a block the analyser's own node does not have yet.

The analyser is triggered by heartbeat storing a block, and heartbeat only
stores a block one of the nodes has finalized. So "block not found" here means
the analyser's node is behind, not that the block does not exist: on
2026-12-29 ccd-10's node received or processed blocks 4-12 seconds late, and
59 blocks were recorded as failures that another node could have answered.
"""

import time
from typing import Callable

import grpc

from ccdexplorer.domain.generic import NET

#: Full rounds over every node before giving up. The second, after a short
#: wait, covers the rare case where heartbeat's node is not in this list.
ROUNDS = 2
WAIT_BETWEEN_ROUNDS_S = 1.0


def _is_not_found(error: grpc.RpcError) -> bool:
    try:
        return error.code() == grpc.StatusCode.NOT_FOUND  # type: ignore[attr-defined]
    except Exception:
        return False


def fetch_block_events(
    client, block_hash: str, net: NET, *, sleep: Callable[[float], None] = time.sleep
):
    """get_block_transaction_events, switching node on "block not found".

    Every node is asked once, starting with the current one; then a short wait
    and one more round. The switch sticks, so the analyser stays on a node
    that has been keeping up. Any other error is raised at once: the client
    already moves off a node it cannot reach.
    """
    nodes = max(len(client.hosts.get(net) or []), 1)
    tries = nodes * ROUNDS
    for attempt in range(1, tries + 1):
        try:
            return client.get_block_transaction_events(block_hash, net)
        except grpc.RpcError as error:
            if not _is_not_found(error) or attempt == tries:
                raise
            behind = client.current_node(net)
            if attempt % nodes == 0:
                sleep(WAIT_BETWEEN_ROUNDS_S)
            if nodes > 1:
                now = client.switch_node(net)
                print(f"[producer] block {block_hash} not on {behind} yet, asking {now}")
