# ruff: noqa: F403, F405, E402
from __future__ import annotations

from .health_pb2_grpc import HealthStub
from .service_pb2_grpc import QueriesStub
from ccdexplorer.env import GRPC_MAINNET, GRPC_TESTNET, GRPC_DEVNET
from ccdexplorer.tooter import Tooter, TooterChannel, TooterType
from .types_pb2 import *
import grpc
from ccdexplorer.domain.generic import NET
import importlib
import os
from rich.console import Console
import threading
import time
import random

_prometheus_client = importlib.import_module("prometheus_client")
Counter = _prometheus_client.Counter


console = Console()

GRPC_NET_UNRESPONSIVE_TOTAL = Counter(
    "ccd_grpc_net_unresponsive_total",
    "Number of times gRPC calls failed for a net after all retries",
    ["net", "reason"],
)


def _record_net_unresponsive(net: str, reason: str) -> None:
    """Best-effort metric write. In prometheus_client's multiprocess mode this
    touches a file under PROMETHEUS_MULTIPROC_DIR; if that directory isn't set
    up in a given process's environment (e.g. not every service that imports
    this module also sets up the multiprocess registry), a failed increment
    here must never take down the gRPC call it's just trying to record.
    """
    try:
        GRPC_NET_UNRESPONSIVE_TOTAL.labels(net=net, reason=reason).inc()
    except Exception as error:
        console.log(f"Could not record ccd_grpc_net_unresponsive_total metric: {error}")


_RETRYABLE = {
    grpc.StatusCode.UNAVAILABLE,
    grpc.StatusCode.DEADLINE_EXCEEDED,
}
# Server is rejecting the call due to load (e.g. a devnet node capping
# concurrent requests), not because the connection is broken. Worth a
# backoff-and-retry, but NOT a channel teardown/rebuild -- forcing a fresh
# TLS handshake on every throttled call just adds more connection load onto
# a node that's already telling us it's overloaded.
_THROTTLED = {
    grpc.StatusCode.RESOURCE_EXHAUSTED,
}

HOME_IP = os.environ.get("HOME_IP", "")

from .queries._GetPoolInfo import (
    Mixin as _GetPoolInfo,
)
from .queries._GetPoolDelegatorsRewardPeriod import (
    Mixin as _GetPoolDelegatorsRewardPeriod,
)
from .queries._GetPassiveDelegatorsRewardPeriod import (
    Mixin as _GetPassiveDelegatorsRewardPeriod,
)
from .queries._GetAccountList import (
    Mixin as _GetAccountList,
)
from .queries._GetBakerList import (
    Mixin as _GetBakerList,
)
from .queries._GetBlocksAtHeight import (
    Mixin as _GetBlocksAtHeight,
)
from .queries._GetBlocks import (
    Mixin as _GetBlocks,
)
from .queries._GetFinalizedBlocks import (
    Mixin as _GetFinalizedBlocks,
)
from .queries._GetInstanceInfo import (
    Mixin as _GetInstanceInfo,
)
from .queries._GetInstanceList import (
    Mixin as _GetInstanceList,
)
from .queries._GetAnonymityRevokers import (
    Mixin as _GetAnonymityRevokers,
)
from .queries._GetIdentityProviders import (
    Mixin as _GetIdentityProviders,
)
from .queries._GetPoolDelegators import (
    Mixin as _GetPoolDelegators,
)
from .queries._GetPassiveDelegators import (
    Mixin as _GetPassiveDelegators,
)
from .queries._GetAccountInfo import (
    Mixin as _GetAccountInfo,
)
from .queries._GetBlockInfo import (
    Mixin as _GetBlockInfo,
)
from .queries._GetElectionInfo import (
    Mixin as _GetElectionInfo,
)
from .queries._GetTokenomicsInfo import (
    Mixin as _GetTokenomicsInfo,
)
from .queries._GetPassiveDelegationInfo import (
    Mixin as _GetPassiveDelegationInfo,
)
from .queries._GetBlockTransactionEvents import (
    Mixin as _GetBlockTransactionEvents,
)
from .queries._GetBlockItemStatus import (
    Mixin as _GetBlockItemStatus,
)
from .queries._GetBlockSpecialEvents import (
    Mixin as _GetBlockSpecialEvents,
)
from .queries._GetBlockPendingUpdates import (
    Mixin as _GetBlockPendingUpdates,
)
from .queries._GetModuleSource import (
    Mixin as _GetModuleSource,
)
from .queries._GetBlockChainParameters import (
    Mixin as _GetBlockChainParameters,
)
from .queries._InvokeInstance import (
    Mixin as _InvokeInstance,
)
from .queries._GetConsensusInfo import (
    Mixin as _GetConsensusInfo,
)

from .queries._GetBakerEarliestWinTime import (
    Mixin as _GetBakerEarliestWinTime,
)
from .queries._CheckHealth import (
    Mixin as _CheckHealth,
)
from .queries._GetGetConsensusDetailedStatus import (
    Mixin as _GetGetConsensusDetailedStatus,
)
from .queries._GetScheduledReleaseAccounts import (
    Mixin as _GetScheduledReleaseAccounts,
)
from .queries._GetCooldownAccounts import (
    Mixin as _GetCooldownAccounts,
)
from .queries._GetPreCooldownAccounts import (
    Mixin as _GetPreCooldownAccounts,
)
from .queries._GetPrePreCooldownAccounts import (
    Mixin as _GetPrePreCooldownAccounts,
)

from .queries._GetTokenInfo import (
    Mixin as _GetTokenInfo,
)

from .queries._GetTokenList import (
    Mixin as _GetTokenList,
)

from .queries._GetTokenAuthorizations import (
    Mixin as _GetTokenAuthorizations,
)

from .queries._GetLockInfo import (
    Mixin as _GetLockInfo,
)

from .queries._GetLockList import (
    Mixin as _GetLockList,
)

from .queries._GetWinningBakersEpoch import (
    Mixin as _GetWinningBakersEpoch,
)
from .queries._GetModuleList import (
    Mixin as _GetModuleList,
)
from .queries._GetBakersRewardPeriod import (
    Mixin as _GetBakersRewardPeriod,
)


class GRPCClient(  # type: ignore
    _GetPoolInfo,
    _GetAccountList,
    _GetBakerList,
    _GetInstanceInfo,
    _GetInstanceList,
    _GetBlocks,
    _GetFinalizedBlocks,
    _GetBlocksAtHeight,
    _GetIdentityProviders,
    _GetAnonymityRevokers,
    _GetPassiveDelegationInfo,
    _GetPassiveDelegators,
    _GetPoolDelegators,
    _GetPoolDelegatorsRewardPeriod,
    _GetPassiveDelegatorsRewardPeriod,
    _GetAccountInfo,
    _GetBlockInfo,
    _GetElectionInfo,
    _GetBlockTransactionEvents,
    _GetBlockItemStatus,
    _GetBlockSpecialEvents,
    _GetBlockPendingUpdates,
    _GetTokenomicsInfo,
    _GetModuleSource,
    _GetBlockChainParameters,
    _InvokeInstance,
    _GetConsensusInfo,
    _GetBakerEarliestWinTime,
    _CheckHealth,
    _GetGetConsensusDetailedStatus,
    _GetScheduledReleaseAccounts,
    _GetCooldownAccounts,
    _GetPreCooldownAccounts,
    _GetPrePreCooldownAccounts,
    _GetTokenInfo,
    _GetTokenList,
    _GetTokenAuthorizations,
    _GetLockInfo,
    _GetLockList,
    _GetWinningBakersEpoch,
    _GetModuleList,
    _GetBakersRewardPeriod,
    # _SendBlockItem,
):
    def __init__(
        self,
        net: str = "mainnet",
        *,
        warmup: bool = True,
        warmup_timeout_s: float = 1.0,
        warmup_attempts: int = 1,
        warmup_nets: tuple[NET, ...] | None = None,
    ):
        self.net = NET(net)
        self._was_ready = {NET.MAINNET: False, NET.TESTNET: False, NET.DEVNET: False}
        self.host_index = {NET.MAINNET: 0, NET.TESTNET: 0, NET.DEVNET: 0}
        self.hosts: dict[NET, list[dict]] = {}
        self._down_until: dict[tuple[NET, int], float] = {}
        self._cooldown_s = 30.0
        self._throttled_in_a_row = {NET.MAINNET: 0, NET.TESTNET: 0, NET.DEVNET: 0}
        # Configure hosts
        self.hosts[NET.MAINNET] = GRPC_MAINNET
        self.hosts[NET.TESTNET] = GRPC_TESTNET
        self.hosts[NET.DEVNET] = GRPC_DEVNET

        # Reconnect locks (single-process stampede protection)
        self._reconnect_lock = {
            NET.MAINNET: threading.Lock(),
            NET.TESTNET: threading.Lock(),
            NET.DEVNET: threading.Lock(),
        }

        # Build channels/stubs if host lists exist
        self.channel_mainnet = None
        self.stub_mainnet = None
        self.health_mainnet = None
        self.channel_testnet = None
        self.stub_testnet = None
        self.health_testnet = None
        self.channel_devnet = None
        self.stub_devnet = None
        self.health_devnet = None

        for n in (NET.MAINNET, NET.TESTNET, NET.DEVNET):
            if self.hosts.get(n):
                self._connect_net(n)

        # Optional warmup: bounded, never infinite
        if warmup:
            if warmup_nets is None:
                # Default: warm the configured net only (safer startup)
                warmup_nets = (self.net,)

            for n in warmup_nets:
                if self.hosts.get(n):
                    # bounded check; does not loop forever
                    self.check_connection(n, attempts=warmup_attempts, timeout_s=warmup_timeout_s)

    def stub_on_net(
        self,
        net: NET,
        method_name: str,
        request,
        *,
        timeout: float = 30.0,
        retries: int = 2,
        streaming: bool = False,
        connect_timeout_s: float = 0.5,
    ):
        """
        Unary: returns the response message.
        Streaming: returns a list of streamed messages (consumes the stream).
        """

        # A net with no hosts is a configuration gap, not a node that is down.
        # env/settings.py yields [] for GRPC_MAINNET or GRPC_TESTNET when the
        # variable is unset, and __init__ leaves the channel and stub as None in
        # that case. Without this, the indexing two lines down is [][0] --
        # IndexError: list index out of range, once per endpoint, saying nothing
        # about what is actually wrong.
        if not self.hosts.get(net):
            _record_net_unresponsive(net.value, "no_host_configured")
            raise ConnectionError(
                f"no gRPC host configured for {net.value} -- set GRPC_{net.value.upper()}"
            )

        for attempt in range(retries + 1):
            # Adjust readiness timeout for secure endpoints (you already have _current_is_secure, or inline the logic)
            rt = connect_timeout_s
            if "--secure--" in self.hosts[net][self.host_index[net]]["host"]:
                rt = max(rt, 2.0)

            # Fast readiness gate (bounded). Once a channel has been observed
            # ready, skip this probe on the hot path -- it costs a real
            # channel_ready_future()/result() round trip on every single call
            # otherwise. An actual RPC failure below flips _was_ready back to
            # False, which re-arms the probe on the next attempt/call.
            if not self._was_ready[net]:
                ok = self.check_connection(net, attempts=1, timeout_s=rt)
                if not ok:
                    # If the channel is not ready, treat as retryable within our bounded loop
                    if attempt < retries:
                        if len(self.hosts[net]) > 1:
                            self._mark_host_down(net)
                            self._rotate_host(net)
                        self._reconnect_net(net)
                        self._backoff(attempt)
                        continue

                    # All readiness attempts exhausted → net considered unresponsive for this call
                    _record_net_unresponsive(net.value, "connect_not_ready")
                    raise ConnectionError(f"gRPC channel not ready for {net.value}")

            stub = getattr(self, f"stub_{net.value}")
            method = getattr(stub, method_name, None)
            if method is None:
                raise AttributeError(f"No gRPC method {method_name}")

            try:
                if not streaming:
                    # Unary call
                    response = method(request, timeout=timeout)
                else:
                    # Server-streaming: call and consume the iterator so we can retry cleanly
                    stream_iter = method(request, timeout=timeout)
                    response = []
                    for item in stream_iter:
                        response.append(item)
                self._throttled_in_a_row[net] = 0
                return response

            except grpc.RpcError as e:
                throttled = self._is_throttled(e)
                retryable = throttled or self._is_retryable(e)

                if throttled:
                    self._throttled_in_a_row[net] += 1
                    if self._throttled_in_a_row[net] >= 2 and len(self.hosts[net]) > 1:
                        # Refused twice in a row, in this call or across calls:
                        # the node is full, not having a moment. On 2026-12-30
                        # the mini's node refused everything for hours while
                        # ccd-10's answered. Leave it, with the cooldown an
                        # unreachable node gets so we don't rotate straight back.
                        self._throttled_in_a_row[net] = 0
                        self._was_ready[net] = False
                        self._mark_host_down(net)
                        self._rotate_host(net)
                        self._reconnect_net(net)
                    if attempt < retries:
                        # A first refusal is retried on the same channel: the
                        # node may only be briefly loaded, and a reconnect would
                        # pile connection churn onto it.
                        self._backoff(attempt)
                        continue
                else:
                    # Any other answer means the node took the request.
                    self._throttled_in_a_row[net] = 0

                if retryable and attempt < retries:
                    # Connection-level failure: mark not-ready, switch host
                    # if possible, rebuild the channel, then retry.
                    self._was_ready[net] = False
                    if len(self.hosts[net]) > 1:
                        self._mark_host_down(net)
                        self._rotate_host(net)
                    self._reconnect_net(net)
                    self._backoff(attempt)
                    continue

                # Retries exhausted or non-retryable error → net considered unresponsive for this call
                if retryable:
                    reason = "rpc_retry_exhausted"
                else:
                    reason = "rpc_non_retryable"

                _record_net_unresponsive(net.value, reason)

                raise

    def _is_retryable(self, e: grpc.RpcError) -> bool:
        try:
            return e.code() in _RETRYABLE  # type: ignore[attr-defined]
        except Exception:
            return False

    def _is_throttled(self, e: grpc.RpcError) -> bool:
        try:
            return e.code() in _THROTTLED  # type: ignore[attr-defined]
        except Exception:
            return False

    def _backoff(self, attempt: int) -> None:
        # Small bounded exponential backoff with jitter (keeps incidents from flapping)
        base = 0.1 * (2**attempt)  # 0.1, 0.2, 0.4 ...
        sleep_s = min(0.5, base) + random.uniform(0.0, 0.05)
        time.sleep(sleep_s)

    def _current_is_secure(self, net: NET) -> bool:
        return "--secure--" in self.hosts[net][self.host_index[net]]["host"]

    def current_node(self, net: NET) -> str:
        """Best-effort identity (host:port + pool index) of the gRPC node
        currently selected for `net`.

        Note: `stub_on_net` rotates hosts on failure, so when read right after a
        call this reflects the host that ultimately served (or last attempted)
        the request. Intended for diagnostic logging.
        """
        try:
            idx = self.host_index[net]
            host = self.hosts[net][idx]
            return f"{host.get('host')}:{host.get('port')} (idx={idx})"
        except Exception:
            return "unknown-node"

    def check_connection(
        self, net: NET = NET.MAINNET, *, attempts: int = 2, timeout_s: float = 1.0
    ) -> bool:
        channel_to_check = getattr(self, f"channel_{net.value}")

        # No hosts configured means __init__ never built a channel. Answering the
        # question with False beats raising on a None channel, which is what
        # grpc.channel_ready_future(None) does.
        if channel_to_check is None or not self.hosts.get(net):
            return False

        for _ in range(attempts):
            try:
                grpc.channel_ready_future(channel_to_check).result(timeout=timeout_s)

                if not self._was_ready[net]:
                    console.log(
                        f"GRPCClient channel ready for {net.value}: "
                        f"{self.hosts[net][self.host_index[net]]['host']}:"
                        f"{self.hosts[net][self.host_index[net]]['port']}"
                    )

                self._was_ready[net] = True
                return True
            except grpc.FutureTimeoutError:
                self._was_ready[net] = False

                if len(self.hosts[net]) > 1:
                    self._mark_host_down(net)
                    self._rotate_host(net)

                self._reconnect_net(net)

        return False

    def _mark_host_down(self, net: NET) -> None:
        self._down_until[(net, self.host_index[net])] = time.monotonic() + self._cooldown_s

    def _rotate_host(self, net: NET) -> None:
        n = len(self.hosts[net])
        now = time.monotonic()
        for _ in range(n):
            self.host_index[net] = (self.host_index[net] + 1) % n
            if self._down_until.get((net, self.host_index[net]), 0.0) <= now:
                return
        # all cooled down, keep current index

    def switch_node(self, net: NET) -> str:
        """Move `net` to its next node, for a caller that knows the current one
        is the wrong one to ask -- the block analyser, when its node is behind.

        Unlike a connection failure, the node it leaves is not down, so it gets
        no cooldown. The new channel is probed before its first call. Returns
        the node now in use.
        """
        if len(self.hosts.get(net) or []) > 1:
            self.host_index[net] = (self.host_index[net] + 1) % len(self.hosts[net])
            self._was_ready[net] = False
            self._reconnect_net(net)
        return self.current_node(net)

    def _reconnect_net(self, net: NET) -> None:
        # prevent stampede inside a single process
        with self._reconnect_lock[net]:
            self._connect_net(net)

    def _connect_net(self, net: NET) -> None:
        # connect ONLY this net; leave the others untouched
        channel, stub, health = self._build_channel_and_stub(net)
        if net == NET.MAINNET:
            self.channel_mainnet, self.stub_mainnet, self.health_mainnet = channel, stub, health
        elif net == NET.TESTNET:
            self.channel_testnet, self.stub_testnet, self.health_testnet = channel, stub, health
        else:
            self.channel_devnet, self.stub_devnet, self.health_devnet = channel, stub, health

    def _build_channel_and_stub(self, net: NET):
        host_cfg = self.hosts[net][self.host_index[net]]
        host = host_cfg["host"]
        port = host_cfg["port"]

        use_secure = "--secure--" in host
        host = host.replace("--secure--", "")
        address = f"{host}:{port}"

        # Common options: conservative defaults, no behavior change yet
        options = [
            ("grpc.keepalive_time_ms", 30_000),
            ("grpc.keepalive_timeout_ms", 30_000),
            ("grpc.keepalive_permit_without_calls", 1),
            ("grpc.http2.max_pings_without_data", 0),
        ]

        if use_secure:
            creds = grpc.ssl_channel_credentials()

            channel = grpc.secure_channel(address, creds, options=options)
        else:
            channel = grpc.insecure_channel(address, options=options)

        stub = QueriesStub(channel)
        # The node serves concordium.health.Health on the same channel.
        health = HealthStub(channel)

        console.log(
            f"GRPCClient building channel for {net.value} on {address} "
            f"({'secure' if use_secure else 'insecure'})"
        )

        return channel, stub, health

    def connection_info(self, caller: str, tooter: Tooter, ADMIN_CHAT_ID: int) -> None:
        message = f"<code>{caller}</code> connection status\n<code>mainnet</code> - {self.hosts[NET.MAINNET][self.host_index[NET.MAINNET]]['host']}:{self.hosts[NET.MAINNET][self.host_index[NET.MAINNET]]['port']}\n<code>testnet</code> - {self.hosts[NET.TESTNET][self.host_index[NET.TESTNET]]['host']}:{self.hosts[NET.TESTNET][self.host_index[NET.TESTNET]]['port']}\n<code>devnet</code> - {self.hosts[NET.DEVNET][self.host_index[NET.DEVNET]]['host']}:{self.hosts[NET.DEVNET][self.host_index[NET.DEVNET]]['port']}\n"
        tooter.relay(
            channel=TooterChannel.NOTIFIER,
            title="",
            chat_id=ADMIN_CHAT_ID,
            body=message,
            notifier_type=TooterType.INFO,
        )

    async def aconnection_info(self, caller: str, tooter: Tooter, ADMIN_CHAT_ID: int) -> None:
        message = f"<code>{caller}</code> connection status\n<code>mainnet</code> - {self.hosts[NET.MAINNET][self.host_index[NET.MAINNET]]['host']}:{self.hosts[NET.MAINNET][self.host_index[NET.MAINNET]]['port']}\n<code>testnet</code> - {self.hosts[NET.TESTNET][self.host_index[NET.TESTNET]]['host']}:{self.hosts[NET.TESTNET][self.host_index[NET.TESTNET]]['port']}\n<code>devnet</code> - {self.hosts[NET.DEVNET][self.host_index[NET.DEVNET]]['host']}:{self.hosts[NET.DEVNET][self.host_index[NET.DEVNET]]['port']}\n"
        tooter.relay(
            channel=TooterChannel.NOTIFIER,
            title="",
            chat_id=ADMIN_CHAT_ID,
            body=message,
            notifier_type=TooterType.INFO,
        )
