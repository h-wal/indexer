"""
=============================================================================
 stream_monitor.py — Real-Time WebSocket Monitor for Pool Rebalances
=============================================================================

WHY:    Historical analysis (rebalance_analyzer.py) finds past events, but
        MEV extraction requires REAL-TIME detection. This module subscribes
        to Solana's WebSocket `logsSubscribe` endpoint and triggers on
        rebalance-related log messages the moment they appear on-chain.

WHAT:   Provides `RebalanceStreamMonitor` that:
        - Opens a WebSocket connection to a Solana RPC
        - Subscribes to logs from Kamino, Orca, Raydium, and Meteora programs
        - Pattern-matches log messages against known rebalance instructions
        - Emits events through a callback for downstream processing

HOW:    Uses `websockets` library for the WS connection. The Solana
        `logsSubscribe` RPC method filters logs by program ID. When a
        matching log appears, we parse the transaction signature from
        the notification and fetch the full transaction for analysis.

        For production MEV use, you'd replace this with Yellowstone gRPC
        (Geyser plugin) for sub-100ms latency. The WebSocket approach here
        is ~200-400ms which is suitable for analysis but not competitive
        sniping.

SOURCES:
  - Solana WebSocket API: logsSubscribe
    https://solana.com/docs/rpc/websocket/logssubscribe
  - Yellowstone gRPC for production-grade streaming
    https://docs.shyft.to/solana-yellowstone-grpc/
  - QuickNode guide: monitoring pool transactions via Geyser
    https://www.quicknode.com/guides/solana-development/tooling/geyser/yellowstone-go
=============================================================================
"""

import asyncio
import json
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Coroutine, Dict, List, Optional, Set

try:
    import websockets
    HAS_WEBSOCKETS = True
except ImportError:
    HAS_WEBSOCKETS = False

from config.constants import (
    KAMINO_LIQUIDITY_PROGRAM_ID,
    METEORA_DLMM_PROGRAM_ID,
    ORCA_WHIRLPOOL_PROGRAM_ID,
    RAYDIUM_CLMM_PROGRAM_ID,
    REBALANCE_INSTRUCTION_NAMES,
)

logger = logging.getLogger(__name__)


# =============================================================================
# Type alias for the event callback
# =============================================================================

# Callback receives: (program_id, signature, matched_instructions)
EventCallback = Callable[
    [str, str, List[str]],
    Coroutine[Any, Any, None]
]


# =============================================================================
# Stream Monitor Configuration
# =============================================================================

@dataclass
class StreamConfig:
    """
    Configuration for the WebSocket stream monitor.

    Attributes:
        wss_url:          WebSocket endpoint
        programs_to_watch: Set of program IDs to subscribe to
        commitment:        Log commitment level
        reconnect_delay:   Seconds between reconnect attempts
        max_reconnects:    Maximum consecutive reconnect attempts
    """
    wss_url: str = "wss://api.mainnet-beta.solana.com"
    programs_to_watch: Set[str] = None  # defaults to all known DEX programs
    commitment: str = "confirmed"
    reconnect_delay: float = 2.0
    max_reconnects: int = 50

    def __post_init__(self):
        if self.programs_to_watch is None:
            # Monitor all DEX programs that perform rebalances
            self.programs_to_watch = {
                KAMINO_LIQUIDITY_PROGRAM_ID,
                ORCA_WHIRLPOOL_PROGRAM_ID,
                RAYDIUM_CLMM_PROGRAM_ID,
                METEORA_DLMM_PROGRAM_ID,
            }


# =============================================================================
# Rebalance Stream Monitor
# =============================================================================

class RebalanceStreamMonitor:
    """
    Real-time WebSocket monitor that detects pool rebalance transactions
    as they land on-chain.

    Architecture:
    ┌──────────┐    logsSubscribe    ┌──────────────┐
    │  Solana   │ ──────────────────→│  WS Client   │
    │  Validator│    (per program)   │  (this class) │
    └──────────┘                    └──────┬───────┘
                                           │ parse logs
                                           ▼
                                   ┌───────────────┐
                                   │ Pattern Match  │
                                   │ (instruction   │
                                   │  names in logs)│
                                   └──────┬────────┘
                                          │ emit event
                                          ▼
                                   ┌──────────────┐
                                   │   Callback    │
                                   │  (your code)  │
                                   └──────────────┘

    Usage:
        async def on_rebalance(program_id, signature, instructions):
            print(f"Rebalance detected: {signature}")

        monitor = RebalanceStreamMonitor(StreamConfig())
        await monitor.start(on_rebalance)
    """

    def __init__(self, config: StreamConfig) -> None:
        self._config = config
        self._running = False
        self._subscription_ids: Dict[str, int] = {}  # program_id → sub_id
        # Flatten all instruction names into a lookup set per program
        self._program_instructions: Dict[str, Set[str]] = {
            pid: set(names) for pid, names in REBALANCE_INSTRUCTION_NAMES.items()
            if pid in config.programs_to_watch
        }

    async def start(self, callback: EventCallback) -> None:
        """
        Start the monitor. Runs indefinitely, reconnecting on failure.

        Args:
            callback: Async function called for each detected rebalance.
        """
        if not HAS_WEBSOCKETS:
            raise ImportError(
                "The 'websockets' package is required for streaming. "
                "Install with: pip install websockets"
            )

        self._running = True
        reconnect_count = 0

        while self._running and reconnect_count < self._config.max_reconnects:
            try:
                logger.info(
                    "Connecting to WebSocket: %s", self._config.wss_url
                )
                async with websockets.connect(
                    self._config.wss_url,
                    ping_interval=20,
                    ping_timeout=20,
                    close_timeout=10,
                ) as ws:
                    reconnect_count = 0  # reset on successful connection
                    logger.info("WebSocket connected. Subscribing to programs...")

                    # Subscribe to each program's logs
                    await self._subscribe_all(ws)

                    # Process incoming log notifications
                    await self._listen(ws, callback)

            except (
                websockets.ConnectionClosed,
                websockets.InvalidHandshake,
                ConnectionRefusedError,
                OSError,
            ) as e:
                reconnect_count += 1
                delay = self._config.reconnect_delay * min(reconnect_count, 10)
                logger.warning(
                    "WebSocket disconnected (%s). Reconnect %d/%d in %.1fs",
                    e, reconnect_count, self._config.max_reconnects, delay,
                )
                await asyncio.sleep(delay)

            except asyncio.CancelledError:
                logger.info("Monitor cancelled, shutting down.")
                self._running = False
                break

        if reconnect_count >= self._config.max_reconnects:
            logger.error("Max reconnects reached. Monitor stopped.")

    async def stop(self) -> None:
        """Signal the monitor to stop gracefully."""
        self._running = False

    # ---- Subscription management ----

    async def _subscribe_all(self, ws) -> None:
        """
        Send logsSubscribe for each target program.

        Solana's logsSubscribe accepts a filter that matches transactions
        mentioning a specific program ID. Each subscription returns a
        subscription ID used to identify notifications.
        """
        request_id = 1
        for program_id in self._config.programs_to_watch:
            subscribe_msg = json.dumps({
                "jsonrpc": "2.0",
                "id": request_id,
                "method": "logsSubscribe",
                "params": [
                    {"mentions": [program_id]},
                    {"commitment": self._config.commitment},
                ],
            })
            await ws.send(subscribe_msg)
            # Read the subscription confirmation
            response = await ws.recv()
            try:
                data = json.loads(response)
                if "result" in data:
                    self._subscription_ids[program_id] = data["result"]
                    logger.info(
                        "Subscribed to %s (sub_id=%d)",
                        program_id[:8] + "...", data["result"],
                    )
            except json.JSONDecodeError:
                logger.warning("Invalid subscription response: %s", response[:100])

            request_id += 1

    async def _listen(self, ws, callback: EventCallback) -> None:
        """
        Main event loop: receive log notifications and check for rebalances.
        """
        while self._running:
            try:
                raw_msg = await asyncio.wait_for(ws.recv(), timeout=60)
            except asyncio.TimeoutError:
                # Send a ping to keep connection alive
                continue

            try:
                msg = json.loads(raw_msg)
            except json.JSONDecodeError:
                continue

            # Subscription notifications have "method": "logsNotification"
            if msg.get("method") != "logsNotification":
                continue

            params = msg.get("params", {})
            result = params.get("result", {})
            value = result.get("value", {})

            signature = value.get("signature", "")
            logs = value.get("logs", [])
            err = value.get("err")

            # Skip failed transactions
            if err:
                continue

            # Check if the logs contain rebalance instruction names
            matched = self._match_rebalance_instructions(logs)
            if matched:
                logger.info(
                    "🔄 Rebalance detected! sig=%s instructions=%s",
                    signature[:20] + "...", matched,
                )
                # Determine which program was involved
                program_id = self._identify_program(logs)
                try:
                    await callback(program_id, signature, matched)
                except Exception as e:
                    logger.error("Callback error: %s", e)

    def _match_rebalance_instructions(self, logs: List[str]) -> List[str]:
        """
        Scan Solana program logs for rebalance-related instruction names.

        Anchor programs emit log lines like:
          "Program log: Instruction: ExecutiveWithdraw"
          "Program log: Instruction: Invest"

        We extract the instruction name and check against our known set.
        """
        found: List[str] = []

        # Collect all instruction names mentioned in logs
        all_target_names = set()
        for names in self._program_instructions.values():
            all_target_names |= names

        for log_line in logs:
            # Anchor format: "Program log: Instruction: <Name>"
            if "Instruction:" in log_line:
                parts = log_line.split("Instruction:")
                if len(parts) >= 2:
                    instruction_name = parts[-1].strip()
                    # Normalize: camelCase match (Anchor may capitalize)
                    lower_name = instruction_name[0].lower() + instruction_name[1:]
                    if lower_name in all_target_names or instruction_name in all_target_names:
                        found.append(lower_name)

        # Check for rebalance pattern (need both decrease + increase)
        decrease_ops = {"decreaseLiquidity", "decreaseLiquidityV2",
                        "closePosition", "removeLiquidity",
                        "removeAllLiquidity", "executiveWithdraw"}
        increase_ops = {"increaseLiquidity", "increaseLiquidityV2",
                        "openPosition", "openPositionV2",
                        "openPositionWithMetadata", "addLiquidity",
                        "addLiquidityByWeight", "invest"}

        found_set = set(found)
        has_decrease = bool(found_set & decrease_ops)
        has_increase = bool(found_set & increase_ops)

        # Only return if it's a rebalance pattern
        if has_decrease and has_increase:
            return found
        if "rebalance" in found_set:
            return found

        return []

    def _identify_program(self, logs: List[str]) -> str:
        """Identify which DEX program appears in the logs."""
        for log_line in logs:
            for program_id in self._config.programs_to_watch:
                if program_id in log_line:
                    return program_id
        return "unknown"


# =============================================================================
# Convenience: gRPC Subscription (Yellowstone) — Production Alternative
# =============================================================================

# NOTE: For production MEV systems, Yellowstone gRPC via Geyser plugin
# provides ~10x lower latency than WebSocket logsSubscribe.
#
# The architecture would be:
#   1. Run a Solana validator with the Geyser plugin enabled
#   2. Connect via gRPC to the Yellowstone endpoint
#   3. Subscribe to transactions mentioning specific program IDs
#   4. Parse the binary transaction data directly (no JSON overhead)
#
# Example subscription filter (pseudocode):
#
#   SubscribeRequest {
#       transactions: {
#           "rebalance_monitor": TransactionFilter {
#               account_include: [
#                   KAMINO_LIQUIDITY_PROGRAM_ID,
#                   ORCA_WHIRLPOOL_PROGRAM_ID,
#                   RAYDIUM_CLMM_PROGRAM_ID,
#               ],
#               vote: false,
#               failed: false,
#           }
#       },
#       commitment: CommitmentLevel::Confirmed,
#   }
#
# Providers offering Yellowstone gRPC:
#   - QuickNode (Yellowstone add-on)
#   - Shyft.to (gRPC streaming)
#   - Helius (gRPC access)
#   - Triton (dedicated gRPC infrastructure)
#
# Source: https://docs.shyft.to/solana-yellowstone-grpc/
# Source: https://www.quicknode.com/guides/solana-development/tooling/geyser/yellowstone-go
