"""
=============================================================================
 rebalance_analyzer.py — Pool Rebalance Transaction Detector & Signal Engine
=============================================================================

WHY:    Liquidity pools on Solana (Orca Whirlpool, Raydium CLMM, Meteora DLMM)
        periodically rebalance — either by automated vault managers (Kamino,
        Hawksight) or by individual LPs adjusting their concentrated liquidity
        ranges. These rebalances reveal:
          1. Where liquidity is moving (new tick/price ranges)
          2. The direction of the rebalance (bullish or bearish bias)
          3. The volume of capital being repositioned
          4. Pre/post token ratios (reveals expected price trajectory)
        Extracting these signals gives MEV searchers and traders an information
        edge on upcoming liquidity shifts.

WHAT:   This module provides:
        - `RebalanceDetector`:   Scans transaction history for rebalance patterns
        - `RebalanceEvent`:      Structured dataclass representing a single rebalance
        - `SignalExtractor`:     Derives actionable trading signals from events
        - `PoolStateSnapshot`:   Captures pool state before/after rebalance

HOW:    1. Fetches recent transactions for known pool addresses via Solana RPC
        2. Parses each transaction's instruction set looking for the multi-step
           pattern: decreaseLiquidity → swap → increaseLiquidity (or Kamino's
           executiveWithdraw → invest)
        3. Extracts pre/post balance changes from the transaction metadata to
           determine token movements, new tick ranges, and implied price impact
        4. Aggregates events into a time series and derives signals like
           "liquidity moving up" (LPs expect price to rise)

SOURCES:
  - Kamino rebalance flow: executiveWithdraw + invest
    https://github.com/Kamino-Finance/kliquidity-sdk
  - Orca Whirlpool instruction set: openPosition, closePosition, etc.
    https://github.com/orca-so/whirlpools
  - Raydium CLMM instructions: openPositionV2, decreaseLiquidityV2, etc.
    https://docs.bitquery.io/docs/blockchain/Solana/raydium-clmm-API/
  - Jito Foundation LP guide on rebalancing mechanics
    https://www.jito.network/blog/introduction-to-liquidity-provision/
  - Shyft Raydium CLMM transaction parsing via Yellowstone gRPC
    https://docs.shyft.to/solana-yellowstone-grpc/examples/raydium-clmm/
=============================================================================
"""

import asyncio
import base64
import hashlib
import logging
import math
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple

from config.constants import (
    KAMINO_LIQUIDITY_PROGRAM_ID,
    METEORA_DLMM_PROGRAM_ID,
    ORCA_WHIRLPOOL_PROGRAM_ID,
    RAYDIUM_CLMM_PROGRAM_ID,
    REBALANCE_INSTRUCTION_NAMES,
    TRACKED_POOLS,
    USDC_MINT,
    WSOL_MINT,
    PoolConfig,
)
from src.rpc_client import RPCConfig, SolanaRPCClient

logger = logging.getLogger(__name__)


# -----------------------------------------------------------------------------
# Anchor instruction discriminators (first 8 bytes of sha256("global:<name>"))
# Used when RPC does not return logMessages — we decode instruction data.
# -----------------------------------------------------------------------------
def _anchor_discriminator(snake_name: str) -> bytes:
    preimage = b"global:" + snake_name.encode("utf-8")
    return hashlib.sha256(preimage).digest()[:8]


# (program_id -> {discriminator_bytes: camelCase_method_name})
_ANCHOR_DISCRIMINATOR_MAP: Dict[str, Dict[bytes, str]] = {}
for _pid, _pairs in [
    (ORCA_WHIRLPOOL_PROGRAM_ID, [
        ("open_position", "openPosition"),
        ("open_position_with_metadata", "openPositionWithMetadata"),
        ("close_position", "closePosition"),
        ("increase_liquidity", "increaseLiquidity"),
        ("decrease_liquidity", "decreaseLiquidity"),
        ("swap", "swap"),
    ]),
    (RAYDIUM_CLMM_PROGRAM_ID, [
        ("open_position_v2", "openPositionV2"),
        ("close_position", "closePosition"),
        ("increase_liquidity_v2", "increaseLiquidityV2"),
        ("decrease_liquidity_v2", "decreaseLiquidityV2"),
        ("swap", "swap"),
        ("swap_v2", "swapV2"),
    ]),
    (METEORA_DLMM_PROGRAM_ID, [
        ("add_liquidity", "addLiquidity"),
        ("add_liquidity_by_weight", "addLiquidityByWeight"),
        ("remove_liquidity", "removeLiquidity"),
        ("remove_all_liquidity", "removeAllLiquidity"),
        ("swap", "swap"),
    ]),
    (KAMINO_LIQUIDITY_PROGRAM_ID, [
        ("executive_withdraw", "executiveWithdraw"),
        ("invest", "invest"),
        ("rebalance", "rebalance"),
        ("swap_rewards", "swapRewards"),
    ]),
]:
    _ANCHOR_DISCRIMINATOR_MAP[_pid] = {
        _anchor_discriminator(_snake): _camel for _snake, _camel in _pairs
    }


# =============================================================================
# Enums & Data Structures
# =============================================================================

class RebalanceDirection(Enum):
    """
    Directional bias inferred from how the LP repositioned liquidity.

    RANGE_SHIFT_UP:    New tick range is higher → LP expects price increase
    RANGE_SHIFT_DOWN:  New tick range is lower → LP expects price decrease
    RANGE_WIDENED:     Wider range → LP expects more volatility / hedging
    RANGE_NARROWED:    Tighter range → LP expects price stability / mean reversion
    UNKNOWN:           Could not determine direction
    """
    RANGE_SHIFT_UP = "range_shift_up"
    RANGE_SHIFT_DOWN = "range_shift_down"
    RANGE_WIDENED = "range_widened"
    RANGE_NARROWED = "range_narrowed"
    UNKNOWN = "unknown"


@dataclass
class PoolStateSnapshot:
    """
    Pre- or post-rebalance snapshot of a pool's relevant state.

    These values come from parsing SPL Token balance changes in the
    transaction metadata (preTokenBalances / postTokenBalances).
    """
    token_a_amount: float = 0.0       # e.g., SOL held by pool vault
    token_b_amount: float = 0.0       # e.g., USDC held by pool vault
    tick_lower: Optional[int] = None  # lower bound of CLMM position
    tick_upper: Optional[int] = None  # upper bound of CLMM position
    liquidity: Optional[int] = None   # raw liquidity units
    sqrt_price: Optional[float] = None  # sqrt(price) * 2^64 from pool state
    timestamp: Optional[datetime] = None


@dataclass
class RebalanceEvent:
    """
    A single detected rebalance transaction with extracted metadata.

    This is the primary output of the detection pipeline — each event
    represents one complete rebalance operation (which may span multiple
    instructions within a single Solana transaction).
    """
    signature: str                           # tx signature (base58)
    slot: int                                # Solana slot number
    block_time: Optional[datetime] = None    # wall-clock time (UTC)
    pool_address: str = ""                   # pool being rebalanced
    dex: str = ""                            # e.g., "Orca Whirlpool"
    rebalancer_address: str = ""             # wallet initiating rebalance
    program_id: str = ""                     # DEX program ID

    # Position changes
    old_tick_lower: Optional[int] = None
    old_tick_upper: Optional[int] = None
    new_tick_lower: Optional[int] = None
    new_tick_upper: Optional[int] = None

    # Token balance deltas (positive = tokens added to pool)
    token_a_delta: float = 0.0
    token_b_delta: float = 0.0

    # Pre and post snapshots
    pre_state: Optional[PoolStateSnapshot] = None
    post_state: Optional[PoolStateSnapshot] = None

    # Derived fields
    direction: RebalanceDirection = RebalanceDirection.UNKNOWN
    implied_price_midpoint: Optional[float] = None  # mid of new range
    swap_amount: float = 0.0                         # intermediate swap size
    instructions_found: List[str] = field(default_factory=list)

    # Raw transaction fee (lamports)
    fee_lamports: int = 0
    is_kamino_vault: bool = False  # True if Kamino automated the rebalance


@dataclass
class RebalanceSignal:
    """
    Actionable trading signal derived from one or more RebalanceEvents.

    This is what downstream systems consume — a directional bias, confidence
    score, and recommended action window.
    """
    timestamp: datetime
    pool_address: str
    dex: str
    direction: RebalanceDirection
    confidence: float           # 0.0 to 1.0
    tick_shift: int             # signed: positive = upward shift
    liquidity_magnitude: float  # how much capital moved
    rebalancer: str             # who did it (Kamino vault vs individual)
    summary: str                # human-readable description


# =============================================================================
# Rebalance Detector — scans transactions for rebalance patterns
# =============================================================================

class RebalanceDetector:
    """
    Detects pool rebalance transactions by scanning on-chain history.

    Detection Strategy:
    A rebalance transaction is identified by the CO-OCCURRENCE of specific
    instruction patterns within a single transaction:

    Pattern A — Kamino Automated Vault:
      Transaction contains Kamino program instructions "executiveWithdraw"
      AND "invest" (possibly with intermediate swaps).

    Pattern B — Direct LP Rebalance (Orca/Raydium/Meteora):
      Transaction contains BOTH a liquidity decrease AND increase on the
      same pool, indicating position closure + reopening at new range.

    Pattern C — Aggregator-Mediated Rebalance:
      Transaction involves Jupiter or another aggregator performing a swap
      between the pool tokens, sandwiched between position management calls.
    """

    def __init__(self, rpc_client: SolanaRPCClient) -> None:
        self._rpc = rpc_client
        # Build a reverse lookup: program_id → set of rebalance instruction names
        self._instruction_lookup: Dict[str, set] = {
            pid: set(names) for pid, names in REBALANCE_INSTRUCTION_NAMES.items()
        }

    async def scan_pool_history(
        self,
        pool: PoolConfig,
        *,
        max_transactions: int = 200,
        max_age_hours: int = 24,
    ) -> List[RebalanceEvent]:
        """
        Scan a pool's recent transaction history for rebalance events.

        Args:
            pool:              Pool configuration to scan
            max_transactions:  Maximum number of transactions to inspect
            max_age_hours:     Only consider transactions within this time window

        Returns:
            List of detected RebalanceEvents, newest first.
        """
        logger.info(
            "Scanning %s (%s) — last %d txns, %dh window",
            pool.label, pool.address, max_transactions, max_age_hours,
        )

        # Step 1: Fetch transaction signatures (paginate: RPC returns max 1000 per call)
        signatures: List[Dict[str, Any]] = []
        before: Optional[str] = None
        while len(signatures) < max_transactions:
            chunk = await self._rpc.get_signatures_for_address(
                pool.address,
                limit=min(1000, max_transactions - len(signatures)),
                before=before,
            )
            if not chunk:
                break
            signatures.extend(chunk)
            if len(chunk) < 1000:
                break
            last = chunk[-1]
            before = last.get("signature") if isinstance(last, dict) else last
            if before and len(signatures) >= max_transactions:
                signatures = signatures[:max_transactions]
                break
            if len(chunk) < 1000:
                break

        signatures = signatures[:max_transactions]

        if not signatures:
            logger.warning("No transactions found for pool %s", pool.address)
            return []

        logger.info("Retrieved %d signatures for %s", len(signatures), pool.label)

        # Step 2: Filter by age (only use dict-like items; skip wrong RPC format)
        cutoff_ts = datetime.now(timezone.utc).timestamp() - (max_age_hours * 3600)
        recent_sigs = []
        for s in signatures:
            if not isinstance(s, dict) or not s.get("signature"):
                continue
            bt = s.get("blockTime")
            if bt is None:
                continue
            # Some RPCs return blockTime in milliseconds
            if isinstance(bt, (int, float)) and bt > 1e12:
                bt = bt / 1000.0
            try:
                ts = float(bt)
            except (TypeError, ValueError):
                continue
            if ts >= cutoff_ts:
                recent_sigs.append(s)
        if not recent_sigs and signatures and not isinstance(signatures[0], dict):
            logger.warning(
                "RPC returned non-dict signatures. Use standard Solana JSON-RPC URL "
                "(e.g. https://mainnet.helius-rpc.com/?api-key=...) not the Enhanced API."
            )
        logger.info(
            "After age filter: %d/%d signatures within %dh",
            len(recent_sigs), len(signatures), max_age_hours,
        )

        # Step 3: Fetch and parse each transaction (concurrent but bounded)
        events: List[RebalanceEvent] = []
        tasks = [
            self._analyze_transaction(sig["signature"], pool)
            for sig in recent_sigs
            if isinstance(sig, dict) and sig.get("err") is None and sig.get("signature")
        ]

        results = await asyncio.gather(*tasks, return_exceptions=True)
        for result in results:
            if isinstance(result, RebalanceEvent):
                events.append(result)
            elif isinstance(result, Exception):
                logger.debug("Transaction analysis error: %s", result)

        logger.info(
            "Detected %d rebalance events in %s", len(events), pool.label
        )
        return sorted(events, key=lambda e: e.slot, reverse=True)

    async def _analyze_transaction(
        self,
        signature: str,
        pool: PoolConfig,
    ) -> Optional[RebalanceEvent]:
        """
        Fetch and analyze a single transaction for rebalance patterns.

        Returns a RebalanceEvent if the transaction matches a rebalance
        pattern, or None if it's a regular trade/deposit/withdrawal.
        """
        tx = await self._rpc.get_transaction(signature)
        if not tx:
            return None
        # Normalize: some RPCs return a list of one transaction
        if isinstance(tx, list) and len(tx) == 1:
            tx = tx[0]
        if not isinstance(tx, dict):
            return None

        meta = tx.get("meta", {})
        if not isinstance(meta, dict):
            meta = {}
        if meta.get("err"):
            return None  # failed transaction

        message = tx.get("transaction", {}) if isinstance(tx.get("transaction"), dict) else {}
        message = message.get("message", {}) if isinstance(message, dict) else {}
        if not isinstance(message, dict):
            message = {}
        instructions = message.get("instructions", []) if isinstance(message.get("instructions"), list) else []
        raw_inner = meta.get("innerInstructions", [])
        inner_instructions = raw_inner if isinstance(raw_inner, list) else []

        # Extract instruction method names from parsed data AND from log messages.
        # Standard RPC does not decode Orca/Raydium/Meteora instructions, so parsed.type
        # is often missing. We use: (1) meta.logMessages / meta.logs, (2) Anchor
        # instruction discriminators from raw instruction data when logs are absent.
        found_methods = self._extract_instruction_methods(
            instructions, inner_instructions, pool.program_id
        )
        log_messages = meta.get("logMessages") or meta.get("logs")
        if isinstance(log_messages, list):
            found_methods |= self._extract_instruction_methods_from_logs(log_messages)
        found_methods |= self._extract_instruction_methods_from_data(
            instructions, inner_instructions, pool.program_id
        )

        # Check if this transaction matches a rebalance pattern
        if not self._is_rebalance_pattern(found_methods, pool.program_id):
            if found_methods:
                logger.debug(
                    "Tx %s: methods %s (no rebalance pattern: need both decrease+increase)",
                    signature[:16] + "...", list(found_methods),
                )
            else:
                logger.debug(
                    "Tx %s: no rebalance-related methods from parsed/logs/data",
                    signature[:16] + "...",
                )
            return None

        # Extract balance changes from token balance diffs
        token_deltas = self._compute_token_deltas(meta, pool)

        # Build the rebalance event
        block_time = tx.get("blockTime")
        event = RebalanceEvent(
            signature=signature,
            slot=tx.get("slot", 0),
            block_time=(
                datetime.fromtimestamp(block_time, tz=timezone.utc)
                if block_time else None
            ),
            pool_address=pool.address,
            dex=pool.dex,
            program_id=pool.program_id,
            token_a_delta=token_deltas.get("token_a_delta", 0.0),
            token_b_delta=token_deltas.get("token_b_delta", 0.0),
            instructions_found=list(found_methods),
            fee_lamports=meta.get("fee", 0),
            is_kamino_vault=self._is_kamino_rebalance(instructions),
            rebalancer_address=self._extract_signer(message),
        )

        # Infer direction from token balance changes
        event.direction = self._infer_direction(event)

        # Try to extract tick ranges from instruction arguments
        ticks = self._extract_tick_ranges(instructions, inner_instructions)
        if ticks:
            event.old_tick_lower = ticks.get("old_lower")
            event.old_tick_upper = ticks.get("old_upper")
            event.new_tick_lower = ticks.get("new_lower")
            event.new_tick_upper = ticks.get("new_upper")

            # Compute implied price midpoint from new tick range
            if event.new_tick_lower is not None and event.new_tick_upper is not None:
                event.implied_price_midpoint = self._tick_to_price(
                    (event.new_tick_lower + event.new_tick_upper) // 2
                )

        return event

    # ---- Instruction parsing helpers ----

    def _extract_instruction_methods(
        self,
        outer_ixs: List[Dict],
        inner_ixs: List[Dict],
        target_program: str,
    ) -> set:
        """
        Extract all instruction method names matching our target program
        from both outer and inner (CPI) instructions.

        For Anchor programs, the method name appears in the parsed instruction
        data or can be inferred from the first 8 bytes of the instruction data.
        For unparsed instructions, we check the program log messages.
        """
        methods: set = set()

        # Check outer instructions
        for ix in outer_ixs:
            if not isinstance(ix, dict):
                continue
            program_id = ix.get("programId", "")
            if program_id == target_program:
                # Parsed instruction — method name is in "parsed.type"
                parsed = ix.get("parsed", {})
                if isinstance(parsed, dict):
                    method = parsed.get("type", "")
                    if method:
                        methods.add(method)

            # Also check for Kamino program specifically
            if program_id == KAMINO_LIQUIDITY_PROGRAM_ID:
                parsed = ix.get("parsed", {})
                if isinstance(parsed, dict):
                    methods.add(parsed.get("type", ""))

        # Check inner instructions (CPI calls from composite transactions)
        # Standard RPC: list of { "instructions": [...] }; some RPCs: list of instruction lists
        for inner_group in inner_ixs:
            if isinstance(inner_group, dict):
                ixs = inner_group.get("instructions", [])
            elif isinstance(inner_group, list):
                ixs = inner_group
            else:
                ixs = []
            for ix in ixs:
                if not isinstance(ix, dict):
                    continue
                program_id = ix.get("programId", "")
                if program_id in self._instruction_lookup:
                    parsed = ix.get("parsed", {})
                    if isinstance(parsed, dict):
                        method = parsed.get("type", "")
                        if method:
                            methods.add(method)

        return methods

    def _extract_instruction_methods_from_logs(self, log_messages: List[str]) -> set:
        """
        Extract rebalance-related instruction names from transaction log messages.

        Standard RPC does not decode Orca/Raydium/Meteora instructions, so we
        fall back to parsing Anchor-style logs: "Program log: Instruction: <Name>".
        We normalize to camelCase and match our known set. Aggregators (e.g. Jupiter)
        may log wrapped names like "SwapOrcaWhirlpool"; we map those to canonical
        names (e.g. "swap") by prefix match.
        """
        all_known = set()
        for names in self._instruction_lookup.values():
            all_known |= names

        # Longest first so "decreaseLiquidityV2" matches before "decreaseLiquidity"
        canonical_order = sorted(all_known, key=len, reverse=True)

        found: set = set()
        for line in log_messages:
            if not isinstance(line, str) or "Instruction:" not in line:
                continue
            parts = line.split("Instruction:")
            if len(parts) < 2:
                continue
            raw_name = parts[-1].strip()
            if not raw_name:
                continue
            # Normalize: remove spaces (e.g. "Decrease Liquidity" -> "DecreaseLiquidity")
            raw_name = raw_name.replace(" ", "")
            # Normalize to camelCase (Anchor often uses PascalCase)
            camel = raw_name[0].lower() + raw_name[1:] if raw_name else ""
            if camel in all_known:
                found.add(camel)
            elif raw_name in all_known:
                found.add(raw_name)
            else:
                # Aggregator-wrapped names e.g. SwapOrcaWhirlpool -> swap
                for canonical in canonical_order:
                    if camel.startswith(canonical):
                        found.add(canonical)
                        break
        return found

    def _extract_instruction_methods_from_data(
        self,
        outer_ixs: List[Dict],
        inner_ixs: List[Dict],
        target_program: str,
    ) -> set:
        """
        Extract instruction method names from raw instruction data using
        Anchor 8-byte discriminators. Used when RPC does not return
        logMessages (e.g. some providers omit logs).
        """
        methods: set = set()
        all_programs = set(_ANCHOR_DISCRIMINATOR_MAP.keys()) | {target_program}

        def decode_data(data_field: Any) -> Optional[bytes]:
            if not data_field or not isinstance(data_field, str):
                return None
            # Solana RPC typically returns instruction data as base58; some use base64
            try:
                import base58
                return base58.b58decode(data_field)
            except Exception:
                pass
            try:
                return base64.b64decode(data_field)
            except Exception:
                pass
            return None

        def process_ix(ix: Dict) -> None:
            program_id = ix.get("programId", "")
            if program_id not in all_programs:
                return
            disc_map = _ANCHOR_DISCRIMINATOR_MAP.get(program_id, {})
            if not disc_map:
                return
            raw = decode_data(ix.get("data"))
            if not raw or len(raw) < 8:
                return
            disc = bytes(raw[:8])
            if disc in disc_map:
                methods.add(disc_map[disc])

        for ix in outer_ixs:
            if isinstance(ix, dict):
                process_ix(ix)
        for inner_group in inner_ixs:
            ixs = inner_group.get("instructions", []) if isinstance(inner_group, dict) else (inner_group if isinstance(inner_group, list) else [])
            for ix in ixs:
                if isinstance(ix, dict):
                    process_ix(ix)
        return methods

    def _is_rebalance_pattern(self, found_methods: set, program_id: str) -> bool:
        """
        Determine if the discovered instruction methods constitute a
        rebalance pattern.

        A rebalance requires BOTH a position decrease (or close) AND a
        position increase (or open) — representing the old position being
        replaced with a new one.
        """
        known = self._instruction_lookup.get(program_id, set())
        matched = found_methods & known

        # Pattern: Kamino vault rebalance
        if KAMINO_LIQUIDITY_PROGRAM_ID in self._instruction_lookup:
            kamino_rebalance = found_methods & self._instruction_lookup[
                KAMINO_LIQUIDITY_PROGRAM_ID
            ]
            if {"executiveWithdraw", "invest"} <= kamino_rebalance:
                return True
            if "rebalance" in kamino_rebalance:
                return True

        # Pattern: Direct LP rebalance — decrease + increase in same tx
        decrease_ops = {"decreaseLiquidity", "decreaseLiquidityV2",
                        "closePosition", "removeLiquidity", "removeAllLiquidity"}
        increase_ops = {"increaseLiquidity", "increaseLiquidityV2",
                        "openPosition", "openPositionV2", "openPositionWithMetadata",
                        "addLiquidity", "addLiquidityByWeight"}

        has_decrease = bool(matched & decrease_ops)
        has_increase = bool(matched & increase_ops)

        # Both decrease AND increase in one tx = rebalance
        if has_decrease and has_increase:
            return True

        return False

    def _is_kamino_rebalance(self, instructions: List[Dict]) -> bool:
        """Check if any instruction in the transaction targets Kamino Liquidity."""
        return any(
            ix.get("programId") == KAMINO_LIQUIDITY_PROGRAM_ID
            for ix in instructions
        )

    def _extract_signer(self, message: Dict) -> str:
        """
        Extract the transaction signer (fee payer) from the message.

        The first account in accountKeys that is a signer is the fee payer.
        """
        account_keys = message.get("accountKeys", []) if isinstance(message, dict) else []
        for key_info in account_keys:
            if not isinstance(key_info, (dict, str)):
                continue
            if isinstance(key_info, dict):
                if key_info.get("signer"):
                    return key_info.get("pubkey", "")
            elif isinstance(key_info, str):
                return key_info  # first key is always the fee payer
        return ""

    # ---- Balance change extraction ----

    def _compute_token_deltas(
        self,
        meta: Dict[str, Any],
        pool: PoolConfig,
    ) -> Dict[str, float]:
        """
        Compute token balance changes from pre/postTokenBalances.

        Solana RPC provides these as part of the transaction metadata,
        giving us exact before/after balances for every token account
        touched by the transaction. We match accounts by their mint
        to identify token A (SOL) vs token B (USDC) movements.
        """
        pre_balances = meta.get("preTokenBalances", [])
        post_balances = meta.get("postTokenBalances", [])

        # Build lookup: (accountIndex, mint) → balance
        def _balance_map(balances: List[Dict]) -> Dict[Tuple[int, str], float]:
            result = {}
            for b in balances:
                if not isinstance(b, dict):
                    continue
                mint = b.get("mint", "")
                idx = b.get("accountIndex", -1)
                ui = b.get("uiTokenAmount")
                amount_str = "0"
                if isinstance(ui, dict):
                    amount_str = ui.get("uiAmountString", "0") or "0"
                try:
                    result[(idx, mint)] = float(amount_str)
                except (ValueError, TypeError):
                    result[(idx, mint)] = 0.0
            return result

        pre_map = _balance_map(pre_balances)
        post_map = _balance_map(post_balances)

        # All unique (accountIndex, mint) pairs from both pre and post
        all_keys = set(pre_map.keys()) | set(post_map.keys())

        token_a_delta = 0.0
        token_b_delta = 0.0

        for key in all_keys:
            idx, mint = key
            pre_val = pre_map.get(key, 0.0)
            post_val = post_map.get(key, 0.0)
            delta = post_val - pre_val

            if mint == pool.token_a_mint:
                token_a_delta += delta
            elif mint == pool.token_b_mint:
                token_b_delta += delta

        return {
            "token_a_delta": token_a_delta,
            "token_b_delta": token_b_delta,
        }

    # ---- Tick range extraction ----

    def _extract_tick_ranges(
        self,
        outer_ixs: List[Dict],
        inner_ixs: List[Dict],
    ) -> Optional[Dict[str, int]]:
        """
        Attempt to extract old and new tick ranges from instruction arguments.

        Anchor programs serialize tick bounds as i32 arguments named
        "tickLowerIndex" and "tickUpperIndex". We look for these in
        parsed instruction data.

        Returns:
            Dict with old_lower, old_upper, new_lower, new_upper or None.
        """
        # This is a best-effort extraction — Solana's parsed format doesn't
        # always decode Anchor instruction args. In production, you'd use
        # an IDL-aware parser like @shyft-to/solana-transaction-parser.
        ticks = {}

        # Scan all instructions for tick arguments
        all_ixs = list(outer_ixs)
        for group in inner_ixs:
            if isinstance(group, dict):
                all_ixs.extend(group.get("instructions", []))
            elif isinstance(group, list):
                all_ixs.extend(group)

        seen_ranges: List[Tuple[int, int]] = []
        for ix in all_ixs:
            if not isinstance(ix, dict):
                continue
            parsed = ix.get("parsed", {})
            if isinstance(parsed, dict):
                info = parsed.get("info", {})
                lower = info.get("tickLowerIndex")
                upper = info.get("tickUpperIndex")
                if lower is not None and upper is not None:
                    seen_ranges.append((int(lower), int(upper)))

        # If we found exactly 2 ranges → old and new position
        if len(seen_ranges) >= 2:
            ticks["old_lower"] = seen_ranges[0][0]
            ticks["old_upper"] = seen_ranges[0][1]
            ticks["new_lower"] = seen_ranges[-1][0]
            ticks["new_upper"] = seen_ranges[-1][1]
            return ticks

        return None

    # ---- Direction inference ----

    def _infer_direction(self, event: RebalanceEvent) -> RebalanceDirection:
        """
        Infer the directional bias of a rebalance from token balance changes.

        Intuition:
          - If the pool gained more token A (SOL) and lost token B (USDC),
            the LP is positioning for SOL appreciation → RANGE_SHIFT_UP
          - If the pool gained more token B and lost token A,
            the LP expects SOL depreciation → RANGE_SHIFT_DOWN
          - If tick range data is available, use the actual range shift.
        """
        # If we have tick data, use it directly
        if (event.old_tick_lower is not None and event.new_tick_lower is not None
                and event.old_tick_upper is not None and event.new_tick_upper is not None):
            old_mid = (event.old_tick_lower + event.old_tick_upper) / 2
            new_mid = (event.new_tick_lower + event.new_tick_upper) / 2
            old_width = event.old_tick_upper - event.old_tick_lower
            new_width = event.new_tick_upper - event.new_tick_lower

            shift = new_mid - old_mid
            width_change = new_width - old_width

            # Significant midpoint shift
            if abs(shift) > abs(width_change) * 0.5:
                return (
                    RebalanceDirection.RANGE_SHIFT_UP if shift > 0
                    else RebalanceDirection.RANGE_SHIFT_DOWN
                )
            # Significant width change
            if abs(width_change) > old_width * 0.2:
                return (
                    RebalanceDirection.RANGE_WIDENED if width_change > 0
                    else RebalanceDirection.RANGE_NARROWED
                )

        # Fallback: infer from token deltas
        # If SOL increased in pool → LP sold USDC to get more SOL → bullish
        if abs(event.token_a_delta) > 0.01 or abs(event.token_b_delta) > 0.01:
            if event.token_a_delta > 0 and event.token_b_delta < 0:
                return RebalanceDirection.RANGE_SHIFT_UP
            elif event.token_a_delta < 0 and event.token_b_delta > 0:
                return RebalanceDirection.RANGE_SHIFT_DOWN
            # Single-sided move: infer from whichever delta is significant
            # (e.g. only token A changed — common when the other side is zero or rounding)
            if abs(event.token_a_delta) > 0.01 and abs(event.token_b_delta) <= 0.01:
                return (
                    RebalanceDirection.RANGE_SHIFT_UP if event.token_a_delta > 0
                    else RebalanceDirection.RANGE_SHIFT_DOWN
                )
            if abs(event.token_b_delta) > 0.01 and abs(event.token_a_delta) <= 0.01:
                # More token B (e.g. USDC) in pool → bearish; less → bullish
                return (
                    RebalanceDirection.RANGE_SHIFT_DOWN if event.token_b_delta > 0
                    else RebalanceDirection.RANGE_SHIFT_UP
                )

        return RebalanceDirection.UNKNOWN

    # ---- Tick ↔ Price conversion ----

    @staticmethod
    def _tick_to_price(tick: int, decimals_a: int = 9, decimals_b: int = 6) -> float:
        """
        Convert a CLMM tick index to a human-readable price.

        Formula: price = 1.0001^tick * 10^(decimals_a - decimals_b)

        For SOL/USDC: decimals_a=9 (SOL), decimals_b=6 (USDC)
        So price = 1.0001^tick * 10^3 = price in USDC per SOL

        Source: Uniswap v3 math, adopted by Orca & Raydium CLMM
        """
        try:
            raw_price = 1.0001 ** tick
            adjusted = raw_price * (10 ** (decimals_a - decimals_b))
            return adjusted
        except (OverflowError, ValueError):
            return 0.0


# =============================================================================
# Signal Extractor — derives actionable signals from rebalance events
# =============================================================================

class SignalExtractor:
    """
    Transforms raw RebalanceEvents into actionable RebalanceSignals.

    The core thesis: when large, sophisticated LPs (especially automated
    vaults like Kamino) rebalance their positions, it reveals their
    short-term price expectation. By tracking WHERE liquidity moves,
    we can anticipate price direction.
    """

    def extract_signals(
        self,
        events: List[RebalanceEvent],
    ) -> List[RebalanceSignal]:
        """
        Process a batch of rebalance events and generate trading signals.
        """
        signals: List[RebalanceSignal] = []

        for event in events:
            if event.direction == RebalanceDirection.UNKNOWN:
                continue  # not enough info to generate a signal

            confidence = self._compute_confidence(event)

            tick_shift = 0
            if event.old_tick_lower is not None and event.new_tick_lower is not None:
                old_mid = (event.old_tick_lower + event.old_tick_upper) // 2
                new_mid = (event.new_tick_lower + event.new_tick_upper) // 2
                tick_shift = new_mid - old_mid

            magnitude = abs(event.token_a_delta) + abs(event.token_b_delta)

            summary = self._build_summary(event, tick_shift, magnitude)

            signals.append(RebalanceSignal(
                timestamp=event.block_time or datetime.now(timezone.utc),
                pool_address=event.pool_address,
                dex=event.dex,
                direction=event.direction,
                confidence=confidence,
                tick_shift=tick_shift,
                liquidity_magnitude=magnitude,
                rebalancer=event.rebalancer_address,
                summary=summary,
            ))

        return sorted(signals, key=lambda s: s.confidence, reverse=True)

    def _compute_confidence(self, event: RebalanceEvent) -> float:
        """
        Score confidence from 0.0–1.0 based on:
          - Kamino vault rebalances are higher confidence (institutional)
          - Larger token movements → stronger signal
          - Clear directional shift → higher score
          - Both tick AND balance data available → maximum confidence
        """
        score = 0.3  # base

        # Kamino vaults are operated by quantitative models
        if event.is_kamino_vault:
            score += 0.2

        # Tick range data available → much more precise signal
        if event.new_tick_lower is not None:
            score += 0.2

        # Large capital movement (>100 SOL or >10K USDC equivalent)
        if abs(event.token_a_delta) > 100 or abs(event.token_b_delta) > 10_000:
            score += 0.2

        # Clear direction (not UNKNOWN)
        if event.direction != RebalanceDirection.UNKNOWN:
            score += 0.1

        return min(score, 1.0)

    def _build_summary(
        self,
        event: RebalanceEvent,
        tick_shift: int,
        magnitude: float,
    ) -> str:
        """Generate human-readable signal summary."""
        direction_label = {
            RebalanceDirection.RANGE_SHIFT_UP: "BULLISH — liquidity shifted UP",
            RebalanceDirection.RANGE_SHIFT_DOWN: "BEARISH — liquidity shifted DOWN",
            RebalanceDirection.RANGE_WIDENED: "VOLATILITY — range widened",
            RebalanceDirection.RANGE_NARROWED: "STABILITY — range narrowed",
            RebalanceDirection.UNKNOWN: "NEUTRAL",
        }[event.direction]

        vault_label = "Kamino Vault" if event.is_kamino_vault else "Direct LP"
        price_info = ""
        if event.implied_price_midpoint:
            price_info = f" | Implied mid: ${event.implied_price_midpoint:,.2f}"

        return (
            f"[{event.dex}] {direction_label} | {vault_label} "
            f"| Δtick={tick_shift:+d} | Magnitude={magnitude:,.2f}"
            f"{price_info}"
        )


# =============================================================================
# Main orchestrator — ties detection and signal extraction together
# =============================================================================

async def run_analysis(
    rpc_url: str = "https://api.mainnet-beta.solana.com",
    max_transactions: int = 200,
    max_age_hours: int = 24,
    pools: Optional[List[PoolConfig]] = None,
    rpc_concurrency: Optional[int] = None,
    rpc_delay: float = 0.0,
) -> Dict[str, Any]:
    """
    Full analysis pipeline: scan pools → detect rebalances → extract signals.

    Args:
        rpc_url:           Solana RPC endpoint
        max_transactions:  Per-pool transaction scan depth
        max_age_hours:     Time window for analysis
        pools:             Pool configs to scan (defaults to TRACKED_POOLS)
        rpc_concurrency:   Max concurrent RPC requests (default 2; use 1 for strict RPCs)
        rpc_delay:         Min seconds between RPC requests (e.g. 2.0 for Tatum)

    Returns:
        Dict containing:
          - "events":  List[RebalanceEvent]
          - "signals": List[RebalanceSignal]
          - "summary": Dict of aggregate statistics
    """
    config = RPCConfig(
        rpc_url=rpc_url,
        max_concurrent=rpc_concurrency if rpc_concurrency is not None else 2,
        min_request_interval=rpc_delay,
    )
    target_pools = pools or TRACKED_POOLS

    all_events: List[RebalanceEvent] = []
    all_signals: List[RebalanceSignal] = []

    async with SolanaRPCClient(config) as client:
        detector = RebalanceDetector(client)
        extractor = SignalExtractor()

        for pool in target_pools:
            try:
                events = await detector.scan_pool_history(
                    pool,
                    max_transactions=max_transactions,
                    max_age_hours=max_age_hours,
                )
                signals = extractor.extract_signals(events)

                all_events.extend(events)
                all_signals.extend(signals)

                logger.info(
                    "Pool %s: %d events -> %d signals",
                    pool.label, len(events), len(signals),
                )
            except Exception as e:
                logger.error("Error scanning pool %s: %s", pool.label, e)

    # Aggregate summary
    summary = {
        "total_events": len(all_events),
        "total_signals": len(all_signals),
        "pools_scanned": len(target_pools),
        "direction_breakdown": {},
        "kamino_vault_count": sum(1 for e in all_events if e.is_kamino_vault),
        "avg_confidence": (
            sum(s.confidence for s in all_signals) / len(all_signals)
            if all_signals else 0.0
        ),
    }

    # Count events per direction
    for d in RebalanceDirection:
        summary["direction_breakdown"][d.value] = sum(
            1 for e in all_events if e.direction == d
        )

    return {
        "events": all_events,
        "signals": all_signals,
        "summary": summary,
    }
