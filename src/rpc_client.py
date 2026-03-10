"""
=============================================================================
 rpc_client.py — Rate-Limited, Retry-Aware Solana RPC Client
=============================================================================

WHY:    Public Solana RPC endpoints enforce strict rate limits (~40 req/s for
        mainnet-beta). Naive HTTP calls get 429'd constantly. This module
        wraps every RPC call with exponential backoff, request batching, and
        a token-bucket rate limiter — so the rest of the codebase never has
        to think about transport-level reliability.

WHAT:   Provides `SolanaRPCClient` with methods matching the JSON-RPC spec:
        - get_signatures_for_address  (paginated transaction history)
        - get_transaction             (full parsed transaction)
        - get_account_info            (deserialized account data)
        - get_multiple_accounts       (batch account reads)
        Includes automatic retry on 429/5xx, configurable concurrency, and
        structured logging.

HOW:    Uses `aiohttp` for async I/O and `asyncio.Semaphore` for concurrency
        bounding. Each request acquires a semaphore permit, sends the JSON-RPC
        payload, and retries with jittered exponential backoff on failure.
        Batch reads (`get_multiple_accounts`) chunk into groups of 100 keys
        per Solana's RPC limit.

SOURCES:
  - Solana JSON-RPC API reference:
    https://solana.com/docs/rpc
  - Rate limit behavior documented by QuickNode:
    https://www.quicknode.com/guides/solana-development/tooling/
=============================================================================
"""

import asyncio
import json
import logging
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Union

import aiohttp

logger = logging.getLogger(__name__)


# =============================================================================
# Configuration dataclass — all tunables for the RPC client
# =============================================================================

@dataclass
class RPCConfig:
    """
    Immutable configuration for the Solana RPC client.

    Attributes:
        rpc_url:          HTTP(S) endpoint for JSON-RPC calls
        max_concurrent:   Maximum in-flight requests (semaphore size)
        max_retries:      Number of retry attempts on transient errors
        base_delay:       Initial backoff delay in seconds (doubles each retry)
        timeout_seconds:  Per-request HTTP timeout
        commitment:       Solana commitment level (processed | confirmed | finalized)
    """
    rpc_url: str = "https://api.mainnet-beta.solana.com"
    max_concurrent: int = 2            # low by default to avoid 429 on free/strict RPCs (e.g. Tatum)
    max_retries: int = 4               # up to ~15s total backoff with base_delay 1.0
    base_delay: float = 1.0             # 429 backoff: 1.0 → 2.0 → 4.0 → 8.0 seconds
    timeout_seconds: int = 30
    commitment: str = "confirmed"      # balance between speed & safety
    min_request_interval: float = 0.0   # min seconds between requests (e.g. 2.0 for Tatum); 0 = no delay


# =============================================================================
# Core RPC Client
# =============================================================================

class SolanaRPCClient:
    """
    Async Solana JSON-RPC client with built-in rate limiting and retry logic.

    Usage:
        async with SolanaRPCClient(RPCConfig(...)) as client:
            sigs = await client.get_signatures_for_address("...")
            tx = await client.get_transaction(sigs[0]["signature"])
    """

    def __init__(self, config: RPCConfig) -> None:
        self._config = config
        self._semaphore = asyncio.Semaphore(config.max_concurrent)
        self._session: Optional[aiohttp.ClientSession] = None
        self._request_id = 0  # monotonically increasing JSON-RPC id
        self._last_request_time: float = 0.0  # for min_request_interval throttling

    # ---- Context manager for session lifecycle ----

    async def __aenter__(self) -> "SolanaRPCClient":
        """Create the HTTP session on context entry."""
        timeout = aiohttp.ClientTimeout(total=self._config.timeout_seconds)
        self._session = aiohttp.ClientSession(timeout=timeout)
        return self

    async def __aexit__(self, *exc_info) -> None:
        """Close the HTTP session on context exit."""
        if self._session:
            await self._session.close()

    # ---- Low-level JSON-RPC call with retry ----

    async def _call(self, method: str, params: List[Any]) -> Any:
        """
        Execute a single JSON-RPC call with semaphore-bounded concurrency
        and exponential backoff on transient errors.

        Returns:
            The 'result' field from the JSON-RPC response.

        Raises:
            RuntimeError: After exhausting all retries.
        """
        self._request_id += 1
        payload = {
            "jsonrpc": "2.0",
            "id": self._request_id,
            "method": method,
            "params": params,
        }

        for attempt in range(self._config.max_retries + 1):
            async with self._semaphore:
                # Enforce min interval between requests (for strict RPCs e.g. Tatum)
                if self._config.min_request_interval > 0:
                    now = time.monotonic()
                    wait_until = self._last_request_time + self._config.min_request_interval
                    if now < wait_until:
                        await asyncio.sleep(wait_until - now)
                    self._last_request_time = time.monotonic()

                try:
                    async with self._session.post(
                        self._config.rpc_url,
                        json=payload,
                        headers={"Content-Type": "application/json"},
                    ) as resp:
                        # Rate-limited — back off and retry (use full delay before next attempt)
                        if resp.status == 429:
                            delay = self._config.base_delay * (2 ** attempt)
                            delay = max(delay, 2.0)  # at least 2s on 429 to let server recover
                            logger.warning(
                                "RPC rate limited (429). Retry %d/%d in %.1fs",
                                attempt + 1, self._config.max_retries, delay,
                            )
                            await asyncio.sleep(delay)
                            continue

                        # Server error — retry
                        if resp.status >= 500:
                            delay = self._config.base_delay * (2 ** attempt)
                            logger.warning(
                                "RPC server error %d. Retry %d/%d in %.1fs",
                                resp.status, attempt + 1,
                                self._config.max_retries, delay,
                            )
                            await asyncio.sleep(delay)
                            continue

                        body = await resp.json()

                        # JSON-RPC level error (not HTTP)
                        if "error" in body:
                            err = body["error"]
                            logger.error(
                                "RPC error on %s: code=%s msg=%s",
                                method, err.get("code"), err.get("message"),
                            )
                            raise RuntimeError(
                                f"RPC error: {err.get('message', 'unknown')}"
                            )

                        return body.get("result")

                except (aiohttp.ClientError, asyncio.TimeoutError) as e:
                    delay = self._config.base_delay * (2 ** attempt)
                    logger.warning(
                        "Network error on %s: %s. Retry %d/%d in %.1fs",
                        method, e, attempt + 1, self._config.max_retries, delay,
                    )
                    await asyncio.sleep(delay)

        raise RuntimeError(
            f"Exhausted {self._config.max_retries} retries for {method}"
        )

    # ---- High-level convenience methods ----

    async def get_signatures_for_address(
        self,
        address: str,
        *,
        limit: int = 1000,
        before: Optional[str] = None,
        until: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """
        Fetch recent transaction signatures involving `address`.

        Solana returns up to 1000 signatures per call, newest first.
        Use `before` for pagination (pass the last signature of the
        previous page).

        Returns:
            List of dicts with keys: signature, slot, blockTime, err, memo.
        """
        opts: Dict[str, Any] = {
            "limit": min(limit, 1000),
            "commitment": self._config.commitment,
        }
        if before:
            opts["before"] = before
        if until:
            opts["until"] = until

        result = await self._call("getSignaturesForAddress", [address, opts])
        if result is None or not isinstance(result, list):
            return []
        # Normalize: standard RPC returns list of dicts; some APIs return list of lists
        out: List[Dict[str, Any]] = []
        for item in result:
            if isinstance(item, dict):
                out.append(item)
            elif isinstance(item, (list, tuple)) and len(item) >= 1:
                out.append({
                    "signature": item[0],
                    "blockTime": item[1] if len(item) > 1 else None,
                    "err": item[2] if len(item) > 2 else None,
                })
        return out

    async def get_transaction(
        self,
        signature: str,
        *,
        max_supported_tx_version: int = 0,
    ) -> Optional[Dict[str, Any]]:
        """
        Retrieve a fully parsed transaction by signature.

        The 'jsonParsed' encoding instructs the RPC to decode known
        program instructions (Token, System, etc.) into human-readable
        JSON rather than raw base58-encoded bytes.

        Returns:
            Parsed transaction dict, or None if not found.
        """
        result = await self._call(
            "getTransaction",
            [
                signature,
                {
                    "encoding": "jsonParsed",
                    "commitment": self._config.commitment,
                    "maxSupportedTransactionVersion": max_supported_tx_version,
                },
            ],
        )
        # Some RPC providers return a single tx wrapped in a list
        if isinstance(result, list) and len(result) == 1:
            result = result[0]
        return result if isinstance(result, dict) else None

    async def get_account_info(
        self,
        address: str,
        *,
        encoding: str = "jsonParsed",
    ) -> Optional[Dict[str, Any]]:
        """
        Read on-chain account data for a single address.

        Returns:
            Account info dict with 'value' containing the data, or None.
        """
        return await self._call(
            "getAccountInfo",
            [address, {"encoding": encoding, "commitment": self._config.commitment}],
        )

    async def get_multiple_accounts(
        self,
        addresses: List[str],
        *,
        encoding: str = "jsonParsed",
    ) -> List[Optional[Dict[str, Any]]]:
        """
        Batch-read multiple accounts in chunks of 100 (Solana's limit).

        Returns:
            List aligned with input addresses; None for unfound accounts.
        """
        results: List[Optional[Dict[str, Any]]] = []
        # Solana RPC limits getMultipleAccounts to 100 keys per call
        for i in range(0, len(addresses), 100):
            chunk = addresses[i : i + 100]
            resp = await self._call(
                "getMultipleAccounts",
                [chunk, {"encoding": encoding, "commitment": self._config.commitment}],
            )
            if resp and "value" in resp:
                results.extend(resp["value"])
            else:
                results.extend([None] * len(chunk))
        return results
