#!/usr/bin/env python3
"""
Fetch one transaction for a tracked pool and print RPC response details.
Use this to verify whether your RPC returns logMessages and instruction data.

  python scripts/diagnose_rpc.py --rpc-url "https://mainnet.helius-rpc.com/?api-key=YOUR_KEY"
"""

import argparse
import asyncio
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from config.constants import TRACKED_POOLS
from src.rpc_client import RPCConfig, SolanaRPCClient


async def main() -> None:
    p = argparse.ArgumentParser(description="Diagnose RPC transaction response")
    p.add_argument("--rpc-url", default="https://api.mainnet-beta.solana.com", help="Solana RPC URL")
    p.add_argument("--pool-index", type=int, default=0, help="Index into TRACKED_POOLS (default 0)")
    args = p.parse_args()

    pool = TRACKED_POOLS[args.pool_index]
    config = RPCConfig(rpc_url=args.rpc_url)

    async with SolanaRPCClient(config) as client:
        sigs = await client.get_signatures_for_address(pool.address, limit=5)
        if not sigs:
            print("No signatures returned for pool", pool.address)
            return
        sig = sigs[0].get("signature") if isinstance(sigs[0], dict) else sigs[0]
        if not sig:
            print("No signature in first result:", sigs[0])
            return
        print("Pool:", pool.label)
        print("Fetching tx:", sig[:32] + "...")
        tx = await client.get_transaction(sig)
        if not tx:
            print("getTransaction returned None")
            return
        if isinstance(tx, list) and len(tx) == 1:
            tx = tx[0]
        meta = tx.get("meta") or {}
        print("\nmeta keys:", list(meta.keys()))
        logs = meta.get("logMessages") or meta.get("logs")
        if isinstance(logs, list):
            print("logMessages/logs: present, length =", len(logs))
            for i, line in enumerate(logs[:8]):
                print("  ", i, ":", line[:80] + ("..." if len(line) > 80 else ""))
            if "Instruction:" in str(logs):
                print("  -> Contains 'Instruction:' (Anchor format); log-based detection can work.")
            else:
                print("  -> No 'Instruction:' seen in first 8 lines.")
        else:
            print("logMessages/logs: MISSING or not a list. Log-based detection will not work.")
        msg = (tx.get("transaction") or {}).get("message") or {}
        ixs = msg.get("instructions") or []
        print("\nOuter instructions count:", len(ixs))
        for i, ix in enumerate(ixs[:5]):
            if not isinstance(ix, dict):
                continue
            has_data = "data" in ix
            has_parsed = "parsed" in ix
            pid = ix.get("programId", "")[:8] + "..."
            print("  ix", i, "programId:", pid, "has data:", has_data, "has parsed:", has_parsed)
        print("\nDone. If logMessages is missing, the analyzer uses instruction discriminators (raw data) instead.")


if __name__ == "__main__":
    asyncio.run(main())
