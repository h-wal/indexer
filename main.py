#!/usr/bin/env python3
"""
=============================================================================
 main.py — Entry Point: Pool Rebalance Transaction Analysis Pipeline
=============================================================================

WHY:    This is the command-line interface for the rebalance analyzer. It
        supports two modes:
        1. HISTORICAL — scan past transactions for a pool and extract signals
        2. STREAM     — monitor live transactions via WebSocket

WHAT:   Orchestrates the full pipeline:
        config → RPC client → detector → signal extractor → output

HOW:    Uses Python's argparse for CLI flags. The historical mode calls
        `run_analysis()` from rebalance_analyzer.py and prints results.
        The stream mode launches `RebalanceStreamMonitor` which runs
        indefinitely until SIGINT.

USAGE:
  # Historical analysis (default: last 24h, 200 transactions per pool)
  python main.py --mode historical --rpc-url https://api.mainnet-beta.solana.com

  # With custom parameters
  python main.py --mode historical --max-txns 500 --hours 48

  # Live streaming monitor
  python main.py --mode stream --wss-url wss://api.mainnet-beta.solana.com

  # Custom pool address
  python main.py --mode historical --pool-address <POOL_PUBKEY> --dex orca

=============================================================================
"""

import argparse
import asyncio
import json
import logging
import signal
import sys
from datetime import datetime, timezone
from typing import List, Optional

# Local imports
from config.constants import (
    ORCA_WHIRLPOOL_PROGRAM_ID,
    RAYDIUM_CLMM_PROGRAM_ID,
    METEORA_DLMM_PROGRAM_ID,
    TRACKED_POOLS,
    USDC_MINT,
    WSOL_MINT,
    PoolConfig,
)
from src.rebalance_analyzer import (
    RebalanceEvent,
    RebalanceSignal,
    run_analysis,
)
from src.stream_monitor import (
    RebalanceStreamMonitor,
    StreamConfig,
)


# =============================================================================
# Logging Configuration — structured logging for production observability
# =============================================================================

def setup_logging(level: str = "INFO", stream=None) -> None:
    """
    Configure structured logging with timestamps and module context.

    Production systems would send these to a log aggregator (Datadog,
    Grafana Loki, etc.) via a JSON formatter.

    When stream is sys.stderr, logs go to stderr so stdout can be
    redirected to a file (e.g. --output json > results.json).
    """
    if stream is None:
        stream = sys.stdout
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)-8s | %(name)-30s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        handlers=[logging.StreamHandler(stream)],
    )


# =============================================================================
# CLI Argument Parser
# =============================================================================

def build_parser() -> argparse.ArgumentParser:
    """Build the command-line argument parser."""
    parser = argparse.ArgumentParser(
        description="Solana Pool Rebalance Transaction Analyzer",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Scan tracked pools for rebalances in the last 24 hours
  python main.py --mode historical

  # Scan a specific Orca Whirlpool for 48 hours
  python main.py --mode historical \\
    --pool-address HJPjoWUrhoZzkNfRpHuieeFk9WcZWjwy6PBjZ81ngndJ \\
    --dex orca --hours 48

  # Start live streaming monitor
  python main.py --mode stream

  # Output results as JSON
  python main.py --mode historical --output json
        """,
    )

    parser.add_argument(
        "--mode",
        choices=["historical", "stream"],
        default="historical",
        help="Analysis mode: 'historical' scans past txns, 'stream' monitors live",
    )

    # RPC configuration
    parser.add_argument(
        "--rpc-url",
        default="https://api.mainnet-beta.solana.com",
        help="Solana HTTP RPC endpoint (default: public mainnet)",
    )
    parser.add_argument(
        "--wss-url",
        default="wss://api.mainnet-beta.solana.com",
        help="Solana WebSocket endpoint (for stream mode)",
    )
    parser.add_argument(
        "--rpc-concurrency",
        type=int,
        default=None,
        metavar="N",
        help="Max concurrent RPC requests (default 2). Use 1 for strict rate limits (e.g. Tatum gateway)",
    )
    parser.add_argument(
        "--rpc-delay",
        type=float,
        default=0,
        metavar="SECS",
        help="Min seconds between each RPC request (e.g. 2 for Tatum). 0 = no delay",
    )

    # Analysis parameters
    parser.add_argument(
        "--max-txns",
        type=int,
        default=200,
        help="Max transactions to scan per pool (default: 200)",
    )
    parser.add_argument(
        "--hours",
        type=int,
        default=24,
        help="Time window in hours (default: 24)",
    )

    # Custom pool targeting
    parser.add_argument(
        "--pool-address",
        type=str,
        default=None,
        help="Specific pool address to analyze (overrides default pool list)",
    )
    parser.add_argument(
        "--dex",
        choices=["orca", "raydium", "meteora"],
        default=None,
        help="DEX type for the custom pool address",
    )

    # Output format
    parser.add_argument(
        "--output",
        choices=["text", "json"],
        default="text",
        help="Output format (default: text)",
    )

    parser.add_argument(
        "--log-level",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        default="INFO",
        help="Logging verbosity (default: INFO)",
    )

    return parser


# =============================================================================
# Output Formatters
# =============================================================================

def format_event_text(event: RebalanceEvent) -> str:
    """Format a single rebalance event as human-readable text."""
    lines = [
        f"  Signature:    {event.signature}",
        f"  Time:         {event.block_time.strftime('%Y-%m-%d %H:%M:%S UTC') if event.block_time else 'N/A'}",
        f"  Slot:         {event.slot}",
        f"  DEX:          {event.dex}",
        f"  Rebalancer:   {event.rebalancer_address[:12]}...{event.rebalancer_address[-8:] if len(event.rebalancer_address) > 20 else event.rebalancer_address}",
        f"  Direction:    {event.direction.value}",
        f"  Kamino Vault: {'Yes' if event.is_kamino_vault else 'No'}",
        f"  Token A Δ:    {event.token_a_delta:+.6f}",
        f"  Token B Δ:    {event.token_b_delta:+.6f}",
        f"  Fee:          {event.fee_lamports / 1e9:.6f} SOL",
        f"  Instructions: {', '.join(event.instructions_found)}",
    ]
    if event.old_tick_lower is not None:
        lines.append(f"  Old Range:    [{event.old_tick_lower}, {event.old_tick_upper}]")
    if event.new_tick_lower is not None:
        lines.append(f"  New Range:    [{event.new_tick_lower}, {event.new_tick_upper}]")
    if event.implied_price_midpoint:
        lines.append(f"  Implied Mid:  ${event.implied_price_midpoint:,.2f}")

    return "\n".join(lines)


def format_signal_text(signal: RebalanceSignal) -> str:
    """Format a single signal as human-readable text."""
    return (
        f"  [{signal.confidence:.0%} confidence] {signal.summary}\n"
        f"  Pool: {signal.pool_address[:12]}... | Time: {signal.timestamp.strftime('%H:%M:%S UTC')}"
    )


def format_results_json(events: List[RebalanceEvent], signals: List[RebalanceSignal], summary: dict) -> str:
    """Serialize all results to JSON for machine consumption."""
    def event_to_dict(e: RebalanceEvent) -> dict:
        return {
            "signature": e.signature,
            "slot": e.slot,
            "block_time": e.block_time.isoformat() if e.block_time else None,
            "pool_address": e.pool_address,
            "dex": e.dex,
            "rebalancer_address": e.rebalancer_address,
            "direction": e.direction.value,
            "is_kamino_vault": e.is_kamino_vault,
            "token_a_delta": e.token_a_delta,
            "token_b_delta": e.token_b_delta,
            "old_tick_range": (
                [e.old_tick_lower, e.old_tick_upper]
                if e.old_tick_lower is not None else None
            ),
            "new_tick_range": (
                [e.new_tick_lower, e.new_tick_upper]
                if e.new_tick_lower is not None else None
            ),
            "implied_price_midpoint": e.implied_price_midpoint,
            "instructions_found": e.instructions_found,
            "fee_lamports": e.fee_lamports,
        }

    def signal_to_dict(s: RebalanceSignal) -> dict:
        return {
            "timestamp": s.timestamp.isoformat(),
            "pool_address": s.pool_address,
            "dex": s.dex,
            "direction": s.direction.value,
            "confidence": s.confidence,
            "tick_shift": s.tick_shift,
            "liquidity_magnitude": s.liquidity_magnitude,
            "summary": s.summary,
        }

    return json.dumps({
        "events": [event_to_dict(e) for e in events],
        "signals": [signal_to_dict(s) for s in signals],
        "summary": summary,
    }, indent=2)


# =============================================================================
# Main Execution
# =============================================================================

async def run_historical(args: argparse.Namespace) -> None:
    """Execute historical analysis mode."""
    # Require standard JSON-RPC URL; Enhanced API returns incompatible format
    if "v0/transactions" in (args.rpc_url or ""):
        print(
            "ERROR: Use standard Solana JSON-RPC URL, not the Helius Enhanced API.\n"
            "  Use: --rpc-url \"https://mainnet.helius-rpc.com/?api-key=YOUR_KEY\"\n"
            "  (Same API key; no /v0/transactions/ path.)",
            file=sys.stderr,
        )
        sys.exit(1)
    # Build pool list
    pools: Optional[List[PoolConfig]] = None
    if args.pool_address:
        # User specified a custom pool
        dex_map = {
            "orca": ("Orca Whirlpool", ORCA_WHIRLPOOL_PROGRAM_ID),
            "raydium": ("Raydium CLMM", RAYDIUM_CLMM_PROGRAM_ID),
            "meteora": ("Meteora DLMM", METEORA_DLMM_PROGRAM_ID),
        }
        if not args.dex:
            print("ERROR: --dex is required when using --pool-address")
            sys.exit(1)
        dex_label, program_id = dex_map[args.dex]
        pools = [PoolConfig(
            address=args.pool_address,
            dex=dex_label,
            program_id=program_id,
            token_a_mint=WSOL_MINT,
            token_b_mint=USDC_MINT,
            label=f"Custom {dex_label} Pool",
        )]

    # Run the analysis pipeline
    if args.output != "json":
        print("\n" + "=" * 72)
        print("  SOLANA POOL REBALANCE TRANSACTION ANALYZER")
        print("=" * 72)
        print(f"  Mode:         Historical Analysis")
        print(f"  RPC:          {args.rpc_url}")
        print(f"  Time Window:  Last {args.hours} hours")
        print(f"  Max Txns:     {args.max_txns} per pool")
        print(f"  Pools:        {len(pools or TRACKED_POOLS)}")
        print("=" * 72 + "\n")

    results = await run_analysis(
        rpc_url=args.rpc_url,
        max_transactions=args.max_txns,
        max_age_hours=args.hours,
        pools=pools,
        rpc_concurrency=getattr(args, "rpc_concurrency", None),
        rpc_delay=getattr(args, "rpc_delay", 0),
    )

    events = results["events"]
    signals = results["signals"]
    summary = results["summary"]

    if args.output == "json":
        print(format_results_json(events, signals, summary))
        return

    # Text output (ASCII for Windows console compatibility)
    print(f"\n{'-' * 72}")
    print(f"  SUMMARY")
    print(f"{'-' * 72}")
    print(f"  Pools Scanned:        {summary['pools_scanned']}")
    print(f"  Total Events Found:   {summary['total_events']}")
    print(f"  Total Signals:        {summary['total_signals']}")
    print(f"  Kamino Vault Events:  {summary['kamino_vault_count']}")
    print(f"  Avg Signal Confidence: {summary['avg_confidence']:.1%}")
    print(f"\n  Direction Breakdown:")
    for direction, count in summary.get("direction_breakdown", {}).items():
        if count > 0:
            print(f"    {direction}: {count}")

    if events:
        print(f"\n{'-' * 72}")
        print(f"  REBALANCE EVENTS (newest first)")
        print(f"{'-' * 72}")
        for i, event in enumerate(events[:20], 1):  # show top 20
            print(f"\n  Event #{i}")
            print(format_event_text(event))

    if signals:
        print(f"\n{'-' * 72}")
        print(f"  TRADING SIGNALS (highest confidence first)")
        print(f"{'-' * 72}")
        for i, sig in enumerate(signals[:10], 1):  # show top 10
            print(f"\n  Signal #{i}")
            print(format_signal_text(sig))

    print(f"\n{'=' * 72}")
    print("  Analysis complete.")
    print(f"{'=' * 72}\n")


async def run_stream(args: argparse.Namespace) -> None:
    """Execute real-time streaming mode."""
    print("\n" + "=" * 72)
    print("  SOLANA POOL REBALANCE LIVE MONITOR")
    print("=" * 72)
    print(f"  WSS:    {args.wss_url}")
    print(f"  Press Ctrl+C to stop")
    print("=" * 72 + "\n")

    event_count = 0

    async def on_rebalance(program_id: str, signature: str, instructions: List[str]) -> None:
        nonlocal event_count
        event_count += 1
        now = datetime.now(timezone.utc).strftime("%H:%M:%S")
        print(
            f"  [{now}] 🔄 #{event_count} | "
            f"Program: {program_id[:8]}... | "
            f"Sig: {signature[:20]}... | "
            f"Instructions: {', '.join(instructions)}"
        )

    config = StreamConfig(wss_url=args.wss_url)
    monitor = RebalanceStreamMonitor(config)

    # Handle graceful shutdown (add_signal_handler is Unix-only; Windows raises NotImplementedError)
    if sys.platform != "win32":
        loop = asyncio.get_event_loop()
        for sig_name in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig_name, lambda: asyncio.create_task(monitor.stop()))

    await monitor.start(on_rebalance)


def main() -> None:
    """CLI entry point."""
    parser = build_parser()
    args = parser.parse_args()

    # When output is JSON, send logs to stderr so "> results.json" gets only JSON
    log_stream = sys.stderr if getattr(args, "output", None) == "json" else sys.stdout
    setup_logging(args.log_level, stream=log_stream)

    if args.mode == "historical":
        asyncio.run(run_historical(args))
    elif args.mode == "stream":
        asyncio.run(run_stream(args))


if __name__ == "__main__":
    main()
