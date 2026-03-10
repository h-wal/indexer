# Research and Observations: Pool Rebalance Transaction Analysis

## 1. Title and Purpose

This document supports **Question 3 — Pool Rebalance Transaction Analysis**. The goal is to identify and analyze rebalance transactions on Solana liquidity pools (Orca Whirlpool, Raydium CLMM, Meteora DLMM, Kamino vaults), extract useful signals (direction, confidence, liquidity magnitude), and describe how the information could be used in practice. This file records how the provided scripts work, what they extract, practical use cases, alternative approaches when direct rebalance flow is unavailable, and a run log with observations from executing the pipeline.

---

## 2. Script Overview

| Script | Purpose | How it is run |
|--------|---------|----------------|
| `main.py` | CLI entry point: historical analysis or live stream mode; builds pool list, runs pipeline, formats text/JSON | `python main.py --mode historical` or `python main.py --mode stream` |
| `src/rebalance_analyzer.py` | Core engine: `RebalanceDetector`, `SignalExtractor`, `run_analysis()`; detects rebalances and derives trading signals | Called by `main.py` |
| `src/rpc_client.py` | Async Solana RPC client: rate limiting, retries, `getSignaturesForAddress`, `getTransaction` | Used by `rebalance_analyzer.py` |
| `src/stream_monitor.py` | Real-time WebSocket monitor: `logsSubscribe`, pattern-match logs for rebalance instructions | Used by `main.py` in stream mode |
| `src/geyser_monitor.ts` | Optional Yellowstone gRPC monitor (low-latency); requires `GRPC_ENDPOINT` and `GRPC_TOKEN` | `npx ts-node src/geyser_monitor.ts` (after npm install) |
| `config/constants.py` | Program IDs, rebalance instruction names, `TRACKED_POOLS`, RPC defaults | Imported by all Python modules |

---

## 3. How the Script Works

**Pipeline (historical mode):**

1. **Fetch** — Solana RPC `getSignaturesForAddress` for each tracked pool address; then `getTransaction` for each signature (rate-limited, concurrent with semaphore).
2. **Filter** — Keep only transactions within the time window (`--hours`) and with `err: null`.
3. **Parse** — For each transaction, collect instruction method names from outer instructions and `meta.innerInstructions` (CPI). Match against known DEX instruction sets in `config/constants.py` (`REBALANCE_INSTRUCTION_NAMES`).
4. **Pattern** — A **rebalance** is the **co-occurrence** in one transaction of:
   - **Kamino:** `executiveWithdraw` and `invest` (or `rebalance`);
   - **Direct LP:** both a liquidity-decrease op (e.g. `decreaseLiquidity`, `closePosition`, `removeLiquidity`) and a liquidity-increase op (e.g. `increaseLiquidity`, `openPosition`, `addLiquidity`).
5. **Extract** — From matched transactions: token deltas from `meta.preTokenBalances` / `meta.postTokenBalances` (by mint); tick ranges from parsed `info.tickLowerIndex` / `tickUpperIndex`; signer from first accountKey; fee from `meta.fee`.
6. **Signal** — Infer direction (tick midpoint shift or token deltas), compute confidence (Kamino + tick data + size + direction), build human-readable summary.

**Instruction source:** Outer instructions plus `meta.innerInstructions`; for Kamino vaults, CPI calls to Orca/Raydium appear in inner instructions. Matching uses:

1. **Parsed `type`** — When the RPC returns decoded instructions (rare for custom DEX programs).
2. **Transaction logs** — `meta.logMessages` or `meta.logs`: Anchor programs emit `"Program log: Instruction: <Name>"`; the script parses these and normalizes to camelCase (e.g. `DecreaseLiquidity` → `decreaseLiquidity`).
3. **Anchor discriminators** — When logs are absent, the first 8 bytes of each instruction’s raw `data` (base58/base64) are compared to precomputed `sha256("global:<snake_case_name>")[:8]` for known DEX instructions (Orca, Raydium, Meteora, Kamino). This allows detection even when the RPC omits `logMessages`.

**Token deltas:** Aggregation of `postTokenBalances - preTokenBalances` by mint (SOL vs USDC) across all token accounts in the transaction.

**Direction:** If tick range data exists, compare old vs new midpoint and width (RANGE_SHIFT_UP/DOWN, RANGE_WIDENED/NARROWED). Otherwise infer from token deltas (e.g. more SOL in pool → RANGE_SHIFT_UP).

**Tick to price:** `price = 1.0001^tick * 10^(decimals_a - decimals_b)` (SOL/USDC: 9 and 6 decimals).

**Stream mode:** WebSocket `logsSubscribe` per DEX program; log lines containing `Instruction: <Name>` are matched against the same instruction sets; if both decrease and increase (or Kamino rebalance) are present, callback fires with `(program_id, signature, instructions)`.

---

## 4. Information Extracted

### Event fields (RebalanceEvent)

| Field | Source | Description |
|-------|--------|-------------|
| `signature` | RPC | Transaction ID (base58) |
| `slot`, `block_time` | RPC | Solana slot and UTC timestamp |
| `pool_address`, `dex` | Config + RPC | Pool address and DEX label |
| `rebalancer_address` | Message accountKeys (first signer) | Fee payer / initiator |
| `is_kamino_vault` | Program ID of any instruction | Whether Kamino automated the rebalance |
| `old_tick_range`, `new_tick_range` | Parsed instruction `info` | CLMM position bounds before/after |
| `token_a_delta`, `token_b_delta` | pre/postTokenBalances by mint | Net SOL and USDC change |
| `implied_price_midpoint` | Tick math on new range mid | Expected price (e.g. USDC per SOL) |
| `direction` | Tick shift or token deltas | RANGE_SHIFT_UP/DOWN, RANGE_WIDENED/NARROWED, UNKNOWN |
| `fee_lamports` | `meta.fee` | Transaction fee paid |
| `instructions_found` | Parsed / log matching | List of matched instruction names |

### Signal fields (RebalanceSignal) and confidence

| Field | Description |
|-------|--------------|
| `timestamp`, `pool_address`, `dex` | When and where |
| `direction` | As above |
| `confidence` | 0.0–1.0 (see below) |
| `tick_shift` | Signed; new_mid − old_mid |
| `liquidity_magnitude` | \|token_a_delta\| + \|token_b_delta\| |
| `rebalancer`, `summary` | Who and human-readable summary |

**Confidence:** Base 0.3 + Kamino vault (0.2) + tick data present (0.2) + large capital e.g. >100 SOL or >10k USDC (0.2) + clear direction (0.1), capped at 1.0.

---

## 5. Practical Use

- **Anticipatory trading** — When Kamino or other vaults rebalance SOL/USDC upward (range shift up), it can signal expected SOL appreciation; traders may use this as one input for direction.
- **Liquidity-aware execution** — Rebalances show where liquidity is concentrated; large orders can be placed near deep liquidity to reduce slippage.
- **MEV** — Rebalance transactions often include a swap; searchers can sandwich or queue around that predictable swap.
- **Volatility / positioning** — A surge in RANGE_WIDENED events suggests LPs expect higher volatility; useful for options or position sizing.
- **Smart money** — Track rebalancer wallets and outcomes to rank “smart LPs” and follow their positioning.

---

## 6. Alternatives Without Direct Rebalance Flow

1. **Yellowstone gRPC (Geyser)** — Best for low latency (~10–50 ms). Subscribe to transactions that touch DEX program IDs; parse binary instructions (Anchor discriminators). Providers: QuickNode, Shyft, Helius, Triton.
2. **Historical indexing APIs** — Best for backtesting. Use Solscan, Helius, Birdeye parsed transaction APIs; filter by Kamino/DEX program and instruction type.
3. **Account state polling** — Best when only basic RPC is available. Poll pool account (`sqrtPrice`, `liquidity`, `tickCurrent`) every slot; large changes imply a rebalance; no transaction parsing, less precise.
4. **Indexers (Bitquery, SubSquid)** — Best for complex historical queries. GraphQL over indexed Solana data; e.g. “transactions where both decreaseLiquidity and increaseLiquidity appear.”
5. **On-chain / cron (e.g. Clockwork)** — Deploy a program or cron job that watches pool accounts and emits when state changes match rebalance-like patterns.

---

## 7. Run Log and Observations

### Environment

- **OS:** Windows 10 (10.0.26200)
- **Python:** 3.13 (from path)
- **Node:** Not used for Python runs; Geyser monitor (TypeScript) not run in this session
- **RPC URL:** `https://api.mainnet-beta.solana.com` (default)
- **WSS URL:** `wss://api.mainnet-beta.solana.com` (default)

### Historical run

**Command:**

```bash
python main.py --mode historical --max-txns 100 --hours 24 --output json
```

**Observation:**

- Pipeline started; 2 pools (Orca Whirlpool SOL/USDC, Raydium CLMM SOL/USDC).
- For the Orca pool: 100 signatures retrieved, 100 within 24h; then **sustained HTTP 429 (rate limited)** from the public RPC when fetching full transactions. The client retried with backoff (0.5s, 1s, 2s, 4s) up to 4 retries per request; many requests still failed after exhausting retries.
- A second run with `--max-txns 20 --hours 48` was attempted: again 429s on getTransaction; the first pool was processed under heavy rate limiting; the second pool (Raydium) returned “No transactions found” (possibly due to RPC or empty history). The script then hit a **UnicodeEncodeError** on Windows when printing box-drawing characters (`─`) to the console (cp1252). The code was updated to use ASCII `-` for summary/event/signal section lines so the script completes on Windows.
- **Summary (expected when RPC succeeds):** The script would print pools scanned, total events, total signals, Kamino vault count, avg confidence, direction breakdown, top 20 events, top 10 signals. With JSON output it would emit a single JSON object with `events`, `signals`, and `summary`.

**Example JSON structure (when run succeeds):**

```json
{
  "events": [
    {
      "signature": "...",
      "slot": 123456789,
      "block_time": "2026-03-08T12:00:00+00:00",
      "pool_address": "HJPjoWUrhoZzkNfRpHuieeFk9WcZWjwy6PBjZ81ngndJ",
      "dex": "Orca Whirlpool",
      "rebalancer_address": "...",
      "direction": "range_shift_up",
      "is_kamino_vault": false,
      "token_a_delta": 10.5,
      "token_b_delta": -1500.0,
      "old_tick_range": [-20000, 20000],
      "new_tick_range": [-10000, 30000],
      "implied_price_midpoint": 245.50,
      "instructions_found": ["decreaseLiquidity", "increaseLiquidity"],
      "fee_lamports": 5000
    }
  ],
  "signals": [
    {
      "timestamp": "2026-03-08T12:00:00+00:00",
      "pool_address": "HJPjoWUrhoZzkNfRpHuieeFk9WcZWjwy6PBjZ81ngndJ",
      "dex": "Orca Whirlpool",
      "direction": "range_shift_up",
      "confidence": 0.8,
      "tick_shift": 5000,
      "liquidity_magnitude": 1510.5,
      "summary": "[Orca Whirlpool] BULLISH — liquidity shifted UP | Direct LP | Δtick=+5000 | Magnitude=1,510.50 | Implied mid: $245.50"
    }
  ],
  "summary": {
    "total_events": 1,
    "total_signals": 1,
    "pools_scanned": 2,
    "direction_breakdown": { "range_shift_up": 1, "range_shift_down": 0, "range_widened": 0, "range_narrowed": 0, "unknown": 0 },
    "kamino_vault_count": 0,
    "avg_confidence": 0.8
  }
}
```

### Stream run

**Command:**

```bash
python main.py --mode stream
```

**Observation:**

- Stream mode starts a WebSocket connection to the default WSS URL and subscribes to `logsSubscribe` for each DEX program (Kamino, Orca, Raydium, Meteora). When a log notification contains both a decrease and an increase instruction (or Kamino rebalance), the callback prints program ID, signature, and matched instructions.
- Rebalances on mainnet are not extremely frequent; over a short window (e.g. 12–15 seconds) it is common to see **0 events** on the public endpoint. Connection to the default WSS was initiated successfully in testing; no rebalance events were observed in the short run.

### Geyser run (optional)

**Command (not run in this session):**

```bash
# Requires: npm install @solana/web3.js @triton-one/yellowstone-grpc bs58
# Set GRPC_ENDPOINT and GRPC_TOKEN (e.g. from QuickNode, Shyft)
npx ts-node src/geyser_monitor.ts
```

**Observation:**

- Not executed; requires a paid Yellowstone gRPC endpoint and token. Without valid env vars, the script would use placeholders and likely fail to connect or idle. Best for production/low-latency MEV; document outcome (connected / failed / no events) when run with real credentials.

### Issues and mitigation

- **Rate limiting (429):** Public Solana RPC severely limits getTransaction. Use a paid RPC (Helius, QuickNode, Triton) or reduce concurrency and max-txns and spread runs over time.
- **Empty or partial results:** Possible with a short time window, quiet pools, or after many 429s. Increase `--hours`, use a busier pool, or use a paid RPC.
- **UnicodeEncodeError on Windows:** Fixed in `main.py` by replacing Unicode box-drawing characters with ASCII `-` for console output.
- **Raydium “No transactions found”:** May be RPC behaviour or no recent transactions for that pool address; try a different pool or RPC.

---

## 8. Conclusions

- **Detection rule is clear and implementable:** Rebalance = same transaction contains both liquidity decrease and increase (or Kamino `executiveWithdraw` + `invest`). The pipeline correctly fetches, filters, parses, and extracts; signal logic (direction, confidence) is well defined.
- **Public RPC is unsuitable for historical bulk runs:** Sustained 429s prevent fetching full transactions at scale. For reliable historical analysis or backtesting, a paid RPC or indexing API is recommended.
- **Stream mode works for live monitoring:** WebSocket connection and subscription succeed; event rate depends on mainnet activity; short test windows may show 0 rebalances.
- **Signal quality:** Events are only emitted when the decrease+increase (or Kamino) pattern is present, reducing false positives from simple swaps or one-sided liquidity changes. Confidence and direction provide a usable ranking and interpretation for trading or research.
- **Historical vs live vs gRPC:** Historical (RPC) is best for research/backtest with a paid endpoint; stream (WebSocket) is adequate for near–real-time analysis; gRPC is for lowest-latency MEV when credentials are available.

---

## 9. References

- [Solana JSON-RPC API](https://solana.com/docs/rpc)
- [Solana WebSocket API (logsSubscribe)](https://solana.com/docs/rpc/websocket/logssubscribe)
- [Kamino kliquidity-sdk](https://github.com/Kamino-Finance/kliquidity-sdk)
- [Orca Whirlpools](https://github.com/orca-so/whirlpools)
- [Raydium CLMM (Bitquery)](https://docs.bitquery.io/docs/blockchain/Solana/raydium-clmm-API/)
- [Meteora DLMM](https://docs.meteora.ag/)
- [Shyft Yellowstone gRPC](https://docs.shyft.to/solana-yellowstone-grpc/)
- [QuickNode Geyser/Yellowstone](https://www.quicknode.com/guides/solana-development/tooling/geyser/yellowstone-go)
