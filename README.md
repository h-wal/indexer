# Solana Pool Rebalance Transaction Analyzer

## Question 3 — Pool Rebalance Transaction Analysis

### Table of Contents
- [How the Script Works](#how-the-script-works)
- [What Information Is Extracted](#what-information-is-extracted)
- [How the Information Could Be Used in Practice](#how-the-information-could-be-used-in-practice)
- [Alternative Approaches Without Direct Access](#alternative-approaches-without-direct-access)
- [Architecture](#architecture)
- [Setup & Usage](#setup--usage)

---

## How the Script Works

### Detection Strategy

Pool rebalance transactions on Solana follow a recognizable multi-instruction pattern within a single atomic transaction. The analyzer identifies these by scanning for **co-occurring instruction patterns** — the signature of a rebalance is that it contains BOTH a liquidity withdrawal and a liquidity deposit in the same transaction:

**Pattern A — Kamino Automated Vault Rebalance:**
```
Kamino Program → executiveWithdraw  (remove old CLMM position)
    ↓ CPI to Orca/Raydium → decreaseLiquidity
    ↓ CPI to Jupiter      → swap (rebalance token ratio)
    ↓ CPI to Orca/Raydium → increaseLiquidity
Kamino Program → invest             (deploy new CLMM position at new range)
```

**Pattern B — Direct LP Rebalance:**
```
Orca Whirlpool → decreaseLiquidity / closePosition
                → swap (optional, to rebalance token amounts)
                → openPosition / increaseLiquidity (at new tick range)
```

**Pattern C — Meteora DLMM Bin Migration:**
```
Meteora DLMM → removeAllLiquidity (from old bins)
             → addLiquidityByWeight (to new bin distribution)
```

### Pipeline Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    POOL REBALANCE ANALYZER                       │
├─────────────────────────────────────────────────────────────────┤
│                                                                  │
│  1. FETCH        Solana RPC → getSignaturesForAddress            │
│     │            Rate-limited, retry-aware, concurrent           │
│     ▼                                                            │
│  2. FILTER       Age filter + error filter                       │
│     │            Only successful txns within time window          │
│     ▼                                                            │
│  3. PARSE        For each transaction:                           │
│     │            - Extract outer + inner instruction methods      │
│     │            - Match against known DEX instruction sets       │
│     │            - Check for rebalance pattern co-occurrence      │
│     ▼                                                            │
│  4. EXTRACT      From matched transactions:                      │
│     │            - Pre/post token balances (SPL Token deltas)     │
│     │            - Tick range arguments (old → new position)      │
│     │            - Signer identity (Kamino vault vs individual)   │
│     │            - Transaction fee (priority fee signal)          │
│     ▼                                                            │
│  5. SIGNAL       Derive actionable trading signals:              │
│                  - Direction: up/down/widened/narrowed            │
│                  - Confidence score (0-100%)                      │
│                  - Implied price midpoint from tick math          │
│                  - Capital magnitude of the rebalance             │
│                                                                  │
└─────────────────────────────────────────────────────────────────┘
```

### Key Technical Decisions

1. **Instruction-Level Detection (not account-level):** We scan for specific instruction method names rather than watching for token account changes. This is more precise because a simple swap also changes token balances, but only a rebalance contains both decrease AND increase liquidity instructions.

2. **Inner Instruction Parsing:** Kamino's rebalance transactions use CPI (Cross-Program Invocation) — the outer instruction is `executiveWithdraw` on Kamino's program, which internally calls `decreaseLiquidity` on Orca/Raydium. We parse both outer and inner instructions to catch these composite patterns.

3. **Tick-to-Price Conversion:** CLMM pools use tick indices (integers) to define price ranges. The formula `price = 1.0001^tick * 10^(decimals_a - decimals_b)` converts these to human-readable prices. For SOL/USDC, this gives the price in USDC per SOL.

4. **Async Concurrency with Bounded Parallelism:** The RPC client uses `asyncio.Semaphore` to cap concurrent requests at 5 (safe for public RPC), while still fetching multiple transactions in parallel for performance.

---

## What Information Is Extracted

For each detected rebalance, the analyzer extracts:

| Field | Source | Description |
|-------|--------|-------------|
| `signature` | RPC response | Transaction ID for on-chain verification |
| `block_time` | Transaction metadata | Exact UTC timestamp of the rebalance |
| `rebalancer_address` | Message accountKeys | Wallet that signed the transaction |
| `is_kamino_vault` | Instruction program IDs | Whether Kamino automated this rebalance |
| `old_tick_range` | Instruction arguments | Previous CLMM position bounds `[lower, upper]` |
| `new_tick_range` | Instruction arguments | New CLMM position bounds after rebalance |
| `token_a_delta` | preTokenBalances → postTokenBalances | Net SOL change |
| `token_b_delta` | preTokenBalances → postTokenBalances | Net USDC change |
| `implied_price_midpoint` | Derived from tick math | Where the LP expects price to be |
| `direction` | Derived from tick shift + token deltas | Bullish / Bearish / Volatility / Stability |
| `fee_lamports` | Transaction metadata | Priority fee paid (indicates urgency) |
| `instructions_found` | Log parsing | List of detected instruction names |

### Derived Signals

| Signal | Logic | Interpretation |
|--------|-------|----------------|
| `RANGE_SHIFT_UP` | New tick midpoint > old tick midpoint | LP expects SOL price to increase |
| `RANGE_SHIFT_DOWN` | New tick midpoint < old tick midpoint | LP expects SOL price to decrease |
| `RANGE_WIDENED` | New tick width > old tick width | LP expects higher volatility |
| `RANGE_NARROWED` | New tick width < old tick width | LP expects price stability |
| `confidence` | Composite of: Kamino vault (0.2) + tick data available (0.2) + large capital (0.2) + clear direction (0.1) | Signal reliability 0-100% |

---

## How the Information Could Be Used in Practice

### 1. Anticipatory Trading
When Kamino vaults rebalance SOL/USDC positions upward (shifting tick ranges higher), it signals that their quantitative models expect SOL appreciation. A trader could front-run this information by going long SOL before the wider market reacts to the new liquidity distribution.

### 2. Liquidity-Aware Execution
Before executing a large trade, check where liquidity is concentrated. If a recent rebalance narrowed the range around $150 SOL, there's deep liquidity there — good for low-slippage execution. If liquidity shifted away from the current price, expect higher slippage.

### 3. MEV Sandwich Optimization
Knowing that a rebalance transaction includes a swap component (to rebalance token ratios), a MEV searcher could construct a sandwich around the swap portion. The rebalance swap is predictable in direction and approximate size.

### 4. Volatility Prediction
A surge in `RANGE_WIDENED` events across multiple pools suggests LPs collectively expect a volatility spike. This could inform options pricing or position sizing.

### 5. Smart Money Tracking
By tracking which wallets perform the most profitable rebalances (using post-hoc analysis of fee earned vs impermanent loss), you build a "smart LP" leaderboard. Following their positioning provides alpha.

---

## Alternative Approaches Without Direct Access

If you do **not** have direct access to the rebalance transaction flow:

### Approach 1 — Yellowstone gRPC (Geyser Plugin)
**Best for: Sub-100ms detection latency**

Connect to a Solana validator running the Geyser plugin via the Yellowstone gRPC interface. This streams raw transaction data in binary protobuf format — significantly faster than JSON-RPC WebSocket.

```
Validator → Geyser Plugin → Yellowstone gRPC → Your Parser
   ~0ms      ~10ms latency    ~50ms total
```

Providers: QuickNode, Shyft, Helius, Triton.

### Approach 2 — Historical Indexing via Solscan/Helius APIs
**Best for: Backtesting and research**

Use block explorer APIs (Solscan, Helius, Birdeye) that provide pre-parsed transaction data with decoded instruction names. Query for transactions involving Kamino's program ID and filter by instruction type.

```python
# Helius Enhanced Transactions API (pseudocode)
response = helius.get_parsed_transactions(
    address=KAMINO_LIQUIDITY_PROGRAM_ID,
    type="PROGRAM_INTERACTION",
    source="KAMINO"
)
```

### Approach 3 — Account State Polling
**Best for: When you only have basic RPC access**

Poll the pool account state at regular intervals (every slot). When the `sqrtPrice`, `liquidity`, or `tickCurrent` fields change significantly between polls, infer that a rebalance occurred. Less precise but doesn't require transaction parsing.

```python
# Poll every ~400ms (1 slot)
while True:
    state = await rpc.get_account_info(pool_address)
    new_liquidity = decode_pool_state(state)
    if abs(new_liquidity - old_liquidity) / old_liquidity > 0.05:
        print("Likely rebalance detected!")
    old_liquidity = new_liquidity
    await asyncio.sleep(0.4)
```

### Approach 4 — Bitquery/SubSquid Indexers
**Best for: Complex historical queries**

Use GraphQL-based blockchain indexers that pre-process Solana data. Bitquery indexes Raydium CLMM and Orca Whirlpool instruction-level data, allowing queries like "all transactions where decreaseLiquidity and increaseLiquidity both appear."

### Approach 5 — On-Chain Program Monitoring with Clockwork/Cron
**Best for: Automated alerting**

Deploy a lightweight Solana program (or use Clockwork) that subscribes to specific pool accounts and emits events when pool state changes match rebalance patterns. This runs at validator speed but requires program deployment.

---

## Architecture

```
pool-rebalance-analyzer/
├── main.py                          # CLI entry point (historical + stream modes)
├── requirements.txt                 # Python dependencies
├── config/
│   ├── __init__.py
│   └── constants.py                 # Program IDs, instruction names, pool configs
└── src/
    ├── __init__.py
    ├── rpc_client.py                # Async Solana RPC with rate limiting & retries
    ├── rebalance_analyzer.py        # Core detection + signal extraction engine
    └── stream_monitor.py            # Real-time WebSocket log monitor
```

### Program IDs Used

| Protocol | Program ID | Role |
|----------|-----------|------|
| Kamino Liquidity | `6LtLpnUF...dehDc` | Automated CLMM vault rebalancer |
| Orca Whirlpool | `whirLbMi...uctyCc` | Concentrated liquidity AMM |
| Raydium CLMM | `CAMMCzo5...GUsp5V` | Concentrated liquidity AMM |
| Meteora DLMM | `LBUZKhRx...wxo` | Dynamic liquidity market maker |

Sources: Kamino kliquidity-sdk GitHub, Orca Whirlpools GitHub, Raydium docs, Bitquery API docs, Jupiter program-id-to-label mapping.

---

## Setup & Usage

### Prerequisites
- Python 3.10+
- A Solana RPC endpoint (public mainnet works but is rate-limited)

### Installation
```bash
cd pool-rebalance-analyzer
pip install -r requirements.txt
```

### Historical Analysis
```bash
# Default: scan tracked SOL/USDC pools, last 24 hours
python main.py --mode historical

# Custom pool with more depth
python main.py --mode historical \
  --pool-address HJPjoWUrhoZzkNfRpHuieeFk9WcZWjwy6PBjZ81ngndJ \
  --dex orca \
  --max-txns 500 \
  --hours 48

# JSON output for downstream processing
python main.py --mode historical --output json > results.json

# With Helius: use the standard RPC URL (not the Enhanced Transactions API path)
# Correct:   --rpc-url "https://mainnet.helius-rpc.com/?api-key=YOUR_KEY"
# Incorrect: --rpc-url "https://api-mainnet.helius-rpc.com/v0/transactions/?api-key=..."
```

### Live Streaming
```bash
# Monitor all DEX programs for rebalances
python main.py --mode stream

# With a paid RPC for lower latency
python main.py --mode stream --wss-url wss://your-quicknode-endpoint.com
```

---

## Methodology, Tools, and Data Sources

| Resource | Usage |
|----------|-------|
| Solana JSON-RPC API | Transaction fetching, account state reads |
| Solana WebSocket API (logsSubscribe) | Real-time log streaming for live detection |
| Kamino kliquidity-sdk (GitHub) | Verified Kamino program ID and instruction flow |
| Orca Whirlpools (GitHub) | Verified program ID and CLMM instruction set |
| Raydium CLMM (GitHub + Bitquery docs) | Program ID and instruction naming |
| Shyft Yellowstone gRPC examples | Reference for production-grade gRPC streaming |
| QuickNode Geyser/Yellowstone guide | Alternative streaming architecture |
| Jito Foundation LP Guide | Understanding of rebalance mechanics and IL |
| Uniswap v3 tick math | Tick-to-price conversion formula (adopted by Orca/Raydium) |

### Assumptions
1. Rebalance = co-occurrence of liquidity decrease + increase in a single transaction
2. Kamino vault rebalances carry higher signal value than individual LP rebalances
3. Public Solana RPC is sufficient for historical analysis (not for competitive MEV)
4. SOL/USDC is the primary pair analyzed (the framework extends to any pair)
5. Tick indices follow the Uniswap v3 convention: `price = 1.0001^tick`
