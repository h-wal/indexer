"""
=============================================================================
 constants.py — Canonical Solana DEX Program IDs & Rebalance Signatures
=============================================================================

WHY:    Centralizes every on-chain address and instruction discriminator the
        analyzer needs. Keeping them in one module avoids magic strings
        scattered across the codebase and makes protocol upgrades a single-
        line change.

WHAT:   Program IDs for Kamino Liquidity, Orca Whirlpool, Raydium CLMM,
        Meteora DLMM, and common token mints. Also contains the 8-byte
        Anchor discriminators for rebalance-related instructions.

HOW:    Import from any module:
            from config.constants import KAMINO_LIQUIDITY_PROGRAM_ID
        The discriminators are the first 8 bytes of
            sha256("global:<instruction_name>")
        which Anchor uses to route instructions.

SOURCES:
  - Kamino kliquidity-sdk README → program dump address
    https://github.com/Kamino-Finance/kliquidity-sdk
  - Raydium CLMM Bitquery API docs → program address
    https://docs.bitquery.io/docs/blockchain/Solana/raydium-clmm-API/
  - Orca Whirlpool GitHub → official deployments
    https://github.com/orca-so/whirlpools
  - Meteora DLMM → deployed program
    https://docs.meteora.ag/
  - Jupiter program-id-to-label mapping
    https://www.quicknode.com/docs/solana/program-id-to-label
=============================================================================
"""

from dataclasses import dataclass, field
from typing import Dict, List


# =============================================================================
# DEX Program IDs — verified against on-chain deployments
# =============================================================================

# Kamino Finance — automated CLMM vault manager that performs rebalances
# Source: https://github.com/Kamino-Finance/kliquidity-sdk (program dump cmd)
KAMINO_LIQUIDITY_PROGRAM_ID: str = "6LtLpnUFNByNXLyCoK9wA2MykKAmQNZKBdY8s47dehDc"

# Kamino Lending (K-Lend) — separate from liquidity vaults
# Source: https://github.com/Kamino-Finance/klend
KAMINO_LENDING_PROGRAM_ID: str = "KLend2g3cP87fffoy8q1mQqGKjrxjC8boSyAYavgmjD"

# Orca Whirlpool — concentrated liquidity AMM
# Source: https://github.com/orca-so/whirlpools (official deployment)
ORCA_WHIRLPOOL_PROGRAM_ID: str = "whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc"

# Raydium CLMM — concentrated liquidity market maker
# Source: https://docs.bitquery.io/docs/blockchain/Solana/raydium-clmm-API/
RAYDIUM_CLMM_PROGRAM_ID: str = "CAMMCzo5YL8w4VFF8KVHrK22GGUsp5VTaW7grrKgrWqK"

# Raydium AMM v4 — legacy constant product AMM (x*y=k)
# Source: https://docs.raydium.io/raydium
RAYDIUM_AMM_V4_PROGRAM_ID: str = "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8"

# Raydium CPMM — newer constant product with Token-2022 support
# Source: https://docs.raydium.io/raydium
RAYDIUM_CPMM_PROGRAM_ID: str = "CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C"

# Meteora DLMM — dynamic liquidity market maker with bin-based positions
# Source: https://docs.meteora.ag/
METEORA_DLMM_PROGRAM_ID: str = "LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo"

# Lifinity — oracle-based AMM with delayed rebalancing
# Source: https://www.quicknode.com/docs/solana/program-id-to-label
LIFINITY_V2_PROGRAM_ID: str = "2wT8Yq49kHgDzXuPxZSaeLaH1qbmGXtEyPy64bL7aD3c"


# =============================================================================
# Common Token Mints — used for identifying SOL/USDC pairs
# =============================================================================

WSOL_MINT: str = "So11111111111111111111111111111111111111112"
USDC_MINT: str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
USDT_MINT: str = "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB"

# Solana system / token programs
TOKEN_PROGRAM_ID: str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
TOKEN_2022_PROGRAM_ID: str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"
ASSOCIATED_TOKEN_PROGRAM_ID: str = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"


# =============================================================================
# Instruction Discriminators — Anchor's 8-byte hashes for rebalance methods
# =============================================================================

# These are the instruction names we look for in transaction logs to identify
# rebalance-related activity. A full "rebalance" by a vault manager like
# Kamino typically involves multiple atomic instructions in one transaction:
#   1. decreaseLiquidity / closePosition  (remove old position)
#   2. swap (rebalance token ratio)
#   3. openPosition / increaseLiquidity   (open new position at new range)

REBALANCE_INSTRUCTION_NAMES: Dict[str, List[str]] = {
    # Kamino uses its own instruction set for vault rebalancing
    # The "executiveWithdraw" + "invest" pattern is Kamino's rebalance flow
    KAMINO_LIQUIDITY_PROGRAM_ID: [
        "executiveWithdraw",  # withdraw from old CLMM position
        "invest",             # invest into new CLMM position at new range
        "rebalance",          # direct rebalance instruction
        "swapRewards",        # swap collected rewards during rebalance
    ],
    # Orca Whirlpool — position lifecycle instructions
    ORCA_WHIRLPOOL_PROGRAM_ID: [
        "openPosition",
        "openPositionWithMetadata",
        "closePosition",
        "increaseLiquidity",
        "decreaseLiquidity",
        "swap",
    ],
    # Raydium CLMM — v2 instruction variants
    RAYDIUM_CLMM_PROGRAM_ID: [
        "openPositionV2",
        "closePosition",
        "increaseLiquidityV2",
        "decreaseLiquidityV2",
        "swap",
        "swapV2",
    ],
    # Meteora DLMM — bin-based position management
    METEORA_DLMM_PROGRAM_ID: [
        "addLiquidity",
        "addLiquidityByWeight",
        "removeLiquidity",
        "removeAllLiquidity",
        "swap",
    ],
}


# =============================================================================
# Pool Addresses — well-known SOL/USDC pools for initial analysis
# =============================================================================

@dataclass(frozen=True)
class PoolConfig:
    """Immutable configuration for a tracked liquidity pool."""
    address: str
    dex: str
    program_id: str
    token_a_mint: str
    token_b_mint: str
    label: str


# Curated list of high-volume SOL/USDC pools where rebalances are frequent
# Sources: Orca API/docs, GeckoTerminal, Raydium CLMM
TRACKED_POOLS: List[PoolConfig] = [
    # Orca Whirlpool — 0.01% fee (tick spacing 1)
    PoolConfig(
        address="HJPjoWUrhoZzkNfRpHuieeFk9WcZWjwy6PBjZ81ngndJ",
        dex="Orca Whirlpool",
        program_id=ORCA_WHIRLPOOL_PROGRAM_ID,
        token_a_mint=WSOL_MINT,
        token_b_mint=USDC_MINT,
        label="SOL/USDC Orca Whirlpool (0.01% fee)",
    ),
    # Orca Whirlpool — 0.05% fee (tick spacing 8)
    PoolConfig(
        address="GBtp54LJqqDSWonLT878KWerkJAYqYq4jasZ1UYs8wfD",
        dex="Orca Whirlpool",
        program_id=ORCA_WHIRLPOOL_PROGRAM_ID,
        token_a_mint=WSOL_MINT,
        token_b_mint=USDC_MINT,
        label="SOL/USDC Orca Whirlpool (0.05% fee)",
    ),
    # Orca Whirlpool — 0.3% fee (tick spacing 64)
    PoolConfig(
        address="HT55NVGVTjWmWLjV7BrSMPVZ7ppU8T2xE5nCAZ6YaGad",
        dex="Orca Whirlpool",
        program_id=ORCA_WHIRLPOOL_PROGRAM_ID,
        token_a_mint=WSOL_MINT,
        token_b_mint=USDC_MINT,
        label="SOL/USDC Orca Whirlpool (0.3% fee)",
    ),
    # Raydium CLMM — high-activity SOL/USDC pool
    PoolConfig(
        address="CYbD9RaToYMtWKA7QZyoLahnHdWq553Vm62Lh6qWtuxq",
        dex="Raydium CLMM",
        program_id=RAYDIUM_CLMM_PROGRAM_ID,
        token_a_mint=WSOL_MINT,
        token_b_mint=USDC_MINT,
        label="SOL/USDC Raydium CLMM (high volume)",
    ),
    # Raydium CLMM — alternate SOL/USDC pool
    PoolConfig(
        address="2QdhepnKRTLjjSqPL1PtKNwqrUkoLee2SfXiV7e6r1VY",
        dex="Raydium CLMM",
        program_id=RAYDIUM_CLMM_PROGRAM_ID,
        token_a_mint=WSOL_MINT,
        token_b_mint=USDC_MINT,
        label="SOL/USDC Raydium CLMM",
    ),
    # Meteora DLMM — stream mode sees rebalances here (removeLiquidity + addLiquidityByWeight)
    PoolConfig(
        address="EpZqh2vJGmKq41izZZKZaxqGuHj7HgFvTp2uSuc2zHdq",
        dex="Meteora DLMM",
        program_id=METEORA_DLMM_PROGRAM_ID,
        token_a_mint=WSOL_MINT,
        token_b_mint=USDC_MINT,
        label="Meteora DLMM (SOL/USDC or major pair)",
    ),
]


# =============================================================================
# RPC Configuration Defaults
# =============================================================================

DEFAULT_RPC_URL: str = "https://api.mainnet-beta.solana.com"
DEFAULT_WSS_URL: str = "wss://api.mainnet-beta.solana.com"

# Rate-limiting: public RPC allows ~40 req/s; paid providers allow more
RPC_REQUESTS_PER_SECOND: int = 10
RPC_BATCH_SIZE: int = 20

# Solana slot time ≈ 400ms, so 150 slots ≈ 1 minute
SLOTS_PER_MINUTE: int = 150
