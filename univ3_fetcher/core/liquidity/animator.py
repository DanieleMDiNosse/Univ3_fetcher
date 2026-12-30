"""Build Uniswap v3 liquidity profiles from tick snapshots or a local CSV pair."""

from __future__ import annotations

import os
import shutil
import re
import json
import time
import pathlib
from typing import List, Dict, Optional, Tuple, Any

import requests
import threading
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from tqdm import tqdm
from matplotlib.animation import FuncAnimation, PillowWriter
import yaml
from requests.adapters import HTTPAdapter

from univ3_fetcher.core.providers import gateway_headers
from univ3_fetcher.core.utils import POOL_METADATA, find_pair_name, token_decimals_for_pair


# ============== CONFIG ==============

LIQUIDITY_CONFIG_PATH = os.environ.get("LIQUIDITY_CONFIG_PATH", "liquidity_config.yml")

def _coerce_timestamp(value: Any) -> int:
    """Convert ISO string / int-like inputs into unix seconds."""
    if value is None:
        raise ValueError("Timestamp value cannot be None.")
    if isinstance(value, (int, float, np.integer, np.floating)):
        return int(value)
    if isinstance(value, str):
        s = value.strip()
        if s.lstrip("-").isdigit():
            return int(s)
        return int(pd.to_datetime(s, utc=True).timestamp())
    return int(pd.to_datetime(value, utc=True).timestamp())

def load_run_config() -> Dict[str, Any]:
    """
    Load configuration from YAML. No defaults are applied — the file must exist
    and contain all required keys.
    """
    cfg_path = pathlib.Path(os.getenv("LIQUIDITY_CONFIG_PATH", LIQUIDITY_CONFIG_PATH))
    if not cfg_path.exists():
        raise FileNotFoundError(
            f"Config file not found: {cfg_path}. Set LIQUIDITY_CONFIG_PATH or create the file."
        )

    with open(cfg_path, "r") as fh:
        loaded = yaml.safe_load(fh)
    if not isinstance(loaded, dict) or not loaded:
        raise ValueError("Configuration file is empty or invalid YAML mapping.")

    # Determine which keys are required conditionally
    base_required = {
        "pool_id", "use_subgraph",
        "start_ts", "end_ts", "step_seconds",
        "xlog",
        "max_ticks_per_snapshot", "anim_fps", "out_gif", "title_prefix",
        "graphql_delay_sec", "out_dir",
        "avg_block_time_sec", "rpc_retries", "rpc_backoff_base",
        # Speed knobs
        "concurrent_blocks", "tick_pagination_page", "use_cursor_pagination",
        "tick_window", "save_liquidity_gross",
    }
    if "use_subgraph" not in loaded:
        raise KeyError("Missing required config key: use_subgraph")
    if not isinstance(loaded["use_subgraph"], bool):
        raise ValueError("use_subgraph must be a YAML boolean")
    use_subgraph_flag = loaded["use_subgraph"]
    if use_subgraph_flag and not loaded.get("eth_rpc_url"):
        loaded["eth_rpc_url"] = os.environ.get("ETH_RPC_URL", "").strip()
        if not loaded["eth_rpc_url"]:
            raise ValueError("Set ETH_RPC_URL or eth_rpc_url for online snapshots")
    mode_required = {"subgraph", "eth_rpc_url"} if use_subgraph_flag else {"csv_ticks", "csv_pools"}
    required_keys = base_required | mode_required

    missing = sorted(k for k in required_keys if k not in loaded)
    if missing:
        raise KeyError(f"Missing required config keys: {', '.join(missing)}")

    cfg = dict(loaded)

    # Normalize/validate values
    # pool_id can be parsed unexpectedly; normalize to lowercase hex string
    pool_id = cfg["pool_id"]
    if isinstance(pool_id, int):
        cfg["pool_id"] = "0x" + format(pool_id, "040x")
    elif isinstance(pool_id, str):
        s = pool_id.strip().lower()
        if s.startswith("0x"):
            s = s[2:]
        if len(s) != 40 or any(c not in "0123456789abcdef" for c in s):
            raise ValueError("Invalid pool_id format; expected 0x-prefixed 20-byte hex string.")
        cfg["pool_id"] = "0x" + s

    cfg["start_ts"] = _coerce_timestamp(cfg["start_ts"])
    cfg["end_ts"] = _coerce_timestamp(cfg["end_ts"])
    if cfg["end_ts"] <= cfg["start_ts"]:
        raise ValueError("end_ts must be greater than start_ts")

    cfg["step_seconds"] = int(cfg["step_seconds"])
    cfg["use_subgraph"] = bool(cfg["use_subgraph"])
    cfg["max_ticks_per_snapshot"] = int(cfg["max_ticks_per_snapshot"])
    cfg["anim_fps"] = int(cfg["anim_fps"])
    cfg["graphql_delay_sec"] = float(cfg["graphql_delay_sec"])
    cfg["avg_block_time_sec"] = float(cfg["avg_block_time_sec"])
    cfg["rpc_retries"] = int(cfg["rpc_retries"])
    cfg["rpc_backoff_base"] = float(cfg["rpc_backoff_base"])
    cfg["concurrent_blocks"] = int(cfg["concurrent_blocks"])
    cfg["tick_pagination_page"] = int(cfg["tick_pagination_page"])
    cfg["use_cursor_pagination"] = bool(cfg["use_cursor_pagination"])
    if cfg["tick_window"] is not None:
        cfg["tick_window"] = int(cfg["tick_window"])
    cfg["save_liquidity_gross"] = bool(cfg["save_liquidity_gross"])

    for key in ("step_seconds", "anim_fps", "rpc_retries", "concurrent_blocks", "tick_pagination_page"):
        if cfg[key] <= 0:
            raise ValueError(f"{key} must be positive")
    if cfg["tick_window"] is not None and cfg["tick_window"] < 0:
        raise ValueError("tick_window must be nonnegative")

    # Normalize CSV paths if in CSV mode: resolve relative to config file directory
    if not cfg["use_subgraph"]:
        cfg_dir = cfg_path.parent.resolve()
        for key in ("csv_ticks", "csv_pools"):
            p = pathlib.Path(str(cfg[key]))
            if not p.is_absolute():
                p = (cfg_dir / p).resolve()
            cfg[key] = str(p)
            if not p.exists():
                raise FileNotFoundError(f"CSV path not found for {key}: {p}")
    return cfg

def _configure() -> None:
    """Resolve run settings only when invoked, not on package import."""
    global RUN_CONFIG, POOL_ID, USE_SUBGRAPH, SUBGRAPH, ETH_RPC_URL
    global START_TIMESTAMP, END_TIMESTAMP, STEP_SECONDS, CSV_TICKS, CSV_POOLS
    global XLOG, PRICE_MIN, PRICE_MAX, MAX_TICKS_PER_SNAPSHOT, ANIM_FPS
    global OUT_GIF, TITLE_PREFIX, GRAPHQL_DELAY_SEC, OUT_DIR, RUN_NAME
    global RUN_DIR, TICKS_DIR, MANIFEST_PATH, META_PATH, AVG_BLOCK_TIME_SEC
    global RPC_RETRIES, RPC_BACKOFF_BASE, CONCURRENT_BLOCKS, TICK_PAGE_SIZE, USE_CURSOR_PAGINATION
    global TICK_WINDOW, SAVE_LIQUIDITY_GROSS

    RUN_CONFIG = load_run_config()

    # Uniswap v3 pool address (lowercase, no checksum). Default: USDC/WETH 5 bps (0x88e6…)
    POOL_ID = str(RUN_CONFIG["pool_id"]).strip().lower()

    # Choose data source:
    USE_SUBGRAPH = bool(RUN_CONFIG["use_subgraph"])

    # GraphQL endpoint for Uniswap v3 subgraph (only when USE_SUBGRAPH=True)
    # Note: load_run_config() validates this is present when USE_SUBGRAPH=True
    SUBGRAPH = RUN_CONFIG.get("subgraph", "")

    # Ethereum mainnet RPC for block-by-timestamp lookups (only when USE_SUBGRAPH=True)
    # Note: load_run_config() validates this is present when USE_SUBGRAPH=True
    ETH_RPC_URL = RUN_CONFIG.get("eth_rpc_url", "")

    # Sampling strategy (UTC)
    START_TIMESTAMP = RUN_CONFIG["start_ts"]   # inclusive
    END_TIMESTAMP   = RUN_CONFIG["end_ts"]     # exclusive
    STEP_SECONDS    = RUN_CONFIG["step_seconds"]  # sample cadence, seconds

    # If USE_SUBGRAPH = False, point to CSVs you prepared:
    # - ticks file (long form): columns ['t','block','tickIdx','liquidityNet']
    # - pool state file: columns ['t','block','tick','liquidity']
    CSV_TICKS = RUN_CONFIG.get("csv_ticks", "")
    CSV_POOLS = RUN_CONFIG.get("csv_pools", "")

    # Plot controls
    XLOG = bool(RUN_CONFIG["xlog"])
    PRICE_MIN = None
    PRICE_MAX = None
    MAX_TICKS_PER_SNAPSHOT = RUN_CONFIG["max_ticks_per_snapshot"]
    ANIM_FPS = RUN_CONFIG["anim_fps"]
    OUT_GIF = RUN_CONFIG["out_gif"]
    TITLE_PREFIX = RUN_CONFIG["title_prefix"]

    # polite delay between GraphQL calls (helps avoid rate limits)
    GRAPHQL_DELAY_SEC = RUN_CONFIG["graphql_delay_sec"]

    # checkpointing
    OUT_DIR = pathlib.Path(str(RUN_CONFIG["out_dir"])).expanduser()
    # Stable run directory per pool to allow reusing previously fetched snapshots
    # even when the time window changes in the config.
    RUN_NAME = f"pool_{POOL_ID}"
    RUN_DIR = OUT_DIR / RUN_NAME
    TICKS_DIR = RUN_DIR / "ticks"
    MANIFEST_PATH = RUN_DIR / "manifest.csv"
    META_PATH = RUN_DIR / "meta.json"

    # Block resolution tuning
    AVG_BLOCK_TIME_SEC = RUN_CONFIG["avg_block_time_sec"]  # heuristic
    RPC_RETRIES = RUN_CONFIG["rpc_retries"]
    RPC_BACKOFF_BASE = RUN_CONFIG["rpc_backoff_base"]  # seconds

    # Speed knobs (derived)
    CONCURRENT_BLOCKS = int(RUN_CONFIG.get("concurrent_blocks", 6))
    TICK_PAGE_SIZE = int(RUN_CONFIG.get("tick_pagination_page", 1000))
    USE_CURSOR_PAGINATION = bool(RUN_CONFIG.get("use_cursor_pagination", True))
    TICK_WINDOW = RUN_CONFIG.get("tick_window")
    SAVE_LIQUIDITY_GROSS = bool(RUN_CONFIG.get("save_liquidity_gross", False))
DEFAULT_TICK_BUFFER = 2000

# ============== HELPERS ==============

def _ensure_dirs() -> None:
    RUN_DIR.mkdir(parents=True, exist_ok=True)
    TICKS_DIR.mkdir(parents=True, exist_ok=True)

_SESSION_LOCAL = threading.local()
_RPC_SESSION_LOCAL = threading.local()

def _get_session() -> requests.Session:
    s = getattr(_SESSION_LOCAL, "session", None)
    if s is None:
        s = requests.Session()
        adapter = HTTPAdapter(pool_connections=32, pool_maxsize=32)
        s.mount("http://", adapter)
        s.mount("https://", adapter)
        _SESSION_LOCAL.session = s
    return s


def _get_rpc_session() -> requests.Session:
    s = getattr(_RPC_SESSION_LOCAL, "session", None)
    if s is None:
        s = requests.Session()
        adapter = HTTPAdapter(pool_connections=32, pool_maxsize=32)
        s.mount("http://", adapter)
        s.mount("https://", adapter)
        _RPC_SESSION_LOCAL.session = s
    return s

def _graphql(endpoint: str, query: str, variables: Optional[dict] = None,
             retries: int = 4, backoff: float = 0.75, timeout: float = 45.0) -> dict:
    """
    Minimal GraphQL client with retries/backoff on HTTP errors and Graph errors.
    """
    payload = {"query": query, "variables": variables or {}}
    for attempt in range(retries):
        try:
            r = _get_session().post(endpoint, json=payload, timeout=timeout,
                                    headers=gateway_headers(endpoint), allow_redirects=False)
            r.raise_for_status()
            data = r.json()
            if "errors" in data:
                if attempt < retries - 1:
                    time.sleep(backoff * (2 ** attempt))
                    continue
                raise RuntimeError("GraphQL returned errors")
            return data["data"]
        except requests.RequestException:
            if attempt < retries - 1:
                time.sleep(backoff * (2 ** attempt))
                continue
            raise RuntimeError("GraphQL transport failure") from None
        finally:
            if GRAPHQL_DELAY_SEC:
                time.sleep(GRAPHQL_DELAY_SEC)

# -------- JSON-RPC with retries/backoff --------

def _rpc(method: str, params: list, timeout: float = 45.0) -> Any:
    if not ETH_RPC_URL:
        raise RuntimeError("ETH_RPC_URL is not set. Export an Ethereum mainnet RPC endpoint.")
    body = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    last_exc = None
    for attempt in range(RPC_RETRIES):
        try:
            r = _get_rpc_session().post(ETH_RPC_URL, json=body, timeout=timeout)
            r.raise_for_status()
            j = r.json()
            if "error" in j:
                raise RuntimeError(f"RPC error: {j['error']}")
            return j["result"]
        except Exception as e:
            last_exc = e
            time.sleep(RPC_BACKOFF_BASE * (2 ** attempt))
    raise RuntimeError(f"RPC failed after {RPC_RETRIES} attempts: {type(last_exc).__name__}") from None

def _get_block_by_number(n: int) -> Dict[str, Any]:
    res = _rpc("eth_getBlockByNumber", [hex(n), False])
    if not res:
        raise RuntimeError(f"Block {n} not found")
    return res

def _get_latest_block_number_and_ts() -> Tuple[int, int]:
    n_hex = _rpc("eth_blockNumber", [])
    n = int(n_hex, 16)
    blk = _get_block_by_number(n)
    return n, int(blk["timestamp"], 16)

def _get_genesis_timestamp() -> int:
    b0 = _rpc("eth_getBlockByNumber", ["0x0", False])
    return int(b0["timestamp"], 16)

def _first_block_binary(ts: int, lo: int, hi: int) -> int:
    """First block with timestamp >= ts within [lo, hi] inclusive/exclusive."""
    while lo < hi:
        mid = (lo + hi) // 2
        t_mid = int(_get_block_by_number(mid)["timestamp"], 16)
        if t_mid >= ts:
            hi = mid
        else:
            lo = mid + 1
    return lo

def fetch_block_by_timestamp(ts: int, hint_block: Optional[int] = None,
                             latest_info: Optional[Tuple[int,int]] = None) -> int:
    """
    Return the last block at or before ts; never sample future state.
    """
    latest_num, latest_ts = latest_info if latest_info else _get_latest_block_number_and_ts()

    if ts < _get_genesis_timestamp() or ts > latest_ts:
        raise ValueError("Timestamp outside available chain history")

    # Use a direct binary search without complex heuristics for robustness
    return _first_block_binary(ts + 1, 0, latest_num + 1) - 1

# -------- Uniswap v3 subgraph queries --------

def fetch_pool_state_at_block(pool_id: str, block_number: Optional[int] = None) -> Optional[dict]:
    """
    Fetch pool state at a specific block: tick, liquidity, sqrtPrice, token meta.
    If block_number is None, fetches from the latest block.
    Returns None if the pool doesn't exist at that block.
    """
    if block_number is not None:
        q = """
        query($id: ID!, $block: Block_height) {
          pool(id: $id, block: $block) {
            id
            tick
            liquidity
            sqrtPrice
            token0 { id symbol decimals }
            token1 { id symbol decimals }
          }
        }
        """
        vars_ = {"id": pool_id, "block": {"number": block_number}}
    else:
        q = """
        query($id: ID!) {
          pool(id: $id) {
            id
            tick
            liquidity
            sqrtPrice
            token0 { id symbol decimals }
            token1 { id symbol decimals }
          }
        }
        """
        vars_ = {"id": pool_id}
    data = _graphql(SUBGRAPH, q, vars_)
    return data.get("pool")

def fetch_ticks_at_block(pool_id: str, block_number: int,
                         lower_tick: Optional[int] = None,
                         upper_tick: Optional[int] = None) -> pd.DataFrame:
    """
    Fetch initialized ticks at a specific block using cursor pagination on tickIdx.
    Optionally restrict to a window [lower_tick, upper_tick].
    Returns a sorted DataFrame with big-int friendly dtypes.
    """
    rows: list[dict[str, int]] = []

    after: Optional[int] = None
    lower = int(lower_tick) if lower_tick is not None else None
    upper = int(upper_tick) if upper_tick is not None else None

    while True:
        # Build the where clause dynamically
        where_parts = ["pool: $pool", "liquidityGross_gt: \"0\""]
        if after is not None:
            where_parts.append("tickIdx_gt: $after")
        if lower is not None:
            where_parts.append("tickIdx_gte: $lower")
        if upper is not None:
            where_parts.append("tickIdx_lte: $upper")
        where_expr = ", ".join(where_parts)

        bounds = {name: str(value) for name, value in
                  (("after", after), ("lower", lower), ("upper", upper)) if value is not None}
        declarations = "".join(f", ${name}: BigInt!" for name in bounds)
        fields = "tickIdx liquidityNet" + (" liquidityGross" if SAVE_LIQUIDITY_GROSS else "")

        q = f"""
        query($pool: String!, $block: Block_height, $n: Int!{declarations}) {{
          ticks(first: $n, orderBy: tickIdx, orderDirection: asc,
                where: {{ {where_expr} }}, block: $block) {{
            {fields}
          }}
        }}
        """
        vars_ = {
            "pool": pool_id,
            "block": {"number": block_number},
            "n": TICK_PAGE_SIZE,
            **bounds,
        }
        data = _graphql(SUBGRAPH, q, vars_)
        chunk = data.get("ticks", [])
        if not chunk:
            break
        for t in chunk:
            item = {
                "tickIdx": int(t["tickIdx"]),
                "liquidityNet": int(t["liquidityNet"]),
            }
            if SAVE_LIQUIDITY_GROSS and "liquidityGross" in t:
                item["liquidityGross"] = int(t["liquidityGross"])
            rows.append(item)

        after = int(chunk[-1]["tickIdx"])
        if MAX_TICKS_PER_SNAPSHOT and len(rows) > MAX_TICKS_PER_SNAPSHOT:
            raise ValueError("Tick limit exceeded; refusing a partial profile")
        if len(chunk) < TICK_PAGE_SIZE:
            break

    if not rows:
        cols = ["tickIdx", "liquidityNet"]
        if SAVE_LIQUIDITY_GROSS:
            cols.append("liquidityGross")
        return pd.DataFrame(columns=cols)

    df = pd.DataFrame(rows).sort_values("tickIdx").reset_index(drop=True)
    df["liquidityNet"] = df["liquidityNet"].astype(object)
    if SAVE_LIQUIDITY_GROSS and "liquidityGross" in df.columns:
        df["liquidityGross"] = df["liquidityGross"].astype(object)
    return df


def _fetch_event_timestamps(entity: str, pool_id: str, start_ts: int, end_ts: int,
                            page: int = 1000) -> List[int]:
    """
    Fetch timestamps for a specific event type (mints/burns) ordered ascending.
    """
    rows: list[int] = []
    while start_ts < end_ts:
        q = f"""
        query($pool: String!, $start: BigInt!, $end: BigInt!, $n: Int!) {{
          {entity}(first: $n, orderBy: timestamp, orderDirection: asc,
                  where: {{pool: $pool, timestamp_gte: $start, timestamp_lt: $end}}) {{
            timestamp
          }}
        }}
        """
        variables = {"pool": pool_id, "start": str(start_ts), "end": str(end_ts), "n": page}
        chunk = _graphql(SUBGRAPH, q, variables)[entity]
        rows.extend(int(item["timestamp"]) for item in chunk)
        if len(chunk) < page:
            break
        # Only distinct timestamps matter for deciding when to refresh snapshots.
        start_ts = rows[-1] + 1
    return rows


def fetch_mint_burn_timestamps(pool_id: str, start_ts: int, end_ts: int) -> List[int]:
    """
    Return sorted unique timestamps for Mint and Burn events within [start_ts, end_ts).
    """
    if start_ts >= end_ts:
        return []
    mints = _fetch_event_timestamps("mints", pool_id, start_ts, end_ts)
    burns = _fetch_event_timestamps("burns", pool_id, start_ts, end_ts)
    return sorted(set(mints + burns))

# -------- Parsing / big-int utilities --------

_INT_RE = re.compile(r"^[\+\-]?\d+$")

def to_bigint(val: Any) -> int:
    """
    Convert various representations to Python int (big-int).
    Accepts int/np.int, strings with optional sign and commas/spaces.
    """
    if isinstance(val, (int, np.integer)):
        return int(val)
    if pd.isna(val):
        return 0
    s = str(val).strip()
    if s == "":
        return 0
    s = s.replace(",", "")  # remove thousand separators if any
    # sometimes CSV/object columns carry stray plus signs or whitespace
    if not _INT_RE.match(s):
        # last resort: strip all spaces and re-check
        s2 = s.replace(" ", "")
        if not _INT_RE.match(s2):
            raise ValueError(f"Non-integer liquidity value: {val!r}")
        s = s2
    return int(s)

def bigint_cumsum(arr_obj: np.ndarray) -> np.ndarray:
    """Cumulative sum over Python big-ints (dtype=object)."""
    out = np.empty(len(arr_obj), dtype=object)
    total = 0
    for i, v in enumerate(arr_obj):
        total += to_bigint(v)
        out[i] = total
    return out

def bigint_to_float_clipped(arr_obj: np.ndarray, clip: float = 1e308) -> np.ndarray:
    """Convert big-int array to float64 with clipping to avoid OverflowError."""
    out = np.empty(len(arr_obj), dtype=np.float64)
    for i, v in enumerate(arr_obj):
        x = to_bigint(v)
        if x > clip:
            out[i] = clip
        elif x < -clip:
            out[i] = -clip
        else:
            out[i] = float(x)
    return out

# -------- Liquidity profile construction (big-int safe) --------

def tick_to_price(tick: int, decimals0: int, decimals1: int, invert: bool = False) -> float:
    """Convert a Uniswap v3 tick to token1/token0 price using pool decimals."""
    dec_scale = 10 ** (decimals0 - decimals1)
    price = (1.0001 ** float(tick)) * dec_scale
    if invert:
        if price == 0:
            return float("inf")
        return 1.0 / price
    return price

def ticks_to_profile(df_ticks: pd.DataFrame,
                     pool_tick: int,
                     pool_liquidity: int,
                     decimals0: int,
                     decimals1: int,
                     bounds: Optional[Tuple[int, int]] = None) -> Tuple[np.ndarray, np.ndarray]:
    """
    Build price edges and active liquidity (L) per interval.
    Returns (price_edges[], L_values[]).
    Uses Python big-ints for accumulation; converts to float (clipped) for plotting.
    """
    # A bounded query omits lower initialized ticks. Anchor the unknown
    # baseline at the observed active liquidity, including the current tick.
    if to_bigint(pool_liquidity) < 0:
        raise ValueError("Invalid snapshot: negative pool liquidity")
    if df_ticks.empty:
        lower, upper = bounds or (pool_tick, pool_tick)
        return (np.array([tick_to_price(t, decimals0, decimals1)
                          for t in (lower, upper + 1)]),
                bigint_to_float_clipped([pool_liquidity]))
    if df_ticks.tickIdx.duplicated().any() or df_ticks.liquidityNet.isna().any():
        raise ValueError("Invalid snapshot: duplicate tick or missing liquidityNet")
    ordered = df_ticks.sort_values("tickIdx")
    ticks = ordered["tickIdx"].to_numpy(dtype=np.int64)
    running = bigint_cumsum(ordered["liquidityNet"].to_numpy(dtype=object))
    idx = np.searchsorted(ticks, pool_tick, side="right") - 1
    baseline = to_bigint(pool_liquidity) - (running[idx] if idx >= 0 else 0)
    running = running + baseline
    lower, upper = bounds or (ticks[0], ticks[-1])
    if lower < ticks[0]:
        ticks = np.insert(ticks, 0, lower)
        running = np.insert(running, 0, baseline)
    if any(value < 0 for value in running):
        raise ValueError("Invalid snapshot: negative active liquidity")
    tick_edges = np.append(ticks, upper + 1)

    # Map tick edges to price edges: price(token1 per token0) = 1.0001^tick * 10^(dec0-dec1)
    dec_scale = 10 ** (decimals0 - decimals1)
    price_edges = (1.0001 ** tick_edges.astype(np.float64)) * dec_scale

    # Convert big-int running liquidity to float for plotting (clipped)
    L_values = bigint_to_float_clipped(running)

    # Keep only positive prices
    mask = np.isfinite(price_edges) & (price_edges > 0)
    price_edges = price_edges[mask]
    L_values = L_values[:len(price_edges)-1]  # one less than edges
    return price_edges, L_values

def frame_plot(ax, price_edges, L_values, title, xlog=True, pmin=None, pmax=None):
    ax.clear()
    ax.stairs(L_values, price_edges)  # len(values) = len(edges) - 1
    ax.set_title(title)
    ax.set_xlabel("Price (token1 per token0)")
    ax.set_ylabel("Active Liquidity (L)")
    if xlog:
        ax.set_xscale("log")
    if pmin is not None and pmax is not None and pmax > pmin:
        ax.set_xlim(pmin, pmax)
    # ax.grid(True, which="both", alpha=0.3)

# -------- Checkpointing helpers --------

def ticks_path(block: int) -> pathlib.Path:
    return TICKS_DIR / f"ticks_{block}.parquet"


def _legacy_ticks_path(block: int) -> pathlib.Path:
    return TICKS_DIR / f"ticks_{block}.csv"


def _prepare_ticks_df_for_storage(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    for col in ("liquidityNet", "liquidityGross"):
        if col in out.columns:
            out[col] = out[col].astype("string")
    return out


def _ensure_parquet_ticks(block: int) -> pathlib.Path:
    path = ticks_path(block)
    if path.exists():
        return path
    legacy_path = _legacy_ticks_path(block)
    if not legacy_path.exists():
        return path
    legacy_df = pd.read_csv(legacy_path, dtype={"tickIdx": np.int64})
    save_df = _prepare_ticks_df_for_storage(legacy_df)
    try:
        save_df.to_parquet(path, index=False)
    except ImportError as exc:
        raise ImportError(
            "Converting legacy tick snapshots requires the 'pyarrow' package. "
            "Install it with 'pip install pyarrow'."
        ) from exc
    return path

def save_manifest(df: pd.DataFrame) -> None:
    df.to_csv(MANIFEST_PATH, index=False)

def save_meta_once(meta: Dict[str, Any]) -> None:
    if not META_PATH.exists():
        with open(META_PATH, "w") as f:
            json.dump(meta, f, indent=2)

def load_meta() -> Optional[Dict[str, Any]]:
    if META_PATH.exists():
        with open(META_PATH, "r") as f:
            return json.load(f)
    return None

# -------- Block resolution with progress + checkpoints --------

def _initial_manifest(ts_list: List[int]) -> pd.DataFrame:
    df = pd.DataFrame({"t": ts_list})
    df.insert(0, "idx", np.arange(len(df), dtype=int))
    df["block"] = np.nan
    df["status"] = "pending"
    df["pool_tick"] = np.nan
    df["pool_liquidity"] = pd.Series(index=df.index, dtype="string")
    df["error"] = ""
    return df

def resolve_blocks_incremental(df: pd.DataFrame) -> pd.DataFrame:
    """
    Fill 'block' for rows where it's NaN, with a progress bar and on-disk checkpoints.
    Uses previous resolved block as a hint to accelerate subsequent lookups.
    """
    latest_num, latest_ts = _get_latest_block_number_and_ts()

    df.sort_values("t", inplace=True)
    hint_block: Optional[int] = None

    mask_missing = df["block"].isna()
    to_resolve_idx = df.index[mask_missing].tolist()

    pbar = tqdm(total=len(to_resolve_idx), desc="Resolving target blocks")
    for ridx in to_resolve_idx:
        ts = int(df.at[ridx, "t"])
        try:
            b = fetch_block_by_timestamp(ts, hint_block=hint_block, latest_info=(latest_num, latest_ts))
            df.at[ridx, "block"] = int(b)
            hint_block = int(b)
            df.at[ridx, "status"] = "pending"
            df.at[ridx, "error"] = ""
        except Exception as e:
            df.at[ridx, "error"] = f"block_resolve: {type(e).__name__}"
        finally:
            save_manifest(df)
            pbar.update(1)
    pbar.close()
    return df

# ============== MAIN FLOW (fetching & GIF) ==============

def build_or_load_manifest() -> pd.DataFrame:
    """
    Create or load the manifest (targets + status). On first run, resolves target
    blocks with a progress bar and writes manifest incrementally.
    """
    _ensure_dirs()
    # Desired timestamps for this run
    if END_TIMESTAMP <= START_TIMESTAMP:
        raise ValueError("END_TIMESTAMP must be greater than START_TIMESTAMP")
    ts_list = list(range(int(START_TIMESTAMP), int(END_TIMESTAMP), int(STEP_SECONDS)))
    if not ts_list:
        raise ValueError("No timestamps generated. Check START/END/STEP.")

    if MANIFEST_PATH.exists():
        # Load previous work and merge with current target window; reuse completed rows
        df_prev = pd.read_csv(MANIFEST_PATH, dtype={"pool_liquidity": "string", "error": "string"})
        for col, default in [
            ("block", np.nan),
            ("status", "pending"),
            ("pool_tick", np.nan),
            ("pool_liquidity", np.nan),
            ("error", ""),
        ]:
            if col not in df_prev.columns:
                df_prev[col] = default

        wanted = set(ts_list)
        have = set(int(x) for x in df_prev["t"].astype(int).tolist())
        keep_mask = df_prev["t"].astype(int).isin(ts_list)
        df_keep = df_prev.loc[keep_mask].copy()

        missing_ts = sorted(wanted - have)
        if missing_ts:
            df_new = _initial_manifest(missing_ts)
            df = pd.concat([df_keep, df_new], ignore_index=True)
        else:
            df = df_keep

        # Sort and reset idx monotonically
        df = df.sort_values("t").reset_index(drop=True)
        # Remove existing idx column if it exists, then insert a new one
        if "idx" in df.columns:
            df = df.drop(columns=["idx"])
        df.insert(0, "idx", np.arange(len(df), dtype=int))
    else:
        print(f"Sampling blocks every {STEP_SECONDS}s from {START_TIMESTAMP} to {END_TIMESTAMP} …")
        df = _initial_manifest(ts_list)

    save_manifest(df)
    # Resolve missing blocks only (idempotent)
    df = resolve_blocks_incremental(df)
    return df

def fetch_and_checkpoint(pool_id: str) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """
    Fetch missing frames as per manifest, writing per-block tick Parquet files and pool info.
    Respects prior progress and resumes. Returns the updated manifest and meta dict.
    """
    if not ETH_RPC_URL:
        raise RuntimeError("ETH_RPC_URL is required when USE_SUBGRAPH=True. Please export it.")

    df = build_or_load_manifest()
    meta: Optional[Dict[str, Any]] = load_meta()

    df_ok = df[~df["block"].isna()].copy()
    if df_ok.empty:
        raise RuntimeError("No resolvable blocks found in manifest (block column is NaN).")

    from concurrent.futures import ThreadPoolExecutor, as_completed

    # Phase 1: ensure pool_tick and pool_liquidity populated for all rows
    missing_state_idx = df_ok.index[
        df_ok["pool_tick"].isna() | df_ok["pool_liquidity"].isna()
    ].tolist()

    if missing_state_idx:
        pbar_state = tqdm(total=len(missing_state_idx), desc="Fetching pool states")
        with ThreadPoolExecutor(max_workers=CONCURRENT_BLOCKS) as ex:
            futs = {
                ex.submit(
                    fetch_pool_state_at_block,
                    pool_id,
                    int(df_ok.loc[ridx, "block"]),
                ): ridx
                for ridx in missing_state_idx
            }

            for fut in as_completed(futs):
                ridx = futs[fut]
                blk = int(df.loc[ridx, "block"])
                try:
                    pool = fut.result()
                    if not pool:
                        df.loc[ridx, "error"] = f"pool_state: not found at block {blk}"
                    else:
                        tick_val = pool.get("tick")
                        df.loc[ridx, "pool_tick"] = int(tick_val) if tick_val is not None else np.nan
                        liq_val = pool.get("liquidity")
                        df.loc[ridx, "pool_liquidity"] = str(int(liq_val)) if liq_val is not None else pd.NA
                        df.loc[ridx, "error"] = ""
                        if meta is None:
                            meta = {
                                "decimals0": int(pool["token0"]["decimals"]),
                                "decimals1": int(pool["token1"]["decimals"]),
                                "symbol0": pool["token0"]["symbol"],
                                "symbol1": pool["token1"]["symbol"],
                                "pool_id": pool_id,
                                "start_ts": START_TIMESTAMP,
                                "end_ts": END_TIMESTAMP,
                                "step_s": STEP_SECONDS,
                            }
                            save_meta_once(meta)
                except Exception as e:
                    df.loc[ridx, "error"] = f"pool_state: {type(e).__name__}"
                finally:
                    save_manifest(df)
                    pbar_state.update(1)
        pbar_state.close()

    df_state = df[~df["block"].isna() & df["pool_tick"].notna() & df["pool_liquidity"].notna()].copy()
    if df_state.empty:
        raise RuntimeError(
            "Unable to determine pool ticks for the requested window. "
            f"See manifest at {MANIFEST_PATH} for errors."
        )

    tick_buffer = TICK_WINDOW or DEFAULT_TICK_BUFFER
    min_tick = int(df_state["pool_tick"].min())
    max_tick = int(df_state["pool_tick"].max())
    global_lower_tick = min_tick - tick_buffer
    global_upper_tick = max_tick + tick_buffer
    print(f"Observed tick range over window: [{min_tick}, {max_tick}]")
    print(f"Using global tick bounds: [{global_lower_tick}, {global_upper_tick}] (buffer={tick_buffer})")

    global TICKS_DIR
    TICKS_DIR = RUN_DIR / "ticks" / f"{global_lower_tick}_{global_upper_tick}_{int(SAVE_LIQUIDITY_GROSS)}"
    TICKS_DIR.mkdir(parents=True, exist_ok=True)
    df_state_sorted = df_state.sort_values("t")
    event_ts = fetch_mint_burn_timestamps(pool_id, START_TIMESTAMP, END_TIMESTAMP)
    if event_ts:
        print(f"Mint/Burn events in window: {len(event_ts)}")

    rep_plan: list[tuple[int, int]] = []
    reuse_plan: list[tuple[int, int, int]] = []

    event_idx = 0
    last_event_ts: Optional[int] = None
    last_rep_block: Optional[int] = None
    last_rep_time = START_TIMESTAMP - 1

    for ridx, row in df_state_sorted.iterrows():
        t = int(row["t"])
        blk = int(row["block"])
        tpath = _ensure_parquet_ticks(blk)

        while event_idx < len(event_ts) and event_ts[event_idx] <= t:
            last_event_ts = event_ts[event_idx]
            event_idx += 1

        if tpath.exists():
            df.loc[ridx, "status"] = "done"
            df.loc[ridx, "error"] = ""
            last_rep_block = blk
            last_rep_time = t
            continue

        needs_rep = False
        if last_rep_block is None:
            needs_rep = True
        elif last_event_ts is not None and last_event_ts > last_rep_time:
            needs_rep = True

        if needs_rep:
            rep_plan.append((ridx, blk))
            last_rep_block = blk
            last_rep_time = t
        else:
            reuse_plan.append((ridx, blk, last_rep_block))

    if rep_plan or reuse_plan:
        save_manifest(df)

    print(f"Tick snapshots to fetch: {len(rep_plan)} | to reuse: {len(reuse_plan)}")

    if rep_plan:
        pbar_fetch = tqdm(total=len(rep_plan), desc="Fetching tick data (event-driven)")
        with ThreadPoolExecutor(max_workers=CONCURRENT_BLOCKS) as ex:
            futs = {
                ex.submit(
                    fetch_ticks_at_block,
                    pool_id,
                    blk,
                    global_lower_tick,
                    global_upper_tick,
                ): (ridx, blk)
                for ridx, blk in rep_plan
            }

            for fut in as_completed(futs):
                ridx, blk = futs[fut]
                tpath = ticks_path(blk)
                try:
                    ticks_df = fut.result()
                    save_df = _prepare_ticks_df_for_storage(ticks_df)
                    try:
                        save_df.to_parquet(tpath, index=False)
                    except ImportError as exc:
                        raise ImportError(
                            "Writing tick snapshots requires the 'pyarrow' package. "
                            "Install it with 'pip install pyarrow'."
                        ) from exc
                    df.loc[ridx, "status"] = "done"
                    df.loc[ridx, "error"] = ""
                except Exception as e:
                    df.loc[ridx, "status"] = "error"
                    df.loc[ridx, "error"] = f"tick_fetch: {type(e).__name__}"
                finally:
                    save_manifest(df)
                    pbar_fetch.update(1)
        pbar_fetch.close()

    if reuse_plan:
        reused = 0
        for ridx, blk, src_blk in reuse_plan:
            if src_blk is None:
                continue
            src = _ensure_parquet_ticks(src_blk)
            dst = ticks_path(blk)

            if dst.exists():
                df.loc[ridx, "status"] = "done"
                df.loc[ridx, "error"] = ""
                continue

            if not src.exists():
                print(f"[warn] Cannot reuse ticks for block {blk}; source {src_blk} missing.")
                continue

            try:
                os.link(src, dst)
            except Exception:
                shutil.copy2(src, dst)

            df.loc[ridx, "status"] = "done"
            df.loc[ridx, "error"] = ""
            reused += 1
            save_manifest(df)

        if reused:
            print(f"Reused tick snapshots from previous blocks: {reused}")

    if meta is None:
        loaded = load_meta()
        if loaded:
            meta = loaded
        else:
            # Fallback: try to fetch pool metadata from the latest block
            # This can help if the pool didn't exist at the queried blocks
            print("Warning: No successful pool fetch at queried blocks. Attempting to fetch metadata from latest block...")
            try:
                latest_pool = fetch_pool_state_at_block(pool_id, block_number=None)
                if latest_pool is None:
                    raise RuntimeError(
                        f"Pool {pool_id} not found in subgraph. "
                        f"This could mean:\n"
                        f"  1. The pool ID is incorrect\n"
                        f"  2. The subgraph endpoint is wrong\n"
                        f"  3. The pool doesn't exist\n"
                        f"Please check your configuration (pool_id, subgraph URL) and try again."
                    )
                meta = {
                    "decimals0": int(latest_pool["token0"]["decimals"]),
                    "decimals1": int(latest_pool["token1"]["decimals"]),
                    "symbol0": latest_pool["token0"]["symbol"],
                    "symbol1": latest_pool["token1"]["symbol"],
                    "pool_id": pool_id,
                    "start_ts": START_TIMESTAMP,
                    "end_ts": END_TIMESTAMP,
                    "step_s": STEP_SECONDS,
                    "note": "Metadata fetched from latest block (pool may not exist at queried blocks)"
                }
                save_meta_once(meta)
                print(f"Successfully fetched pool metadata from latest block: {latest_pool['token0']['symbol']}/{latest_pool['token1']['symbol']}")
            except Exception as e:
                error_details = type(e).__name__
                # Check if there are any error messages in the manifest
                error_rows = df[df["status"] == "error"]
                if not error_rows.empty:
                    sample_errors = error_rows["error"].head(3).tolist()
                    error_details += "\n\nSample errors from manifest:\n" + "\n".join(f"  - {err[:200]}" for err in sample_errors if err)
                raise RuntimeError(
                    f"Could not determine pool metadata (no successful pool fetch).\n\n"
                    f"Error: {error_details}\n\n"
                    f"Possible causes:\n"
                    f"  1. Pool {pool_id} doesn't exist at the queried blocks (blocks may be before pool creation)\n"
                    f"  2. Pool ID is incorrect\n"
                    f"  3. Subgraph endpoint is wrong or unavailable\n"
                    f"  4. Network/RPC issues\n\n"
                    f"Check the manifest file at {MANIFEST_PATH} for detailed error messages."
                )

    save_manifest(df)
    current_meta = {key: meta[key] for key in ("decimals0", "decimals1", "symbol0", "symbol1")}
    current_meta.update(pool_id=pool_id, start_ts=START_TIMESTAMP, end_ts=END_TIMESTAMP,
                        step_s=STEP_SECONDS, bounds=(global_lower_tick, global_upper_tick))
    META_PATH.write_text(json.dumps(current_meta, indent=2), encoding="utf-8")
    return df, current_meta

def load_snapshots_from_subgraph(pool_id: str) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """
    Build an in-memory frames dataframe using checkpointed files.
    Will attempt to fetch/checkpoint missing items first.
    """
    df_manifest, meta = fetch_and_checkpoint(pool_id)

    ok = df_manifest[df_manifest["status"] == "done"].copy()
    if len(ok) != len(df_manifest):
        raise RuntimeError("Snapshot series incomplete; check manifest and retry.")
    if ok.empty:
        raise RuntimeError("No successful snapshots found. Check manifest errors in run directory.")

    frames: list[dict[str, Any]] = []
    ok.sort_values("t", inplace=True)
    for _, row in ok.iterrows():
        blk = int(row["block"])
        t = int(row["t"])
        pool_tick = int(row["pool_tick"])
        pool_liq = int(row["pool_liquidity"])
        tpath = _ensure_parquet_ticks(blk)
        if not tpath.exists():
            raise FileNotFoundError(tpath)
        # Read ticks; don't force int64 for liquidityNet, parse later
        try:
            ticks_df = pd.read_parquet(tpath)
        except ImportError as exc:
            raise ImportError(
                "Reading tick snapshots requires the 'pyarrow' package. "
                "Install it with 'pip install pyarrow'."
            ) from exc
        for col in ("liquidityNet", "liquidityGross"):
            if col in ticks_df.columns:
                ticks_df[col] = ticks_df[col].astype(str)
        frames.append({
            "t": t,
            "block": blk,
            "pool_tick": pool_tick,
            "pool_liquidity": pool_liq,
            "ticks_df": ticks_df[["tickIdx","liquidityNet"]].sort_values("tickIdx").reset_index(drop=True)
        })

    return pd.DataFrame(frames), meta

def _csv_meta_from_utils(pool_id: str) -> Dict[str, Any]:
    """
    Derive token metadata for CSV-driven runs using utilities shared across the project.
    Unknown pools require explicit decimals to avoid silently mispricing them.
    """
    pair_name = find_pair_name(pool_id)
    decimals0, decimals1 = token_decimals_for_pair(pair_name)
    token_symbols: Tuple[str, str] = ("TOKEN0", "TOKEN1")

    if pair_name:
        pair_meta = POOL_METADATA.get(pair_name, {})
        tokens = pair_meta.get("tokens", ())
        if len(tokens) == 2:
            token_symbols = (tokens[0].upper(), tokens[1].upper())

    if decimals0 is None or decimals1 is None:
        cfg = globals().get("RUN_CONFIG", {})
        decimals0, decimals1 = cfg.get("decimals0"), cfg.get("decimals1")
        if any(type(x) is not int or not 0 <= x <= 255 for x in (decimals0, decimals1)):
            raise ValueError("Unknown CSV token units: configure decimals0 and decimals1")

    return {
        "decimals0": decimals0,
        "decimals1": decimals1,
        "symbol0": token_symbols[0],
        "symbol1": token_symbols[1],
        "pool_id": pool_id,
        "pair_name": pair_name,
    }

def _read_snapshot_csv(path, tick_column, liquidity_column):
    # Never infer floats for quantities that can exceed 64 bits. Validate
    # timestamp keys before filtering, then only require the selected window.
    columns = ["t", "block", tick_column, liquidity_column]
    frame = pd.read_csv(path, dtype="string", usecols=columns)
    for name in columns:
        values = frame[name].str.strip()
        if not values.str.fullmatch(_INT_RE, na=False).all():
            raise ValueError(f"Expected integer CSV values in {name}")
        frame[name] = values if name == liquidity_column else values.astype(np.int64)
        if name == "t":
            frame = frame[(frame.t >= START_TIMESTAMP) & (frame.t < END_TIMESTAMP)].copy()
    return frame


def load_snapshots_from_csv(pool_id: Optional[str] = None) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    ticks = _read_snapshot_csv(CSV_TICKS, "tickIdx", "liquidityNet")
    keys = ["t", "block"]
    pools = _read_snapshot_csv(CSV_POOLS, "tick", "liquidity").set_index(keys, verify_integrity=True)
    if ticks.duplicated(keys + ["tickIdx"]).any():
        raise ValueError("Duplicate tick within a CSV snapshot")
    groups = ticks.groupby(keys)
    if not groups.size().index.symmetric_difference(pools.index).empty:
        raise ValueError("Tick and pool snapshots must cover the same (t, block) pairs")
    frames = []
    for (t, blk), df_grp in groups:
        state = pools.loc[(t, blk)]
        frames.append({
            "t": int(t),
            "block": int(blk),
            "pool_tick": int(state["tick"]),
            "pool_liquidity": int(state["liquidity"]),
            "ticks_df": df_grp[["tickIdx","liquidityNet"]].sort_values("tickIdx").reset_index(drop=True)
        })
    meta = _csv_meta_from_utils(pool_id or POOL_ID)
    return pd.DataFrame(frames), meta

def main() -> None:
    _configure()
    _ensure_dirs()

    if USE_SUBGRAPH:
        frames_df, meta = load_snapshots_from_subgraph(POOL_ID)
    else:
        frames_df, meta = load_snapshots_from_csv(POOL_ID)

    if frames_df.empty:
        raise ValueError("No frames found in the selected window.")

    # Precompute profiles per frame (with a progress bar)
    profiles = []
    pbar = tqdm(total=len(frames_df), desc="Building profiles")
    pool_prices: list[float] = []
    for _, row in frames_df.iterrows():
        pool_price = tick_to_price(
            int(row["pool_tick"]),
            int(meta["decimals0"]),
            int(meta["decimals1"]),
        )
        spot_price = float(pool_price) if np.isfinite(pool_price) and pool_price > 0 else None
        if spot_price is not None:
            pool_prices.append(spot_price)
        pe, Lv = ticks_to_profile(
            row["ticks_df"],
            pool_tick=row["pool_tick"],
            pool_liquidity=row["pool_liquidity"],
            decimals0=meta["decimals0"],
            decimals1=meta["decimals1"],
            bounds=meta.get("bounds"),
        )
        profiles.append((int(row["t"]), int(row["block"]), pe, Lv, spot_price))
        pbar.update(1)
    pbar.close()

    # Determine sensible x-limits
    xmin = PRICE_MIN
    xmax = PRICE_MAX

    if (PRICE_MIN is None or PRICE_MAX is None) and pool_prices:
        derived_min = float(np.nanmin(pool_prices))
        derived_max = float(np.nanmax(pool_prices))
        if derived_min > 0 and derived_max > 0:
            if derived_min == derived_max:
                derived_min *= 0.95
                derived_max *= 1.05
            xmin = PRICE_MIN if PRICE_MIN is not None else derived_min
            xmax = PRICE_MAX if PRICE_MAX is not None else derived_max

    if xmin is None or xmax is None:
        all_prices = np.concatenate([pe for (_,_,pe,_,_) in profiles if len(pe)>1])
        xmin = np.nanmin(all_prices) if xmin is None else xmin
        xmax = np.nanmax(all_prices) if xmax is None else xmax

    # Animation
    fig, ax = plt.subplots(figsize=(9, 5))
    sym0, sym1 = meta["symbol0"], meta["symbol1"]

    def update(i):
        ts, blk, pe, Lv, spot_price = profiles[i]
        ts_str = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(ts))
        title = f"{TITLE_PREFIX} — {sym1}/{sym0} — {ts_str} (block {blk})"
        frame_plot(ax, pe, Lv, title, xlog=XLOG, pmin=xmin, pmax=xmax)
        if spot_price is not None and spot_price > 0:
            ax.axvline(
                spot_price,
                color="crimson",
                linestyle="--",
                linewidth=1.3,
                alpha=0.85,
            )

    out_path = RUN_DIR / OUT_GIF
    print(f"Rendering GIF to: {out_path}")
    anim = FuncAnimation(fig, update, frames=len(profiles), interval=1000/ANIM_FPS)
    writer = PillowWriter(fps=ANIM_FPS)
    try:
        anim.save(str(out_path), writer=writer)
    finally:
        plt.close(fig)
    print(f"Saved: {out_path}")

if __name__ == "__main__":
    main()
