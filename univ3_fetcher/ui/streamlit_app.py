import html
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from contextlib import contextmanager
from datetime import date, datetime, time, timezone
from numbers import Integral
from pathlib import Path
from typing import Dict, Iterator, List, Optional, Sequence, Tuple

import pandas as pd
import streamlit as st
import yaml
from web3 import Web3

from univ3_fetcher.core.utils import POOL_METADATA
from univ3_fetcher.core.providers import GATEWAY_URL
from univ3_fetcher.core.event_store import read_events, write_events

PACKAGE_PARENT = Path(__file__).resolve().parents[2]
DEFAULTS: Dict[str, object] = {
    "pool_addr": "0x88e6a0c2ddd26feeb64f039a2c41296fcb3f5640",
    "start_ts": "2023-01-01T00:00:00Z",
    "end_ts": "2023-01-02T00:00:00Z",
    "batch_receipt_size": 100,
    "subgraph_page_size": 1000,
    "chunk_events": 10000,
}


def load_ui_defaults() -> Dict[str, object]:
    """Use local non-secret settings only. Never prefill endpoint widgets."""
    defaults = DEFAULTS.copy()
    try:
        local = yaml.safe_load((Path.cwd() / "data_fetch_config.yml").read_text(encoding="utf-8"))
    except (OSError, UnicodeError, yaml.YAMLError):
        return defaults
    if isinstance(local, dict):
        defaults.update({key: local[key] for key in defaults if key in local})
    return defaults


def subgraph_input(key: str) -> str:
    url = st.text_input(
        "Subgraph endpoint",
        key=key,
        type="password",
        help="Enter a Uniswap v3 subgraph URL, or leave blank with THEGRAPH_API_KEY set to use The Graph gateway.",
    ).strip()
    if not url and os.environ.get("THEGRAPH_API_KEY", "").strip():
        return GATEWAY_URL
    return url


def parse_default_timestamp(value: object, fallback: datetime) -> datetime:
    if isinstance(value, datetime):
        return (value if value.tzinfo else value.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(int(value), tz=timezone.utc)
    if isinstance(value, str):
        try:
            if value.endswith("Z"):
                value = value.replace("Z", "+00:00")
            return parse_default_timestamp(datetime.fromisoformat(value), fallback)
        except ValueError:
            pass
    return fallback


def slugify(value: str, max_length: int = 64) -> str:
    slug = re.sub(r"[^0-9A-Za-z_-]+", "-", value.strip().lower())
    slug = re.sub(r"-{2,}", "-", slug).strip("-")
    return slug[:max_length] or "run"


def isoformat_utc(d: date, t: time) -> Tuple[str, datetime]:
    clean_time = t.replace(tzinfo=None)
    dt = datetime.combine(d, clean_time, tzinfo=timezone.utc)
    return dt.isoformat().replace("+00:00", "Z"), dt


def ensure_unique(path: Path) -> Path:
    base = path
    counter = 1
    while path.exists():
        path = base.with_name(f"{base.stem}_{counter}{base.suffix}")
        counter += 1
    return path


PROGRESS_PATTERN = re.compile(
    r"(?:(Receipts|Gas meta|Resolving target blocks|Fetching pool states|"
    r"Fetching tick data \(event-driven\)|Building profiles):\s*|\[?)([0-9]{1,3}(?:\.[0-9]+)?)%"
)
PUBLIC_STATUS = (
    "Starting (subgraph-first) data fetch", "Resuming from checkpoint",
    "No events found in the requested window", "Streaming events from subgraph",
    "Sampling blocks", "Rendering GIF", "✅ COMPLETED!",
    "PermissionError: GraphQL authentication refused",
    "RuntimeError: GraphQL request failed", "RuntimeError: GraphQL query failed",
)
PUBLIC_COUNT = re.compile(
    r"(✓ Wrote|✓ Combined|Total events written:|Events:|Initial state at block|"
    r"Mint/Burn events in window:|Tick snapshots to fetch:)\s*([0-9][0-9,]*)"
)


def public_output(stream) -> Iterator[Tuple[str, Optional[int]]]:
    """Rebuild known progress messages; even a URL fragment or traceback can contain a key."""
    previous = None
    for raw in stream:
        line = raw.strip()
        if not line:
            continue
        pct = None
        if match := PROGRESS_PATTERN.match(line):
            pct = min(100, int(float(match[2])))
            message = f"[{pct}%] {match[1] or ''}".rstrip()
        elif match := PUBLIC_COUNT.match(line):
            message = f"{match[1]} {match[2]}"
        else:
            message = next((status for status in PUBLIC_STATUS if line.startswith(status)), "[redacted]")
        if message != previous:
            yield message, pct
            previous = message


ALL_COLUMNS: Sequence[str] = [
    "eventType",
    "blockNumber",
    "timestamp",
    "logIndex",
    "transactionHash",
    "origin",
    "sender",
    "recipient",
    "owner",
    "amount0",
    "amount1",
    "sqrtPriceX96_event",
    "tick_event",
    "liquidityAfter_event",
    "tickLower",
    "tickUpper",
    "liquidityDelta",
    "gasUsed",
    "gasPrice",
    "effectiveGasPrice",
    "baseFeePerGas",
    "priorityFeePerGas",
    "L_before",
    "sqrt_before",
    "tick_before",
    "x_before",
    "y_before",
    "L_after",
    "sqrt_after",
    "tick_after",
    "x_after",
    "y_after",
    "affectsActive",
    "deltaL_applied",
    "price",
]
DEFAULT_COLUMN_SELECTION: Sequence[str] = [
    "eventType",
    "timestamp",
    "blockNumber",
    "transactionHash",
    "origin",
    "amount0",
    "amount1",
    "price",
]
GAS_COLUMNS = {"gasUsed", "gasPrice", "effectiveGasPrice", "baseFeePerGas", "priorityFeePerGas"}

LOG_STATE_KEY = "last_run_log_text"


def write_config_file(run_dir: Path, config_payload: Dict[str, object]) -> Path:
    """Publish only reproducible non-secret settings, even if the run never starts."""
    public_keys = DEFAULTS.keys() | {"checkpoint_path", "out_dir", "skip_gas_data", "compute_price_column"}
    public = {key: value for key, value in config_payload.items() if key in public_keys}
    config_path = run_dir / "config" / "data_fetch_config.yml"
    config_path.parent.mkdir(parents=True, exist_ok=True)
    with config_path.open("w", encoding="utf-8") as fh:
        yaml.safe_dump(public, fh, sort_keys=True)
    return config_path


@contextmanager
def private_worker(module: str, config_var: str, payload: dict, run_dir: Path, cwd: Path):
    """Pass endpoint-bearing YAML only to the worker, never through the run tree or argv."""
    with tempfile.TemporaryDirectory(prefix="univ3-") as directory:
        if Path(directory).resolve().is_relative_to(run_dir.resolve()):
            raise OSError("Select a temporary directory outside the run folder.")
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=directory, suffix=".yml", delete=False,
        ) as fh:
            yaml.safe_dump(payload, fh)
        env = os.environ.copy()
        env[config_var] = fh.name
        env["PYTHONPATH"] = os.pathsep.join(filter(None, [str(PACKAGE_PARENT), env.get("PYTHONPATH")]))
        process = subprocess.Popen(
            [sys.executable, "-u", "-m", module], cwd=str(cwd), env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace", bufsize=1,
        )
        try:
            yield process
        finally:
            if process.poll() is None:
                process.terminate()
                process.wait()
            process.stdout.close()


def execute_fetch(
    log_placeholder,
    config_path: Path,
    config_payload: Dict[str, object],
    progress_bar=None,
) -> Tuple[bool, Path]:
    run_dir = config_path.parent.parent
    log_path = run_dir / "logs" / "data_fetch.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    runtime = run_dir / "runtime"
    runtime.mkdir(exist_ok=True)
    lines: List[str] = []
    try:
        with private_worker(
            "univ3_fetcher.core.harvesters.subgraph_harvester", "DATA_FETCH_CONFIG_PATH",
            config_payload, run_dir, runtime,
        ) as process, log_path.open("w", encoding="utf-8") as log_file:
            for message, pct in public_output(process.stdout):
                print(message, file=log_file)
                lines.append(message)
                lines = lines[-400:]
                update_log_output(log_placeholder, lines)
                if progress_bar is not None and pct is not None:
                    progress_bar.progress(pct)
            success = process.wait() == 0
    except (OSError, subprocess.SubprocessError):
        success = False
    if success and progress_bar is not None:
        progress_bar.progress(100)
    return success, log_path


def load_combined_frame(pool_lower: str, runtime: Path) -> Optional[pd.DataFrame]:
    merged_path = runtime / "data" / f"{pool_lower}.parquet"
    if not merged_path.exists():
        return None
    return read_events(merged_path, source="subgraph", pool=pool_lower)


def render_log_output(container, text: str):
    safe_text = html.escape(text or "Waiting for output…")
    container.markdown(
        f"""
        <div class="log-window"><pre>{safe_text}</pre></div>
        """,
        unsafe_allow_html=True,
    )


def update_log_output(container, lines: List[str]):
    snippet = "\n".join(lines)
    st.session_state[LOG_STATE_KEY] = snippet
    render_log_output(container, snippet)

def apply_layout_styles():
    st.markdown(
        """
        <style>
        :root {
            --surface-base: #080b13;
            --surface-card: #101522;
            --surface-muted: #141a2b;
            --border-soft: rgba(255, 255, 255, 0.04);
            --border-strong: rgba(255, 255, 255, 0.08);
            --text-muted: #97a3c1;
            --accent: #5b8ef1;
        }
        .stApp {
            background: radial-gradient(circle at 20% 20%, #0b1120 0%, #05070d 60%);
            color: #f5f7ff;
        }
        .stApp main .block-container {
            max-width: 1100px;
            padding: 3rem 3rem 3.25rem;
            background: var(--surface-base);
            border-radius: 28px;
            border: 1px solid var(--border-strong);
            color: #f5f7ff;
        }
        .stMarkdown h1, .stMarkdown h2, .stMarkdown h3, .stMarkdown h4 {
            color: #f7f8ff;
        }
        .stAlert {
            background: rgba(91, 142, 241, 0.08);
            border-radius: 14px;
            border: 1px solid var(--border-soft);
        }
        .stButton>button {
            border-radius: 14px;
            font-weight: 600;
            border: 1px solid rgba(91, 142, 241, 0.5);
            background: linear-gradient(135deg, #5b8ef1, #6987ff);
            color: #fdfdff;
        }
        .hero-card {
            background: var(--surface-card);
            border: 1px solid var(--border-soft);
            border-radius: 24px;
            padding: 1.75rem 2rem;
            margin: 1rem 0 2rem;
        }
        .hero-card h2 {
            margin: 0.2rem 0 0.6rem;
            font-size: 1.8rem;
        }
        .hero-card__eyebrow {
            font-size: 0.78rem;
            letter-spacing: 0.24em;
            text-transform: uppercase;
            color: var(--text-muted);
        }
        .hero-card__pills {
            display: flex;
            flex-wrap: wrap;
            gap: 0.45rem;
            margin-top: 0.9rem;
        }
        .hero-card__pill {
            background: var(--surface-muted);
            border-radius: 999px;
            padding: 0.25rem 0.9rem;
            font-size: 0.82rem;
            color: #cad3f2;
            border: 1px solid var(--border-soft);
        }
        .metric-card {
            background: var(--surface-card);
            border: 1px solid var(--border-soft);
            border-radius: 16px;
            padding: 0.85rem 1rem;
            height: 100%;
        }
        .metric-card span {
            display: block;
            font-size: 1rem;
            color: #f3f4ff;
        }
        .metric-card small {
            color: var(--text-muted);
        }
        div[data-testid="stVerticalBlock"]:has(.section-card__heading) {
            background: var(--surface-card);
            border: 1px solid var(--border-soft);
            border-radius: 22px;
            padding: 1.3rem 1.6rem 1.5rem;
            margin-bottom: 1.4rem;
            box-shadow: 0 12px 35px rgba(3, 8, 20, 0.35);
        }
        .section-card__heading {
            display: flex;
            align-items: center;
            gap: 0.75rem;
            margin-bottom: 1rem;
        }
        .section-card__heading h3 {
            margin: 0;
            color: #f5f7ff;
            font-size: 1.02rem;
        }
        .section-card__heading p {
            margin: 0.15rem 0 0;
            color: var(--text-muted);
            font-size: 0.9rem;
        }
        .section-card__icon {
            font-size: 1.4rem;
            line-height: 1;
        }
        .stTextInput input,
        .stTextArea textarea,
        .stNumberInput input,
        .stSelectbox div[data-baseweb="select"] > div,
        .stMultiSelect div[data-baseweb="select"] > div {
            background-color: var(--surface-muted);
            border-radius: 12px;
            border: 1px solid var(--border-soft);
            color: #f2f5ff;
        }
        .stProgress > div > div {
            background: linear-gradient(90deg, #3d6ae6, #64a2ff);
        }
        .stMultiSelect [data-baseweb="tag"] {
            background: rgba(91, 142, 241, 0.18) !important;
            border: 1px solid rgba(91, 142, 241, 0.35) !important;
            color: #d6dcff !important;
        }
        .stMultiSelect [data-baseweb="tag"] span {
            color: inherit !important;
        }
        .log-window {
            background: var(--surface-muted);
            border: 1px solid var(--border-soft);
            border-radius: 14px;
            padding: 1rem;
            font-family: "JetBrains Mono", "SFMono-Regular", Consolas, monospace;
            font-size: 0.85rem;
            line-height: 1.4;
            height: 320px;
            overflow-y: auto;
            white-space: pre-wrap;
        }
        .log-window pre {
            margin: 0;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )
def render_hero_section():
    st.markdown(
        """
        <div class="hero-card">
            <div class="hero-card__eyebrow" style="font-size:1.15rem;">   Uniswap v3 data downloader</div>
            <p>
                Collect Swap/Mint/Burn events via subgraph-based harvesting and package the results.
                Configure TheGraph subgraph endpoint and RPC URLs, choose a pool and time window, 
                then let the harvester produce ready-to-analyze datasets complete with checkpoints, logs, and metadata.
                Uses efficient GraphQL queries for event fetching with configurable pagination and batching.
            </p>
            <div class="hero-card__pills">
                <span class="hero-card__pill">1 · Configure subgraph & RPC</span>
                <span class="hero-card__pill">2 · Select pool + timeframe</span>
                <span class="hero-card__pill">3 · Export curated artifacts</span>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )
    # col1, col2, col3 = st.columns(3)
    # col1.markdown(
    #     "<div class='metric-card'><span>Swap · Mint · Burn</span><small>Event coverage</small></div>",
    #     unsafe_allow_html=True,
    # )
    # col2.markdown(
    #     "<div class='metric-card'><span>Origin & Gas</span><small>Optional metadata fetch</small></div>",
    #     unsafe_allow_html=True,
    # )
    # col3.markdown(
    #     "<div class='metric-card'><span>Chunks + Parquet</span><small>Artifacts per run</small></div>",
    #     unsafe_allow_html=True,
    # )


@contextmanager
def section_card(title: str, subtitle: Optional[str] = None, icon: str = "") -> Iterator[None]:
    container = st.container()
    with container:
        icon_html = f"<span class='section-card__icon'>{icon}</span>" if icon else ""
        container.markdown(
            f"""
            <div class="section-card__heading">
                {icon_html}
                <div>
                    <h3>{title}</h3>
                    {f"<p>{subtitle}</p>" if subtitle else ""}
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )
        yield


def filter_selected_columns(
    df: pd.DataFrame,
    selected_columns: Sequence[str],
) -> Tuple[pd.DataFrame, List[str]]:
    available = [col for col in selected_columns if col in df.columns]
    missing = [col for col in selected_columns if col not in df.columns]
    if not available:
        available = list(df.columns)
    filtered = df[available].copy()
    return filtered, missing


def organize_artifacts(
    run_dir: Path,
    pool_lower: str,
    chunk_dir: Path,
    combined_df: Optional[pd.DataFrame],
) -> Dict[str, Optional[str]]:
    outputs: Dict[str, Optional[str]] = {"raw_chunks": None, "merged_parquet": None}
    if chunk_dir.exists():
        target_chunks = run_dir / "outputs" / "chunks" / pool_lower
        if target_chunks.exists():
            shutil.rmtree(target_chunks)
        target_chunks.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(chunk_dir), target_chunks)
        outputs["raw_chunks"] = str(target_chunks)
    if combined_df is not None:
        merged_dir = run_dir / "outputs" / "merged"
        merged_dir.mkdir(parents=True, exist_ok=True)
        merged_path = merged_dir / f"{pool_lower}.parquet"
        write_events(combined_df, merged_path, source="subgraph", pool=pool_lower)
        outputs["merged_parquet"] = str(merged_path)
    return outputs


def prepare_preview_dataframe(df: pd.DataFrame, max_rows: int = 200) -> pd.DataFrame:
    """Return a sanitized preview dataframe safe for Streamlit rendering."""
    preview = df.head(max_rows).copy()

    # Keep a single Arrow-compatible type per column and preserve JS precision.
    for col in preview.columns:
        if any(isinstance(v, Integral) and abs(int(v)) >= 2**53 for v in preview[col]):
            preview[col] = preview[col].astype("string")
    return preview


def render_data_fetcher_tab(defaults):
    """Render the data fetcher tab (original functionality)."""
    default_start = parse_default_timestamp(defaults["start_ts"], datetime.now(timezone.utc) - pd.Timedelta(days=1))
    default_end = parse_default_timestamp(defaults["end_ts"], datetime.now(timezone.utc))

    render_hero_section()

    with section_card(
        "Pool selection",
        "Use curated presets with token labels or paste any pool contract address.",
        "🧊",
    ):
        preset_options = ["Custom"] + sorted(POOL_METADATA.keys())
        preset_choice = st.selectbox("Pool preset", preset_options, index=0)
        pool_display = ""
        if preset_choice != "Custom":
            addresses = POOL_METADATA[preset_choice]["addresses"]
            pool_addr_input = st.selectbox("Pool address", addresses, index=0)
            tokens = POOL_METADATA[preset_choice].get("tokens")
            if tokens:
                pool_display = f"{preset_choice} ({'/'.join(tokens)})"
        else:
            pool_addr_input = st.text_input(
                "Pool address",
                value=str(defaults["pool_addr"]),
                placeholder="0x...",
            )

    with section_card(
        "Time window (UTC)",
        "Timestamps are interpreted as UTC and converted to block ranges automatically.",
        "⏱️",
    ):
        col_start, col_end = st.columns(2)
        with col_start:
            start_date = st.date_input(
                "Start date",
                value=default_start.date(),
                key="start_date_input",
            )
            start_time = st.time_input(
                "Start time",
                value=default_start.time().replace(tzinfo=None),
                key="start_time_input",
            )
        with col_end:
            end_date = st.date_input(
                "End date",
                value=default_end.date(),
                key="end_date_input",
            )
            end_time = st.time_input(
                "End time",
                value=default_end.time().replace(tzinfo=None),
                key="end_time_input",
            )

    with section_card(
        "Columns to include in final dataset",
        "Tailor the merged Parquet file to match your analytics notebook or downstream pipeline.",
        "🧱",
    ):
        selected_columns = st.multiselect(
            "Pick as many columns as you need",
            options=ALL_COLUMNS,
            default=DEFAULT_COLUMN_SELECTION,
        )
        if set(selected_columns) & GAS_COLUMNS:
            st.warning(
                "Gas-related columns require transaction receipt lookups and can dramatically extend runtime.",
                icon="⚠️",
            )
        else:
            st.info("Gas lookup is skipped unless one of the gas columns is selected.", icon="💡")

    with section_card(
        "Destination",
        "Each run creates a branded folder with configs, logs, chunked raw data, merged dataset, and metadata.",
        "📁",
    ):
        default_dest = Path.cwd() / "downloads"
        dest_folder = st.text_input(
            "Destination folder",
            value=str(default_dest),
            placeholder="/path/to/output",
            help="A new run directory will be provisioned inside this folder.",
        )

    with section_card(
        "Data sources & advanced options",
        "Configure RPC endpoints, subgraph URL, and fine-tune performance parameters.",
        "⚙️",
    ):
        rpc_text = st.text_input(
            "JSON-RPC endpoints",
            type="password",
            help="Enter one or more HTTPS RPC URLs separated by spaces.",
        )
        graph_url = subgraph_input("fetch_subgraph")

        st.markdown("**Advanced tuning**")
        col_adv1, col_adv2, col_adv3 = st.columns(3)
        with col_adv1:
            batch_receipt_size = st.number_input(
                "Batch size for metadata RPC",
                min_value=10,
                max_value=500,
                step=10,
                value=int(defaults["batch_receipt_size"]),
                help="Number of transaction receipts requested per batch.",
            )
        with col_adv2:
            subgraph_page_size = st.number_input(
                "Subgraph page size",
                min_value=1,
                max_value=1000,
                step=50,
                value=int(defaults["subgraph_page_size"]),
                help="Number of events fetched per GraphQL query (max 1000).",
            )
        with col_adv3:
            chunk_events = st.number_input(
                "Chunk events (flush frequency)",
                min_value=100,
                max_value=100_000,
                step=1000,
                value=int(defaults["chunk_events"]),
                help="Events buffered before flushing to disk at the next block boundary.",
            )

    with section_card(
        "Launch run",
        "Validate the configuration and kick off the harvesting pipeline.",
        "🚀",
    ):
        run_button = st.button("Start download", type="primary", use_container_width=True)

    if not run_button:
        return

    st.session_state[LOG_STATE_KEY] = ""

    rpc_urls = rpc_text.split()
    errors: List[str] = []
    if not rpc_urls:
        errors.append("Provide at least one JSON-RPC endpoint.")
    if not graph_url:
        errors.append("Provide a subgraph endpoint or set THEGRAPH_API_KEY.")

    try:
        pool_checksum = Web3.to_checksum_address(pool_addr_input.strip())
    except ValueError:
        errors.append("Enter a valid pool address (0x-prefixed, 42 chars).")
    start_iso, start_dt = isoformat_utc(start_date, start_time)
    end_iso, end_dt = isoformat_utc(end_date, end_time)
    if end_dt <= start_dt:
        errors.append("End time must be after the start time.")
    dest_path = Path(dest_folder).expanduser().resolve()
    try:
        dest_path.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        errors.append(f"Unable to create destination folder: {exc}")
    if errors:
        for err in errors:
            st.error(err)
        return

    pool_lower = pool_checksum.lower()
    slug = slugify(f"{pool_lower}_{start_iso}_{end_iso}")
    final_run_dir = ensure_unique(dest_path / slug)
    tmp_run_dir = Path(tempfile.mkdtemp(prefix=f"{slug}_", dir=str(dest_path)))
    runtime_out_dir = tmp_run_dir / "runtime" / "chunks" / pool_lower
    checkpoint_path = tmp_run_dir / "runtime" / "checkpoint.json"
    checkpoint_path.parent.mkdir(parents=True, exist_ok=True)

    skip_gas_data = not (set(selected_columns) & GAS_COLUMNS)
    compute_price_column = "price" in selected_columns
    
    config_payload = {
        "graph_url": graph_url,
        "json_rpc_urls": rpc_urls,
        "pool_addr": pool_checksum,
        "start_ts": start_iso,
        "end_ts": end_iso,
        "batch_receipt_size": int(batch_receipt_size),
        "subgraph_page_size": int(subgraph_page_size),
        "chunk_events": int(chunk_events),
        "checkpoint_path": str(checkpoint_path),
        "out_dir": str(runtime_out_dir),
        "skip_gas_data": skip_gas_data,
        "compute_price_column": compute_price_column,
    }

    config_path = write_config_file(tmp_run_dir, config_payload)
    st.info("Saved the run settings without endpoints. Logs show only recognized status and progress messages.", icon="📝")
    log_placeholder = st.empty()
    render_log_output(log_placeholder, "")
    with st.spinner("Harvesting on-chain data… this can take a while."):
        progress_bar = st.progress(0)
        success, log_path = execute_fetch(log_placeholder, config_path, config_payload, progress_bar=progress_bar)

    render_log_output(log_placeholder, st.session_state.get(LOG_STATE_KEY, ""))

    if not success:
        st.error("Download failed. Check the endpoints, credentials and output directory.")
        return

    try:
        combined_df = load_combined_frame(pool_lower, tmp_run_dir / "runtime")
        if combined_df is None or combined_df.empty:
            st.warning("No combined Parquet file produced. Check the logs for details.")

        if combined_df is not None:
            combined_df, missing_columns = filter_selected_columns(combined_df, selected_columns)
        else:
            missing_columns = []
        artifacts = organize_artifacts(tmp_run_dir, pool_lower, runtime_out_dir, combined_df)

        artifacts = {name: str(final_run_dir / Path(path).relative_to(tmp_run_dir)) if path else None
                     for name, path in artifacts.items()}
        metadata = {
            "pool_address": pool_checksum,
            "pool_label": pool_display or preset_choice,
            "start": start_iso,
            "end": end_iso,
            "rpc_provider_count": len(rpc_urls),
            "skip_gas_data": skip_gas_data,
            "compute_price_column": compute_price_column,
            "selected_columns": selected_columns,
            "missing_columns": missing_columns,
            "total_rows": int(len(combined_df)) if combined_df is not None else 0,
            "artifacts": {
                **artifacts,
                "selected_dataset": artifacts.get("merged_parquet"),
            },
            "logs": str(final_run_dir / log_path.relative_to(tmp_run_dir)),
            "output_folder": str(final_run_dir),
        }
        metadata_path = tmp_run_dir / "metadata.json"
        with open(metadata_path, "w", encoding="utf-8") as fh:
            json.dump(metadata, fh, indent=2)

        shutil.move(str(tmp_run_dir), final_run_dir)
        st.success(f"Run folder ready → {final_run_dir}")
        if combined_df is not None and not combined_df.empty:
            preview_df = prepare_preview_dataframe(combined_df)
            shown_rows = len(preview_df)
            total_rows = len(combined_df)
            st.markdown("#### Downloaded dataset preview")
            st.dataframe(
                preview_df,
                use_container_width=True,
                height=min(520, 90 + shown_rows * 26),
            )
            st.caption(f"Showing first {shown_rows:,} of {total_rows:,} rows.")
    except Exception as exc:
        st.error(f"Run packaging failed: {exc}")
        st.info(f"Temporary results kept at {tmp_run_dir} for debugging.")
        return


def render_liquidity_tab(defaults):
    """Render the liquidity visualization tab."""
    st.markdown(
        """
        <div class="hero-card">
            <div class="hero-card__eyebrow" style="font-size:1.15rem;">   Uniswap v3 Liquidity Visualization</div>
            <p>
                Generate animated GIFs of Uniswap v3 liquidity profiles over time. 
                Configure pool, time window, and visualization parameters to create 
                animated visualizations showing how liquidity distribution changes over time.
                Uses efficient GraphQL queries with checkpointing and resume capabilities.
            </p>
            <div class="hero-card__pills">
                <span class="hero-card__pill">1 · Configure pool & timeframe</span>
                <span class="hero-card__pill">2 · Fetch liquidity data</span>
                <span class="hero-card__pill">3 · Generate animated GIF</span>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )
    
    default_start = parse_default_timestamp(defaults["start_ts"], datetime.now(timezone.utc) - pd.Timedelta(days=1))
    default_end = parse_default_timestamp(defaults["end_ts"], datetime.now(timezone.utc))

    with section_card("Pool selection", "Select the pool to visualize liquidity for.", "🧊"):
        preset_options = ["Custom"] + sorted(POOL_METADATA.keys())
        preset_choice = st.selectbox("Pool preset", preset_options, index=0, key="liq_preset")
        if preset_choice != "Custom":
            addresses = POOL_METADATA[preset_choice]["addresses"]
            pool_addr_input = st.selectbox("Pool address", addresses, index=0, key="liq_pool_addr")
        else:
            pool_addr_input = st.text_input(
                "Pool address",
                value=str(defaults["pool_addr"]),
                placeholder="0x...",
                key="liq_pool_custom",
            )
    
    with section_card("Time window (UTC)", "Set the time range for liquidity visualization.", "⏱️"):
        col_start, col_end = st.columns(2)
        with col_start:
            start_date = st.date_input("Start date", value=default_start.date(), key="liq_start_date")
            start_time = st.time_input("Start time", value=default_start.time().replace(tzinfo=None), key="liq_start_time")
        with col_end:
            end_date = st.date_input("End date", value=default_end.date(), key="liq_end_date")
            end_time = st.time_input("End time", value=default_end.time().replace(tzinfo=None), key="liq_end_time")
        
    with section_card("Data source", "Choose between subgraph API or CSV files.", "📊"):
        use_subgraph = st.radio(
            "Data source",
            ["Subgraph API", "CSV files"],
            index=0,
            key="liq_data_source",
        )
        use_subgraph_flag = use_subgraph == "Subgraph API"
        
        if use_subgraph_flag:
            graph_url = subgraph_input("liq_subgraph")
            rpc_text = st.text_input(
                "Ethereum RPC URL",
                type="password",
                key="liq_rpc",
                help="RPC URL for block timestamp resolution",
            ).strip()
        else:
            csv_ticks_input = st.text_input("CSV ticks file path", value="ticks_over_time.csv", key="liq_csv_ticks")
            csv_pools_input = st.text_input("CSV pools file path", value="pool_state_over_time.csv", key="liq_csv_pools")
    
    with section_card("Visualization settings", "Configure plot appearance and animation.", "🎨"):
        xlog = st.checkbox("Log scale for price axis", value=True, key="liq_xlog")
        anim_fps = st.number_input("Animation FPS", min_value=1, max_value=30, value=6, key="liq_fps")
        title_prefix = st.text_input("Title prefix", value="Uniswap v3 Liquidity vs Price", key="liq_title")
        out_gif = st.text_input("Output GIF filename", value="liquidity_profile.gif", key="liq_gif")
    
    # The animator requires these keys in both modes but only uses them for live snapshots.
    tuning = {
        "step_seconds": 450,
        "max_ticks_per_snapshot": 100000,
        "concurrent_blocks": 6,
        "tick_pagination_page": 1000,
        "graphql_delay_sec": 0.05,
        "rpc_retries": 6,
        "tick_window": 2000,
    }
    if use_subgraph_flag:
        with section_card("Advanced settings", "Configure snapshot sampling and provider requests.", "⚙️"):
            col_adv1, col_adv2 = st.columns(2)
            with col_adv1:
                tuning["step_seconds"] = st.number_input(
                    "Step size (seconds)", min_value=60, max_value=86400, value=tuning["step_seconds"],
                    step=60, help="Time interval between liquidity snapshots",
                )
                tuning["max_ticks_per_snapshot"] = st.number_input(
                    "Max ticks per snapshot", min_value=1000, max_value=1000000,
                    value=tuning["max_ticks_per_snapshot"], step=1000, key="liq_max_ticks",
                )
                tuning["tick_pagination_page"] = st.number_input(
                    "Tick pagination page size", min_value=100, max_value=1000,
                    value=tuning["tick_pagination_page"], key="liq_tick_page",
                )
            with col_adv2:
                tuning["concurrent_blocks"] = st.number_input(
                    "Concurrent blocks", min_value=1, max_value=20,
                    value=tuning["concurrent_blocks"], key="liq_concurrent",
                )
                tuning["graphql_delay_sec"] = st.number_input(
                    "GraphQL delay (seconds)", min_value=0.0, max_value=1.0,
                    value=tuning["graphql_delay_sec"], step=0.01, key="liq_delay",
                )
                tuning["rpc_retries"] = st.number_input(
                    "RPC retries", min_value=1, max_value=10, value=tuning["rpc_retries"], key="liq_rpc_retries",
                )
            tuning["tick_window"] = st.number_input(
                "Tick buffer (extra ticks beyond observed range)", min_value=0,
                value=tuning["tick_window"], step=500, key="liq_tick_buffer",
                help="Additional ticks on either side of the observed range. Set to 0 for the default buffer.",
            ) or None

    with section_card("Output directory", "Where to save checkpoints and output files.", "📁"):
        default_out_dir = Path.cwd() / "runs"
        out_dir = st.text_input("Output directory", value=str(default_out_dir), key="liq_out_dir")
        st.info("Note: The script uses a stable directory per pool (pool_<full address>) to enable checkpointing and resuming. Previously fetched data will be reused if timestamps overlap.", icon="ℹ️")
    
    with section_card("Launch visualization", "Generate the liquidity visualization.", "🚀"):
        run_button = st.button("Start liquidity visualization", type="primary", use_container_width=True, key="liq_run")
    
    if not run_button:
        return
    
    # Validate inputs
    errors = []
    try:
        pool_checksum = Web3.to_checksum_address(pool_addr_input.strip())
        pool_id = pool_checksum.lower()
    except ValueError:
        errors.append("Enter a valid pool address (0x-prefixed, 42 chars).")
    
    start_iso, start_dt = isoformat_utc(start_date, start_time)
    end_iso, end_dt = isoformat_utc(end_date, end_time)
    if end_dt <= start_dt:
        errors.append("End time must be after the start time.")
    
    if use_subgraph_flag:
        if not graph_url:
            errors.append("Provide a subgraph endpoint or set THEGRAPH_API_KEY.")
        if not rpc_text:
            errors.append("Provide an Ethereum RPC endpoint.")
    if Path(out_gif).name != out_gif or Path(out_gif).suffix.lower() != ".gif":
        errors.append("Enter a GIF filename without a directory.")
    out_dir = Path(out_dir).expanduser().resolve()
    if errors:
        for err in errors:
            st.error(err)
        return
    
    # Create config dictionary
    config = {
        "pool_id": pool_id,
        "use_subgraph": use_subgraph_flag,
        "start_ts": start_iso,
        "end_ts": end_iso,
        **tuning,
        "xlog": xlog,
        "anim_fps": int(anim_fps),
        "out_gif": out_gif,
        "title_prefix": title_prefix,
        "out_dir": str(out_dir),
        "avg_block_time_sec": 12.0,  # Still required by the animator's configuration schema.
        "rpc_backoff_base": 0.6,
        "use_cursor_pagination": True,
        "save_liquidity_gross": False,
    }
    
    if use_subgraph_flag:
        config["subgraph"] = graph_url
        config["eth_rpc_url"] = rpc_text
    else:
        config["csv_ticks"] = str(Path(csv_ticks_input).expanduser().resolve())
        config["csv_pools"] = str(Path(csv_pools_input).expanduser().resolve())
    
    log_placeholder = st.empty()
    progress_bar = st.progress(0)
    status_text = st.empty()
    _execute_visualization(config, log_placeholder, progress_bar, status_text)


def _execute_visualization(config, log_placeholder, progress_bar, status_text):
    run_dir = Path(config["out_dir"]) / f"pool_{config['pool_id']}"
    out_gif = config["out_gif"]
    try:
        lines = []
        status_text.text("Running liquidity visualization...")
        with private_worker(
            "univ3_fetcher.core.liquidity.animator", "LIQUIDITY_CONFIG_PATH",
            config, run_dir, Path.cwd(),
        ) as process:
            for message, pct in public_output(process.stdout):
                if pct is not None:
                    progress_bar.progress(pct)
                    status_text.text(f"Progress: {pct}%")
                lines.append(message)
                lines = lines[-200:]
                update_log_output(log_placeholder, lines)
            return_code = process.wait()

        if return_code != 0:
            st.error(f"Liquidity visualization failed (exit {return_code}). Check data sources and settings.")
            return

        st.success("Liquidity visualization completed successfully!")
        progress_bar.progress(100)
        
        # Load and display the generated GIF
        gif_path = run_dir / out_gif
        
        if gif_path.exists():
            st.markdown("#### Generated Liquidity Visualization")
            st.image(str(gif_path), use_container_width=True)
            
            # Provide download button
            with open(gif_path, "rb") as f:
                st.download_button(
                    label="Download GIF",
                    data=f.read(),
                    file_name=out_gif,
                    mime="image/gif",
                )
        else:
            st.warning(f"Expected GIF not found at {gif_path}. Check the output directory.")
            
    except (OSError, subprocess.SubprocessError):
        st.error("Could not run the liquidity visualization. Check the setup and output directory.")


def launch():
    """Launch Streamlit only on the local loopback interface."""
    args = sys.argv[1:]
    if any(arg.split("=", 1)[0] == "--server.address" for arg in args):
        raise SystemExit("univ3-streamlit only listens on 127.0.0.1. Omit --server.address.")
    return subprocess.run([
        sys.executable, "-m", "streamlit", "run", str(Path(__file__).resolve()),
        "--server.address=127.0.0.1", *args,
    ]).returncode


def main():
    st.set_page_config(page_title="Uniswap v3 Tools", layout="centered")
    apply_layout_styles()
    
    defaults = load_ui_defaults()
    tab1, tab2 = st.tabs(["📥 Data Fetcher", "💧 Liquidity Visualization"])
    
    with tab1:
        render_data_fetcher_tab(defaults)
    
    with tab2:
        render_liquidity_tab(defaults)


if __name__ == "__main__":
    main()
