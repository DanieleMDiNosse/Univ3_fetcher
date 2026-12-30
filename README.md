# Univ3 Fetcher

Reconstruct a Uniswap v3 pool **event by event** on Ethereum. Download swaps, mints and burns, inspect active liquidity before and after each log, and export the ordered series to Parquet. Use Python or the local Streamlit app.

**2.0 beta · Python 3.11 · [GNU General Public License v3](LICENSE)**

![Five USDC/WETH events: active liquidity rises at a mint, remains high for one swap and returns to its previous level at a burn.](docs/assets/event-window.png)

In block 16,329,755, a mint brought active liquidity to **38.4 times** its previous level. A swap followed, then a burn restored the previous level before the next swap. Comparing only the start and end of the block would miss the change. All four logs have the same timestamp; their log indices give the order.

## Try it without a provider

From the directory containing this beta's `setup.py`, in Bash:

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install .
mkdir offline-example && cd offline-example
univ3 demo
```

On Windows, use `py -3.11 -m venv .venv` and activate with `.venv\Scripts\Activate.ps1` in PowerShell. Installation downloads dependencies; the demo itself needs no network, wallet or key. It writes `sample.parquet` with five historical events from the USDC (USD Coin) / WETH (Wrapped Ether) pool, using a subset of the full download columns.

```python
from univ3_fetcher.core.event_store import read_events

events = read_events('sample.parquet', source='rpc')
print(events[['blockNumber', 'logIndex', 'eventType', 'L_before', 'L_after']])
```

Use `read_events` for exact integers. Raw Parquet stores large integers as decimal strings to avoid rounding. **The two sources use different amount units.** See [data definitions and validation](docs/VALIDATION.md) before combining them.

## Download the same interval

Use an Ethereum mainnet archive node that serves historical state and logs. A remote procedure call (RPC) endpoint is sufficient for the direct route. For either route, set `ETH_RPC_URL` in the environment. This Bash prompt keeps the endpoint out of shell history:

```bash
read -rsp 'Ethereum archive endpoint: ' ETH_RPC_URL; printf '\n'
export ETH_RPC_URL
mkdir direct && (cd direct && univ3 init && univ3-fetch-rpc)
```

To use **The Graph** instead, also set `THEGRAPH_API_KEY`. The subgraph route still needs the node for initial state and receipts, even with gas enrichment off. Use a separate directory so the checkpoints and output names cannot collide.

```bash
read -rsp 'The Graph key: ' THEGRAPH_API_KEY; printf '\n'
export THEGRAPH_API_KEY
mkdir indexed && (cd indexed && univ3 init && univ3-fetch-subgraph)
```

`univ3 init` creates `data_fetch_config.yml` without overwriting an existing file. The template selects 4 January 2023, 00:10:47–00:10:59 Coordinated Universal Time (UTC), **both endpoints included**. For a different interval, initialize a new folder, edit `start_ts` and `end_ts` (Unix seconds), and keep `pool_addr` quoted. Choose a pool already initialized before the first block.

- **Result:** `data/<pool>.parquet` under the command's working directory for a nonempty run. The template keeps chunks under `data/univ3_<pool>/` and progress in `data/event_checkpoint.json`.
- **Resume:** rerun the same download command in the same directory with the original settings and files. Do not mix sources or reuse a checkpoint from version 1. Use `--config PATH` to select a different configuration file, not to change the working directory.
- **Large downloads:** begin with a small finalized window. Provider limits and historical coverage vary. The final merge loads the chunks into memory; split large requests into disjoint windows.

## Explore locally

`univ3-streamlit` opens the local app. In **Data Fetcher**, enter the node endpoints in the masked field, separated by spaces. Leave the subgraph field blank to use the standard gateway with `THEGRAPH_API_KEY`. With the default destination, the merged export goes to `downloads/<run>/outputs/merged/<pool>.parquet`. Use the command line for resumable jobs.

**Liquidity Visualization** plots a sampled liquidity profile. For the command-line equivalent, run `univ3 init liquidity` and then `univ3-liquidity`. The online template uses both providers and samples every 15 minutes during the first hour of 1 January 2023 UTC. Unlike event downloads, snapshots **exclude** the end time. The animation goes to `runs/pool_<address>/liquidity_profile.gif`. See [offline snapshots and project layout](STRUCTURE.md) for local input files and test commands.

When finished, clear the session variables with `unset ETH_RPC_URL THEGRAPH_API_KEY`. Keep credentials and historical run folders private. See [security guidance](SECURITY.md) and [what changed in the beta](CHANGELOG.md).
