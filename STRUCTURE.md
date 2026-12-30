# Project and run layout

## Entry points

| Command | Implementation | Input |
| --- | --- | --- |
| `univ3 demo`, `univ3 init` | `univ3_fetcher/cli.py` | Bundled sample or public templates |
| `univ3-fetch-rpc` | `core/harvesters/rpc_harvester.py` | Ethereum logs and historical pool state |
| `univ3-fetch-subgraph` | `core/harvesters/subgraph_harvester.py` | Subgraph events plus Ethereum state and receipts |
| `univ3-liquidity` | `core/liquidity/animator.py` | Sampled snapshots, online or local |
| `univ3-streamlit` | `ui/streamlit_app.py` | Local browser interface |

`core/` and `ui/` are inside `univ3_fetcher/`. `core/providers.py` handles environment settings. `core/event_store.py` owns Parquet serialization and read-back. `core/utils.py` also contains legacy analysis and cache utilities; they are not the reader for new event files.

## Configuration and recovery

The installed download and animation commands use `--config PATH` first, then `DATA_FETCH_CONFIG_PATH` or `LIQUIDITY_CONFIG_PATH`, then `data_fetch_config.yml` or `liquidity_config.yml` in the current directory. Relative output paths resolve from the working directory; the animator resolves relative `csv_ticks` and `csv_pools` paths from the configuration file's directory. Start with `univ3 init events` or `univ3 init liquidity`; do not edit the installed templates.

Use the same directory and settings after interruption. Keep event chunks together with their checkpoint. If a checkpoint is incompatible, retain the previous run and start elsewhere. Both harvesters use the same default merged filename. The animator reuses per-pool snapshots under `runs/`; choose a fresh `out_dir` to isolate sources or preserve a previous animation.

## Animation from local files

Set `use_subgraph: false` in `liquidity_config.yml`. Supply two comma-separated value (CSV) files with headers. These are tick and pool snapshots, not the event download.

| Setting | Required columns | Cardinality within the selected window |
| --- | --- | --- |
| `csv_ticks` | `t,block,tickIdx,liquidityNet` | One row per `(t, block, tickIdx)` |
| `csv_pools` | `t,block,tick,liquidity` | One row per `(t, block)` |

Use integer Unix seconds for `t`, decimal integers without separators for amounts, and signed `liquidityNet`. Both files must cover exactly the same `(t, block)` pairs in `[start_ts, end_ts)`. Missing liquidity is not zero. Include all initialized ticks across the intended profile. For unrecognized token pairs, set integer `decimals0` and `decimals1` in the file and run the command-line animator. It does not infer a scale from the magnitude of the data.

## Development checks

Use a fresh Python 3.11 environment in the source directory with no provider credentials. These checks do not require blockchain requests. Start with an empty `dist/` or a fresh source copy.

```bash
python -m pip install build pytest ruff setuptools
ruff check univ3_fetcher scripts tests setup.py
python -m build
python tests/check_archives.py dist
python -m pip install dist/*.whl
python -m pip check
python -m pytest -q tests
python scripts/render_example.py
```

Run `python /absolute/path/to/tests/check_distribution.py` from outside the checkout to check the installed wheel instead of the source tree. Then try `univ3 demo` in an empty directory. The automated workflow in `.github/workflows/tests.yml` checks the source distribution, wheel and installed commands. The [validation notes](docs/VALIDATION.md) distinguish offline tests from the historical provider comparisons.

