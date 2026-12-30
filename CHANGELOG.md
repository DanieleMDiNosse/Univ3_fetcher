# Release notes

## 2.0.0b1 — beta candidate

**Migration:** use Python 3.11 in a fresh environment. Initialize new configuration files and new output directories. Keep version 1 archives separate; old checkpoints and pickles are not inputs to the version 2 event pipeline. Do not convert old floating-point liquidity columns to integers and assume the original digits have been recovered.

- Download ordered swaps, mints and burns from Ethereum or from a subgraph backed by transaction receipts. Resume using source-specific checkpoints and validate chunk order and event identities when merging.
- Read self-describing Parquet files with exact large integers. The two event sources retain different amount units; see the [data definitions](docs/VALIDATION.md).
- Try `univ3 demo` without accounts, initialize local templates with `univ3 init`, and use the installed commands outside the source directory.
- Run Streamlit on loopback. Keep provider settings out of public templates and saved interface configuration. See [security guidance](SECURITY.md).
- Reconstruct tick profiles from active liquidity, reject ambiguous local snapshots, and require explicit decimals for unknown local pairs.

The [quick start](README.md) includes the example window. A larger legacy reconciliation is documented separately from the fresh two-source comparison.
