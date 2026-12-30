# What the event files measure

## Read-back contract

Order rows by `(blockNumber, logIndex)` within a pool on the same canonical chain. A transaction can have several pool logs. Neither a transaction hash nor a timestamp by itself identifies an event. Event downloads include both time endpoints, so adjacent whole-second windows should start at the previous `end_ts + 1`.

The Parquet schema metadata identifies `univ3=events-v1`, `source`, `pool`, `amount_unit` and, on new files, `price_unit`. Use `univ3_fetcher.core.event_store.read_events(path, source=..., pool=...)` to check the source and pool and restore wide integers. `source` and `pool` are optional checks. The demo has a reduced column set.

| Field | Interpretation |
| --- | --- |
| `amount0`, `amount1` | Direct remote procedure call (RPC) source: integers in base units. Subgraph: decimal strings in token units. Check `amount_unit` (`base` or `token`) before scaling. |
| `eventType` | `Mint`, `Burn`, `swap_x2y` or `swap_y2x`. Swap amounts are signed from the pool's perspective; positive token0 input is `swap_x2y`. Mint and burn amounts are unsigned. A burn does not establish that the amounts owed were collected at that instant. |
| `liquidityDelta` | Signed position change, positive for additions and negative for removals; zero is possible. Only in-range mints and burns change active liquidity: `tickLower <= tick_before < tickUpper`. |
| `L_before`, `L_after` | Active liquidity at the current tick, not token balances or total value locked. A swap can change active liquidity by crossing ticks; the swap log supplies its ending state. |
| `sqrt_before`, `sqrt_after` | Integer square-root prices scaled by 2 to the power 96. `price` is an approximate floating-point quote in **token0 per token1** when available. The animator instead uses **token1 per token0** from the tick. Inverting a tick quote need not exactly recover the event price. |
| Gas fields | Optional transaction-level observations. Do not sum transaction gas once per log. Missing values are not zero. |

Use decimal arithmetic for the subgraph; never round-trip base units through a floating-point column. For example, to compare a token amount against an integer from the node:

```python
from decimal import Decimal, localcontext


def base_units(text, decimals):
    with localcontext() as ctx:
        ctx.prec = max(80, len(text))
        value = Decimal(text).scaleb(decimals)
        if not value.is_finite() or value != value.to_integral_value():
            raise ValueError('Not an exact number of base units')
        return int(value)
```

Conversion preserves the supplied digits; it cannot recover precision lost by an upstream indexer.

## Historical cross-checks

Both checks used the Ethereum mainnet USDC/WETH pool `0x88e6a0c2ddd26feeb64f039a2c41296fcb3f5640` (6 and 18 decimals, respectively) on 4 January 2023. They were performed during development, before final packaging. These windows overlap; do not add their event counts.

**Two-block example.** For blocks 16,329,754–16,329,755 (Unix seconds 1672791047–1672791059), a fresh The Graph run was compared with saved direct-node results. All five events matched on the 25 fields below after amount normalization. The subgraph path also consumes node receipts, so these are not fully independent measurements.

- Identity and order: `transactionHash`, `blockNumber`, `logIndex`, `timestamp`, `eventType`.
- Log fields: `tickLower`, `tickUpper`, `tick_event`, `sqrtPriceX96_event`, `liquidityAfter_event`, `liquidityDelta`.
- Replay: `L_before`, `L_after`, `tick_before`, `tick_after`, `sqrt_before`, `sqrt_after`, `x_before`, `y_before`, `x_after`, `y_after`, `affectsActive`, `deltaL_applied`.
- Amounts: `amount0`, `amount1`.

To inspect the sequence without credentials, run `univ3 demo`. Expect log 207 in the first block, then logs 4, 13, 15 and 86 in the next. The mint range `[205300, 205310)` includes the observed tick 205302. The resulting liquidity change is measurable, but the sequence alone does not establish the trader's identity or intent. The example has no tick crossing, only one swap direction and no gas enrichment. To query both sources yourself, follow the [separate-directory instructions](../README.md).

**Legacy archive audit.** For blocks 16,329,701–16,330,297, 642 archived subgraph events were reconciled with newly queried Ethereum logs. Ordered identities and amounts matched. The archive had 54 rounded `liquidityDelta` entries and 27 missing `liquidityAfter_event` entries. The corrected copy used the log values and replayed the dependent state; opening and closing pool states were checked. Timestamps and addresses retained from the archive were not independently revalidated in this comparison. This was **not** a new 642-event subgraph download. The private archive and corrected copy are not distributed.

## Limits

The tests exercise pagination, resume boundaries, ordering, exact storage and malformed inputs offline. They cannot establish completeness for every provider, pool or date. Use finalized historical blocks; the tool does not track chain reorganizations. Check provider and subgraph coverage and compare boundary state against the node before scaling a study. A sampled liquidity animation is not a substitute for event reconstruction.
