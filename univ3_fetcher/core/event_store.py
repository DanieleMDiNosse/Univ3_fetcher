"""Lossless, self-describing Parquet storage for Uniswap v3 events."""
import filecmp
import os
import tempfile
from numbers import Integral
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


# Amounts can exceed even decimal256; never route integer values through floats.
WIDE = {
    'sqrtPriceX96_event', 'liquidityAfter_event', 'liquidityDelta', 'deltaL_applied',
    'L_before', 'L_after', 'sqrt_before', 'sqrt_after', 'x_before', 'x_after',
    'y_before', 'y_after', 'gasPrice', 'effectiveGasPrice', 'baseFeePerGas', 'priorityFeePerGas',
}
AMOUNTS = {'amount0', 'amount1'}
SMALL = {'blockNumber', 'logIndex', 'timestamp', 'tick_event', 'tickLower', 'tickUpper',
         'tick_before', 'tick_after', 'gasUsed'}


def _array(name, column, source):
    values = [None if pd.isna(value) else value for value in column]
    if name in WIDE or (name in AMOUNTS and source == 'rpc'):
        if any(v is not None and (isinstance(v, bool) or not isinstance(v, Integral)) for v in values):
            raise ValueError(f'Expected exact integer for {name}')
        values = [str(v) if v is not None else None for v in values]
    dtype = {'price': pa.float64(), 'affectsActive': pa.bool_()}.get(name, pa.string())
    return pa.array(values, type=pa.int64() if name in SMALL else dtype)


def write_events(df, path, *, source, pool, replace=False):
    if source not in ('rpc', 'subgraph'):
        raise ValueError('Unknown event source')
    table = pa.table({name: _array(name, df[name], source) for name in df.columns})
    table = table.replace_schema_metadata({
        'univ3': 'events-v1', 'source': source, 'pool': pool.lower(),
        'amount_unit': 'base' if source == 'rpc' else 'token',
        'price_unit': 'token0_per_token1',
    })
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
        staged = Path(tmp.name)
    try:
        pq.write_table(table, staged, compression='zstd')
        if replace:
            os.replace(staged, path)
        else:
            try:
                os.link(staged, path)
            except FileExistsError:
                if not filecmp.cmp(staged, path, shallow=False):
                    raise
    finally:
        staged.unlink(missing_ok=True)


def write_chunk(df, root_dir, first_block, last_block, *, source, pool):
    path = Path(root_dir) / f'blocks_{first_block}_{last_block}.parquet'
    write_events(df, path, source=source, pool=pool, replace=True)
    return str(path)


def read_events(path, *, source=None, pool=None):
    table = pq.ParquetFile(path).read()
    meta = table.schema.metadata or {}
    if meta.get(b'univ3') != b'events-v1' or meta.get(b'source') not in (b'rpc', b'subgraph'):
        raise ValueError('Not a supported Uniswap v3 event file')
    if source and meta[b'source'] != source.encode():
        raise ValueError('Event source mismatch')
    if pool and meta.get(b'pool') != pool.lower().encode():
        raise ValueError('Event pool mismatch')
    columns = table.to_pydict()
    integer_columns = WIDE | AMOUNTS if meta[b'source'] == b'rpc' else WIDE
    for name in integer_columns.intersection(columns):
        columns[name] = [int(x) if x is not None else None for x in columns[name]]
    return pd.DataFrame(columns, dtype=object)
