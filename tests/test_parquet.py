from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import pytest

from univ3_fetcher.core import utils
from univ3_fetcher.ui import streamlit_app as ui


@pytest.mark.parametrize('source', ['rpc', 'subgraph'])
def test_exact_roundtrip(source, tmp_path):
    from univ3_fetcher.core.event_store import read_events, write_events
    path = tmp_path / '0x123.parquet'
    amount = -(2**255) if source == 'rpc' else '-0.000000000000000001'
    df = pd.DataFrame(dict(amount0=[amount, None], liquidityDelta=[-(2**127 + 1), None],
                           sqrt_after=[2**159 + 1, 0], tick_event=[-1, None],
                           affectsActive=[None, False], blockNumber=[1, 2]), dtype=object)
    write_events(df, path, source=source, pool='0x123')
    native = pd.read_parquet(path)
    assert native.amount0.iloc[0] == str(amount)
    assert native.sqrt_after.iloc[0] == str(2**159 + 1)
    assert native.liquidityDelta.isna().tolist() == [False, True]
    assert pq.read_schema(path).metadata[b'source'] == source.encode()
    for result in [read_events(path), utils.load_pool_events('0x123', data_dir=tmp_path)]:
        assert result.liquidityDelta.iloc[0] == -(2**127 + 1)
        assert result.amount0.iloc[0] == amount
        assert result.sqrt_after.tolist() == [2**159 + 1, 0]
    with pytest.raises(FileExistsError):
        write_events(df.iloc[:1], path, source=source, pool='0x123')


def test_ui_selection(tmp_path):
    pool = '0x123'
    df = pd.DataFrame({'L_after': [2**96 + 1], 'amount0': ['0.1']})
    output = ui.organize_artifacts(tmp_path, pool, tmp_path / 'chunks', df)
    path = Path(output['merged_parquet'])
    assert path.suffix == '.parquet'
    assert list(pd.read_parquet(path).columns) == list(df.columns)
    (tmp_path / 'data').mkdir()
    path.rename(tmp_path / 'data' / path.name)
    assert ui.load_combined_frame(pool, tmp_path).L_after.iloc[0] == 2**96 + 1


def test_no_float_for_wide_integer(tmp_path):
    from univ3_fetcher.core.event_store import write_events
    with pytest.raises(ValueError):
        write_events(pd.DataFrame({'L_after': [float(2**80)]}), tmp_path / 'bad.parquet',
                     source='rpc', pool='p')
    assert not list(tmp_path.iterdir())
