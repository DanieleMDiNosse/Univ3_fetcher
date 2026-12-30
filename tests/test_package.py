import runpy
from pathlib import Path
from unittest.mock import Mock, patch

import numpy as np
import pandas as pd
import pytest
import yaml

from univ3_fetcher.core import utils
from univ3_fetcher.core.harvesters import rpc_harvester as rpc, subgraph_harvester as sg

ROOT = Path(__file__).resolve().parents[1]


def test_script():
    with patch.object(rpc, 'main') as entry:
        runpy.run_path(str(ROOT / 'scripts/fetch_rpc.py'), run_name='__main__')
        entry.assert_called_once()


def test_distribution():
    with patch('setuptools.setup') as setup:
        runpy.run_path(str(ROOT / 'setup.py'))
    kw = setup.call_args.kwargs
    assert any(s.endswith('streamlit_app:launch') for s in kw['entry_points']['console_scripts'])
    assert set(kw['package_data']['univ3_fetcher.config']) == {
        'default_configs/data_fetch_config.yml', 'default_configs/liquidity_config.yml'
    }


@pytest.mark.parametrize('module', [rpc, sg])
def test_config(module, tmp_path):
    cfg = yaml.safe_load((ROOT / 'univ3_fetcher/config/default_configs/data_fetch_config.yml').read_text())
    assert isinstance(cfg['pool_addr'], str)
    assert not module.DEFAULT_CONFIG['json_rpc_urls']
    path = tmp_path / 'fetch.yml'
    for invalid in ['not-a-list', [None], ['']]:
        path.write_text(yaml.safe_dump(dict(cfg, json_rpc_urls=invalid, graph_url='offline')))
        with pytest.raises(ValueError):
            module.load_config(path)
    path.write_text(yaml.safe_dump(dict(cfg, json_rpc_urls=['offline'], graph_url='offline')))
    assert module.load_config(path)['pool_addr'] == cfg['pool_addr']


def test_contract():
    provider = Mock()
    provider.eth.get_code.return_value = b''
    assert not utils.is_contract('0x' + '0'*40, provider)


def test_cache(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    folder = Path('data/pool')
    folder.mkdir(parents=True)
    pd.DataFrame(dict(block_number=[1], log_index=[0], Event=['Mint'])).to_pickle(folder / 'uniswap-v3-a_b_5_processed.pkl')
    with patch.object(utils, 'get_token_names_and_fee', return_value=('a', 18, 'b', 18, '5')) as fetch:
        assert len(utils.data_loader('pool', rpc_url='offline')[1]) == 1
        assert fetch.call_args.kwargs['rpc_url'] == 'offline'


def test_bootstrap(tmp_path, monkeypatch):
    monkeypatch.setattr(utils.plt, 'savefig', Mock())
    x = np.arange(30.)
    acf, bounds, iid = utils.complete_autocorr(x, tmp_path, tmp_path, 3, 10, 15, 4, 'test', only_iid=False)
    assert acf[0] == 1 and len(bounds[0]) == 3 and len(iid[0]) == 4
    assert utils.lahiri_plugin_block_size(x, lambda a, lag: len(a), [40, 4], 1)[0] == 4


def test_stationary_wrap(monkeypatch):
    monkeypatch.setattr(np.random, 'randint', lambda *args: 2)
    monkeypatch.setattr(np.random, 'geometric', lambda p: 3)
    assert utils.stationary_block_bootstrap([1, 2, 3], 3, 1).tolist() == [[3, 1, 2]]


def test_short_series():
    df = pd.DataFrame(dict(tx_hash=['a','b'], event=['mint', 'burn'], log_returns=[1., 2.], tick=[1, 1]))
    assert utils.conditioned_autocorrelation(df, [], max_lag=6).isna().all()
    assert utils.transition_probabilities(df, 1)[1].loc['Unconditional', 'mint'] == .5
