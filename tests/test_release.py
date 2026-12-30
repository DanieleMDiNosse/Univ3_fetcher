"""Public beta: exercise the first run, privacy and numerical boundaries offline."""
import os
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pyarrow.parquet as pq
import pytest

from univ3_fetcher.core.event_store import read_events
from univ3_fetcher.core.harvesters import rpc_harvester as rpc, subgraph_harvester as sg
from univ3_fetcher.core.liquidity import animator


def test_first_run(tmp_path, monkeypatch):
    from univ3_fetcher.cli import main
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sg.requests, 'post', Mock(side_effect=AssertionError))
    main(['demo'])
    path = tmp_path / 'sample.parquet'
    data = read_events(path, source='rpc')
    assert list(data.logIndex) == [207, 4, 13, 15, 86]
    assert data.L_after.tolist()[:-1] == data.L_before.tolist()[1:]
    assert data.L_after.iloc[1] == 1636104267157167398582
    assert pq.read_schema(path).metadata[b'price_unit'] == b'token0_per_token1'
    path.write_bytes(b'local')
    with pytest.raises(SystemExit):
        main(['demo'])
    assert path.read_bytes() == b'local'
    main(['init'])
    config = tmp_path / 'data_fetch_config.yml'
    assert not (config.stat().st_mode & 0o077) if os.name == 'posix' else True
    monkeypatch.setenv('ETH_RPC_URL', 'https://example.invalid')
    for mod in (rpc, sg):
        cfg = mod.load_config(config)
        assert cfg['json_rpc_urls'] == ['https://example.invalid']
        assert cfg['start_ts'] == 1672791047 and cfg['end_ts'] == 1672791059
    assert 'example.invalid' not in config.read_text()
    config.write_text('leave me alone')
    with pytest.raises(SystemExit):
        main(['init'])
    assert config.read_text() == 'leave me alone'
    main(['init', 'liquidity'])
    monkeypatch.setenv('LIQUIDITY_CONFIG_PATH', str(tmp_path / 'liquidity_config.yml'))
    assert animator.load_run_config()['eth_rpc_url'] == 'https://example.invalid'


def test_gateway_for_animation(monkeypatch):
    session = Mock()
    session.post.return_value.json.return_value = {'data': {'ticks': []}}
    monkeypatch.setenv('THEGRAPH_API_KEY', 'unit-test-only')
    monkeypatch.setattr(animator, '_get_session', lambda: session)
    monkeypatch.setattr(animator, 'GRAPHQL_DELAY_SEC', 0, raising=False)
    for url, expected in [('https://gateway.thegraph.com/api/subgraphs/id/demo', True),
                          ('https://gateway.thegraph.com.invalid/api/subgraphs/id/demo', False)]:
        animator._graphql(url, 'query')
        assert bool(session.post.call_args.kwargs['headers']) is expected
        assert not session.post.call_args.kwargs['allow_redirects']


def test_no_invented_liquidity_or_decimals(monkeypatch):
    ticks = pd.DataFrame(dict(tickIdx=[0, 1], liquidityNet=[1, -6]))
    with pytest.raises(ValueError, match='negative'):
        animator.ticks_to_profile(ticks, 0, 5, 6, 18)
    with pytest.raises(ValueError, match='decimals'):
        animator._csv_meta_from_utils('unknown')
    monkeypatch.setattr(animator, 'RUN_CONFIG', dict(decimals0=8, decimals1=18), raising=False)
    assert animator._csv_meta_from_utils('unknown')['decimals0'] == 8


def test_failed_provider_message_is_private(monkeypatch, capsys):
    provider = Mock()
    provider.eth.contract.side_effect = OSError('private-provider-path')
    monkeypatch.setattr(rpc, 'w3', provider)
    rpc.fetch_token_decimals(rpc.DEFAULT_CONFIG['pool_addr'])
    assert 'private-provider-path' not in capsys.readouterr().out


@pytest.mark.parametrize('base, expected', [(None, None), (70, 30)])
def test_no_assumed_priority_fee(monkeypatch, base, expected):
    provider = Mock()
    provider.eth.get_block.return_value = {'baseFeePerGas': base}
    monkeypatch.setattr(sg, 'w3', provider)
    row = SimpleNamespace(transactionHash='tx', blockNumber=10, gasPrice=100, effectiveGasPrice=None)
    sg.enrich_with_gas([row], {'tx': {'gasUsed': 10, 'effectiveGasPrice': 100}})
    assert row.priorityFeePerGas == expected


@pytest.mark.parametrize('command', ['univ3-fetch-rpc', 'univ3-fetch-subgraph', 'univ3-liquidity'])
def test_help_makes_no_requests(command, monkeypatch, capsys):
    import sys
    from univ3_fetcher import cli
    monkeypatch.setattr(sys, 'argv', [command, '--help'])
    with pytest.raises(SystemExit) as ex:
        cli.run_command()
    assert ex.value.code == 0 and '--config' in capsys.readouterr().out


def test_cli_safe_failure(tmp_path, monkeypatch, capsys):
    import sys
    import logging
    from univ3_fetcher import cli
    cfg = tmp_path / 'cfg.yml'
    cfg.write_text('broken: [private-example')
    monkeypatch.setattr(sys, 'argv', ['univ3-fetch-rpc', '--config', str(cfg)])
    def fail():
        logging.warning('private-example')
        raise OSError('private-example')
    monkeypatch.setattr(rpc, 'main', fail)
    with pytest.raises(SystemExit) as ex:
        cli.run_command()
    assert ex.value.code != 0 and 'private-example' not in str(ex.value)
    assert 'private-example' not in ''.join(capsys.readouterr())
