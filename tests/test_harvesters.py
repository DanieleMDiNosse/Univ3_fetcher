from types import SimpleNamespace
from unittest.mock import Mock, patch
import json

import pandas as pd
import pytest


@pytest.fixture
def modules(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DATA_FETCH_CONFIG_PATH", str(tmp_path / "absent"))
    with patch("eth_defi.provider.multi_provider.create_multi_provider_web3", side_effect=AssertionError("network on import")):
        from univ3_fetcher.core.harvesters import rpc_harvester, subgraph_harvester
    return rpc_harvester, subgraph_harvester


def test_import(modules):
    assert all(callable(m.main) for m in modules)


def test_rpc_bounds_and_split(modules, monkeypatch):
    rpc, _ = modules
    def logs(f):
        if f['fromBlock'] != f['toBlock']:
            raise ValueError('exceeds max results range 1-2')
        return [f['fromBlock']]
    eth = SimpleNamespace(block_number=2, get_logs=logs, get_block=lambda n: {'timestamp': n+1})
    monkeypatch.setattr(rpc, 'w3', SimpleNamespace(eth=eth))
    monkeypatch.setattr(rpc, '_block_cache', {})
    monkeypatch.setattr(rpc, 'POOL', 'pool')
    monkeypatch.setattr(rpc, 'CHUNK_SIZE_BLOCKS', 2)
    assert rpc.block_for_timestamp(4) == 3
    assert rpc.block_for_timestamp(0, 'end') == -1
    assert list(rpc.get_logs_chunked_any([], 1, 2)) == [1, 2]
    assert rpc.SWAP_TOPIC0.startswith('0x')


@pytest.mark.parametrize('index', [0, 1])
def test_atomic_chunk(modules, tmp_path, index):
    path = tmp_path / 'blocks_1_2.parquet'
    path.write_bytes(b'old')
    with patch('pyarrow.parquet.write_table', side_effect=OSError), pytest.raises(OSError):
        modules[index].write_chunk(pd.DataFrame({'logIndex': [1]}), tmp_path, 1, 2,
                                   source=['rpc', 'subgraph'][index], pool='test')
    assert path.read_bytes() == b'old'


def test_missing_liquidity(modules, monkeypatch):
    _, sg = modules
    monkeypatch.setattr(sg, 'w3', Mock())
    row = SimpleNamespace(eventType='swap_x2y', transactionHash='tx', blockNumber=1, logIndex=1, liquidityAfter_event=None)
    with pytest.raises(RuntimeError):
        sg.enrich_swaps_with_liquidity([row], {})


def test_missing_page(modules, monkeypatch):
    _, sg = modules
    monkeypatch.setattr(sg, 'PAGE_SIZE', 4)
    monkeypatch.setattr(sg, 'gql', lambda *args: {})
    with pytest.raises((KeyError, RuntimeError)):
        list(sg.merged_event_stream('pool', 1, 3))


@pytest.fixture
def graph(modules, monkeypatch):
    _, sg = modules
    cfg = dict(sg.DEFAULT_CONFIG, start_ts=1, end_ts=2, subgraph_page_size=1, chunk_events=1,
               graph_url='offline', json_rpc_urls=['offline'], out_dir='chunks', checkpoint_path='checkpoint')
    monkeypatch.setattr(sg, 'load_config', lambda _: cfg)
    monkeypatch.setattr(sg, 'create_multi_provider_web3', Mock())
    monkeypatch.setattr(sg, 'PAGE_SIZE', 1)
    monkeypatch.setattr(sg, 'find_first_event_block', lambda *_: 1)
    monkeypatch.setattr(sg, 'fetch_pool_state_and_decimals_at_block', lambda *_: (1, 2**96, 0, 18, 18))
    def gql(query, v):
        name = {sg.Q_MINT_PAGE:'mints', sg.Q_SWAP_PAGE:'swaps', sg.Q_BURN_PAGE:'burns'}[query]
        items = [dict(id=i, timestamp=b, transaction=dict(blockNumber=b, id=i), logIndex=idx,
                      amount='1', amount0='1', amount1='0', tickLower=-1, tickUpper=1)
                 for i,b,idx in [('z',1,2), ('y',1,3), ('a',2,1)]
                 if name=='mints' and v['lo'] <= b < v['hi'] and i > v['afterId']]
        return {name: sorted(items, key=lambda x:x['id'])[:v['n']]}
    monkeypatch.setattr(sg, 'gql', gql)
    return sg


def test_pagination(graph):
    assert [ev['id'] for _,ev in graph.merged_event_stream('pool',1,3)] == ['z','y','a']


def test_resume(graph, tmp_path, monkeypatch):
    write = graph.write_chunk
    def interrupt(df, root, fb, lb, **kwargs):
        if fb == 2:
            raise OSError('stop')
        return write(df, root, fb, lb, **kwargs)
    monkeypatch.setattr(graph, 'write_chunk', interrupt)
    with pytest.raises(OSError, match='stop'):
        graph.run_harvester()
    assert json.loads((tmp_path/'checkpoint').read_text())['events_written'] == 2
    monkeypatch.setattr(graph, 'write_chunk', write)
    graph.run_harvester()
    df = pd.read_parquet(next((tmp_path/'data').glob('*.parquet')))
    assert list(map(int, df.L_after)) == [2,3,4]
    (tmp_path/'chunks/blocks_1_1.parquet').unlink()
    with pytest.raises(RuntimeError):
        graph.run_harvester()


def test_preserve_output(graph, tmp_path):
    path = tmp_path/'chunks'
    path.mkdir()
    (path/'keep').touch()
    with pytest.raises(FileExistsError):
        graph.run_harvester()
    assert (path/'keep').exists()


def test_rpc_resume(modules, monkeypatch, tmp_path):
    rpc, _ = modules
    provider = Mock()
    provider.eth.block_number = 2
    provider.eth.get_block.side_effect = lambda n: {'timestamp': n}
    functions = provider.eth.contract.return_value.functions
    functions.slot0.return_value.call.return_value = (2**96, 0)
    functions.liquidity.return_value.call.return_value = 10
    cfg = dict(rpc.DEFAULT_CONFIG, start_ts=1, end_ts=2, chunk_size_blocks=1,
               compute_price_column=False, json_rpc_urls=['offline'], out_dir='chunks', checkpoint_path='ck')
    monkeypatch.setattr(rpc, 'load_config', lambda _: cfg)
    monkeypatch.setattr(rpc, 'create_multi_provider_web3', Mock(return_value=provider))
    provider.eth.get_logs.return_value = []
    (tmp_path/'chunks').mkdir()
    keep = tmp_path/'chunks/keep'
    keep.touch()
    with pytest.raises(FileExistsError):
        rpc.main()
    keep.unlink()
    rpc.main()
    assert json.loads((tmp_path/'ck').read_text())['next_from_block'] == 3
    cfg['out_dir'] = 'elsewhere'
    with pytest.raises(RuntimeError):
        rpc.main()


@pytest.mark.parametrize('name', ['batch_fetch_origins', 'batch_fetch_gas'])
def test_rpc_metadata_failure(modules, monkeypatch, name):
    rpc, _ = modules
    provider = Mock()
    provider.eth.get_transaction.side_effect = OSError
    provider.eth.get_transaction_receipt.side_effect = OSError
    monkeypatch.setattr(rpc, 'w3', provider)
    with pytest.raises((OSError, RuntimeError)):
        getattr(rpc, name)(['tx'])


def test_precision(modules, monkeypatch):
    rpc, _ = modules
    monkeypatch.setattr(rpc, 'get_logs_chunked_any', lambda *_: [1])
    monkeypatch.setattr(rpc, 'batch_fetch_origins', lambda _: {'tx': 'from'})
    for key, value in dict(PARALLEL_WORKERS=1, SKIP_GAS_DATA=True, COMPUTE_PRICE=False, BATCH_RECEIPT_SIZE=1).items():
        monkeypatch.setattr(rpc, key, value, raising=False)
    common = dict(blockNumber=1, transactionHash='tx')
    rows = [dict(common, logIndex=1, eventType='Mint', tickLower=-1, tickUpper=1, liquidityDelta=2**55+1),
            dict(common, logIndex=2, eventType='swap_x2y', liquidityAfter_event=1, sqrtPriceX96_event=2**96, tick_event=0, liquidityDelta=None)]
    monkeypatch.setattr(rpc, 'process_logs_parallel', lambda *_: rows)
    df = rpc.process_window(1,1,1,2**96,0)['df_chunk']
    assert int(df.liquidityDelta.iloc[0]) == 2**55+1


def test_first_event_invalid(modules, monkeypatch):
    _, sg = modules
    monkeypatch.setattr(sg, 'gql', lambda *_: {'s': [{}], 'm': [], 'b': []})
    with pytest.raises((RuntimeError, KeyError)):
        sg.find_first_event_block('pool', 1)


def test_graph_error_redacted(modules, monkeypatch):
    _, sg = modules
    monkeypatch.setattr(sg.requests, 'post', Mock(side_effect=OSError('private endpoint')))
    monkeypatch.setattr(sg.time, 'sleep', Mock())
    with pytest.raises(RuntimeError, match='GraphQL'):
        sg.gql('query', {})


@pytest.mark.parametrize('url,authorized', [
    ('https://gateway.thegraph.com/api/subgraphs/id/demo', True),
    ('https://gateway.thegraph.com.other.invalid/api/subgraphs/id/demo', False),
    ('http://gateway.thegraph.com/api/subgraphs/id/demo', False),
    ('https://gateway.thegraph.com/api/existing/subgraphs/id/demo', False),
])
def test_gateway_key_scope(modules, monkeypatch, url, authorized):
    _, sg = modules
    monkeypatch.setenv('THEGRAPH_API_KEY', 'unit-test-only')
    monkeypatch.setattr(sg, 'GRAPH_URL', url)
    post = Mock()
    post.return_value.status_code = 200
    post.return_value.json.return_value = {'data': {'swaps': []}}
    monkeypatch.setattr(sg.requests, 'post', post)
    assert sg.gql('query', {}) == {'swaps': []}
    assert post.call_args.args == (url,)
    assert post.call_args.kwargs['headers'] == ({'Authorization': 'Bearer unit-test-only'} if authorized else {})
    assert post.call_args.kwargs['allow_redirects'] is False


@pytest.mark.parametrize('status', [200, 401, 403])
def test_gateway_refusal_is_final(modules, monkeypatch, status):
    _, sg = modules
    monkeypatch.setattr(sg, 'GRAPH_URL', 'https://gateway.thegraph.com/api/subgraphs/id/demo')
    post = Mock()
    post.return_value.status_code = status
    post.return_value.json.return_value = {'errors': [{'message': 'auth error: private details'}]}
    monkeypatch.setattr(sg.requests, 'post', post)
    monkeypatch.setattr(sg.time, 'sleep', Mock())
    with pytest.raises(PermissionError, match='authentication') as err:
        sg.gql('query', {})
    assert 'private details' not in str(err.value)
    post.assert_called_once()


def test_graph_missing_gas(modules):
    _, sg = modules
    with pytest.raises(RuntimeError):
        sg.enrich_with_gas([SimpleNamespace(transactionHash='tx')], {'tx': None})


def test_graph_empty_window(graph, monkeypatch):
    monkeypatch.setattr(graph, 'find_first_event_block', lambda *_: None)
    assert graph.run_harvester() is None

def test_other_run_not_overwritten(graph, tmp_path):
    dest = tmp_path / 'data' / (graph.DEFAULT_CONFIG['pool_addr'] + '.parquet')
    dest.parent.mkdir()
    dest.write_bytes(b'prior run')
    with pytest.raises(FileExistsError):
        graph.run_harvester()
    assert dest.read_bytes() == b'prior run'
