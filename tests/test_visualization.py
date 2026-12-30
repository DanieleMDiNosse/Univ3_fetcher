import subprocess
import sys
from datetime import datetime, timezone
from io import StringIO
from pathlib import Path
from unittest.mock import Mock

import pandas as pd
import pytest
import yaml


@pytest.fixture
def animator(tmp_path, monkeypatch):
    cfg = dict(pool_id='0x' + '1'*40, use_subgraph=True, subgraph='dummy', eth_rpc_url='dummy',
               start_ts=11, end_ts=22, step_seconds=10, xlog=True, max_ticks_per_snapshot=10,
               anim_fps=2, out_gif='test.gif', title_prefix='test', graphql_delay_sec=0,
               out_dir=str(tmp_path), avg_block_time_sec=12, rpc_retries=1, rpc_backoff_base=0,
               concurrent_blocks=1, tick_pagination_page=2, use_cursor_pagination=True,
               tick_window=13, save_liquidity_gross=False)
    path = tmp_path / 'cfg.yml'
    path.write_text(yaml.safe_dump(cfg))
    monkeypatch.setenv('LIQUIDITY_CONFIG_PATH', str(path))
    from univ3_fetcher.core.liquidity import animator as mod
    if hasattr(mod, '_configure'):
        mod._configure()
    return mod


def test_import_without_config(tmp_path, monkeypatch):
    monkeypatch.setenv('LIQUIDITY_CONFIG_PATH', str(tmp_path / 'missing'))
    subprocess.run([sys.executable, '-c', 'import univ3_fetcher.core.liquidity.animator'], check=True)


@pytest.mark.parametrize('tick,expected', [(0,[80,100,90]), (-2,[100,120,110]), (1,[90,110,100])])
def test_anchored_window(animator, tick, expected):
    ticks = pd.DataFrame(dict(tickIdx=[1,-1,0], liquidityNet=['-10','0','20']))
    edges, values = animator.ticks_to_profile(ticks, tick, 100, 6, 6)
    assert list(values) == expected
    assert all(edges[1:] > edges[:-1])


def test_asof(animator, monkeypatch):
    monkeypatch.setattr(animator, '_get_genesis_timestamp', lambda: 0)
    monkeypatch.setattr(animator, '_get_block_by_number', lambda n: {'timestamp': hex(10*n)})
    assert [animator.fetch_block_by_timestamp(t, latest_info=(3,30)) for t in (10,19,30)] == [1,1,3]
    with pytest.raises(ValueError):
        animator.fetch_block_by_timestamp(31, latest_info=(3,30))


def test_queries(animator, monkeypatch):
    def query(endpoint, q, args):
        assert '$after' not in q and '$cursor' not in q
        if 'ticks(' in q:
            assert '$lower' not in q
            return {'ticks': []}
        assert '$start: BigInt!' in q
        return {'mints': [], 'burns': []}
    monkeypatch.setattr(animator, '_graphql', query)
    animator.fetch_ticks_at_block('pool', 1)
    animator.fetch_mint_burn_timestamps('pool', 1, 2)


def test_snapshot_limit(animator, monkeypatch):
    monkeypatch.setattr(animator, 'MAX_TICKS_PER_SNAPSHOT', 1)
    monkeypatch.setattr(animator, '_graphql', lambda *args: {'ticks': [dict(tickIdx=i, liquidityNet=1) for i in range(2)]})
    with pytest.raises(ValueError):
        animator.fetch_ticks_at_block('pool', 1)


def test_checkpoint(animator, monkeypatch):
    m = animator
    monkeypatch.setattr(m, '_get_latest_block_number_and_ts', lambda: (5,50))
    monkeypatch.setattr(m, 'fetch_block_by_timestamp', lambda ts, **kw: ts//10)
    monkeypatch.setattr(m, 'fetch_mint_burn_timestamps', lambda *args: [])
    token = dict(decimals=6, symbol='A')
    big = 2**90+1
    monkeypatch.setattr(m, 'fetch_pool_state_at_block', lambda *args: dict(tick=0, liquidity=str(big), token0=token, token1=token))
    ticks = Mock(return_value=pd.DataFrame(dict(tickIdx=[-1,1], liquidityNet=['1','-1'])))
    monkeypatch.setattr(m, 'fetch_ticks_at_block', ticks)
    m.main()
    frames, meta = m.load_snapshots_from_subgraph(m.POOL_ID)
    assert frames.pool_liquidity.tolist() == [big,big]
    assert 'subgraph' not in meta
    ticks.assert_called_once_with(m.POOL_ID, 1, -13, 13)
    assert (m.RUN_DIR / 'test.gif').read_bytes().startswith(b'GIF')


def test_preview_and_time():
    from univ3_fetcher.ui import streamlit_app as ui
    df = pd.DataFrame({'amount': [1,2**53+1]})
    assert ui.prepare_preview_dataframe(df).amount.tolist() == ['1',str(2**53+1)]
    dt = datetime(2023,1,1)
    assert ui.parse_default_timestamp(dt, None) == dt.replace(tzinfo=timezone.utc)


def test_launcher(monkeypatch):
    from univ3_fetcher.ui import streamlit_app as ui
    run = Mock(return_value=Mock(returncode=0))
    monkeypatch.setattr(subprocess, 'run', run)
    monkeypatch.setattr(sys, 'argv', ['univ3-streamlit','--server.headless=true'])
    assert ui.launch() == 0
    assert run.call_args.args[0] == [
        sys.executable, '-m', 'streamlit', 'run', str(Path(ui.__file__).resolve()),
        '--server.address=127.0.0.1', '--server.headless=true',
    ]
    monkeypatch.setattr(sys, 'argv', ['univ3-streamlit', '--server.address', '0.0.0.0'])
    with pytest.raises(SystemExit):
        ui.launch()
    run.assert_called_once()


RPC_URLS = ['https://rpc.invalid/v2/mock-secret', 'https://other.invalid/?key=mock-query']
GRAPH_URL = 'https://graph.invalid/api/mock-graph/subgraphs/id/example'
GATEWAY = 'https://gateway.thegraph.com/api/subgraphs/id/5zvR82QoaXYFyDEKLZ9t6v9adgnptxYpKpSbxtgVENFV'
PROVIDER_OUTPUT = (
    f'{GRAPH_URL} {RPC_URLS[0]}\n'
    "HTTPSConnectionPool(host='rpc.invalid'): Max retries exceeded with url: /v2/mock-secret\n"
    'Invalid URL /api/mock-graph/subgraphs/id/example\n'
    'Authorization: Bearer mock-key\n'
    'Provider returned an error:\n  mock-details\n'
    'Building profiles:  37%|###| 3/8 mock-query\n'
)


def test_public_config_is_safe_before_launch(tmp_path):
    from univ3_fetcher.ui import streamlit_app as ui
    payload = dict(pool_addr='pool', graph_url=GRAPH_URL, json_rpc_urls=RPC_URLS)
    cfg = ui.write_config_file(tmp_path, payload)
    assert yaml.safe_load(cfg.read_text()) == {'pool_addr': 'pool'}
    assert payload['graph_url'] == GRAPH_URL


def test_provider_fragments_never_reach_log(tmp_path, monkeypatch):
    from univ3_fetcher.ui import streamlit_app as ui
    payload = dict(pool_addr='pool', graph_url=GRAPH_URL, json_rpc_urls=RPC_URLS)
    cfg = ui.write_config_file(tmp_path, payload)
    process = Mock(stdout=StringIO(PROVIDER_OUTPUT))
    process.wait.return_value = 1
    monkeypatch.setattr(subprocess, 'Popen', Mock(return_value=process))
    monkeypatch.setattr(ui.st, 'session_state', {})
    success, log_path = ui.execute_fetch(Mock(), cfg, payload)
    assert not success
    for text in [log_path.read_text(), ui.st.session_state[ui.LOG_STATE_KEY]]:
        assert 'mock-' not in text and '.invalid' not in text
        assert '37%' in text


@pytest.mark.parametrize('interrupt', [False, True])
def test_isolated_fetch(tmp_path, monkeypatch, interrupt):
    from univ3_fetcher.ui import streamlit_app as ui
    payload = dict(pool_addr='pool', graph_url=GRAPH_URL, json_rpc_urls=RPC_URLS)
    cfg = ui.write_config_file(tmp_path, payload)
    private_paths = []

    def start(command, **kwargs):
        assert Path(kwargs['cwd']) == tmp_path / 'runtime'
        path = Path(kwargs['env']['DATA_FETCH_CONFIG_PATH'])
        private_paths.append(path)
        assert not path.is_relative_to(tmp_path)
        assert path.stat().st_mode & 0o077 == 0
        assert yaml.safe_load(path.read_text()) == payload
        assert yaml.safe_load(cfg.read_text()) == {'pool_addr': 'pool'}
        if interrupt:
            raise KeyboardInterrupt
        process = Mock(stdout=StringIO('Streaming events from subgraph…\n' + PROVIDER_OUTPUT))
        process.wait.return_value = 0
        return process

    monkeypatch.setattr(subprocess, 'Popen', start)
    monkeypatch.setattr(ui.st, 'session_state', {})
    if interrupt:
        with pytest.raises(KeyboardInterrupt):
            ui.execute_fetch(Mock(), cfg, payload)
    else:
        success, log_path = ui.execute_fetch(Mock(), cfg, payload)
        assert success
        for text in [log_path.read_text(), ui.st.session_state[ui.LOG_STATE_KEY]]:
            assert 'Streaming events' in text and '37%' in text
            assert 'mock-' not in text and '.invalid' not in text
        assert ui.load_combined_frame('pool', tmp_path / 'runtime') is None
    assert len(private_paths) == 1 and not private_paths[0].exists()
    assert yaml.safe_load(cfg.read_text()) == {'pool_addr': 'pool'}


@pytest.fixture
def ui_app(tmp_path, monkeypatch):
    from streamlit.testing.v1 import AppTest
    from univ3_fetcher.ui import streamlit_app as ui
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv('THEGRAPH_API_KEY', raising=False)
    (tmp_path / 'data_fetch_config.yml').write_text(yaml.safe_dump(dict(
        pool_addr='0x' + '1' * 40, subgraph_page_size=173,
        graph_url=GRAPH_URL, json_rpc_urls=RPC_URLS,
    )))
    monkeypatch.setattr(subprocess, 'Popen', Mock(side_effect=AssertionError))
    app = AppTest.from_file(ui.__file__).run(timeout=10)
    assert not app.exception
    return app


def test_ui_defaults_from_working_directory(ui_app, tmp_path):
    fields = {box.label: box.value for box in ui_app.text_input}
    assert fields['Destination folder'] == str(tmp_path / 'downloads')
    assert fields['Output directory'] == str(tmp_path / 'runs')
    assert fields['Pool address'] == '0x' + '1' * 40
    assert next(box.value for box in ui_app.number_input if box.label == 'Subgraph page size') == 173


def test_ui_endpoint_fields_and_tuning(ui_app):
    from streamlit.proto.TextInput_pb2 import TextInput
    fields = [box for box in ui_app.text_input if box.label in {
        'JSON-RPC endpoints', 'Subgraph endpoint', 'Ethereum RPC URL',
    }]
    assert len(fields) == 4
    assert all(box.proto.type == TextInput.PASSWORD and not box.value for box in fields)
    assert all('api.thegraph.com' not in box.proto.placeholder for box in fields)
    labels = {box.label for box in ui_app.number_input}
    assert not labels & {'Parallel workers', 'Chunk size (blocks)', 'Avg block time (seconds)'}
    assert {'Batch size for metadata RPC', 'Subgraph page size', 'Chunk events (flush frequency)'} <= labels
    ui_app.radio(key='liq_data_source').set_value('CSV files').run()
    assert not ui_app.exception
    assert not {box.label for box in ui_app.number_input} & {'RPC retries', 'Step size (seconds)'}


@pytest.mark.parametrize('animation', [False, True])
def test_ui_gateway_and_safe_errors(ui_app, tmp_path, monkeypatch, animation):
    monkeypatch.setenv('THEGRAPH_API_KEY', 'mock-key')
    captured = {}

    def start(command, **kwargs):
        key = 'LIQUIDITY_CONFIG_PATH' if animation else 'DATA_FETCH_CONFIG_PATH'
        path = Path(kwargs['env'][key])
        captured.update(path=path, config=yaml.safe_load(path.read_text()),
                        mode=path.stat().st_mode, cwd=Path(kwargs['cwd']))
        process = Mock(stdout=StringIO(PROVIDER_OUTPUT))
        process.wait.return_value = 1
        return process

    monkeypatch.setattr(subprocess, 'Popen', start)
    if animation:
        ui_app.text_input(key='liq_rpc').set_value(RPC_URLS[0])
    else:
        rpc_fields = [box for box in ui_app.text_input if box.label == 'JSON-RPC endpoints']
        assert len(rpc_fields) == 1
        rpc_fields[0].set_value('  '.join(RPC_URLS))
    ui_app.button[int(animation)].click().run()
    assert not ui_app.exception and ui_app.error
    assert captured, [error.value for error in ui_app.error]
    config = captured['config']
    assert config['subgraph' if animation else 'graph_url'] == GATEWAY
    assert 'mock-key' not in str(config)
    assert not captured['path'].exists() and captured['mode'] & 0o077 == 0
    if animation:
        assert config['eth_rpc_url'] == RPC_URLS[0]
        assert config['avg_block_time_sec'] == 12.0
        assert captured['cwd'] == tmp_path
    else:
        assert config['json_rpc_urls'] == RPC_URLS
        assert not {'chunk_size_blocks', 'parallel_workers'} & config.keys()
        for path in (tmp_path / 'downloads').rglob('*'):
            if path.is_file():
                assert 'mock-' not in path.read_text() and GATEWAY not in path.read_text()
    shown = '\n'.join(item.value for item in [*ui_app.error, *ui_app.code, *ui_app.markdown])
    assert '37%' in shown and 'mock-' not in shown and '.invalid' not in shown


def test_ui_no_raw_startup_traceback(ui_app, monkeypatch):
    start = Mock(side_effect=OSError('provider mock-secret'))
    monkeypatch.setattr(subprocess, 'Popen', start)
    ui_app.text_input(key='liq_rpc').set_value(RPC_URLS[0])
    ui_app.text_input(key='liq_subgraph').set_value(GRAPH_URL)
    ui_app.button(key='liq_run').click().run()
    start.assert_called_once()
    assert not ui_app.exception and ui_app.error
    assert not any('mock-secret' in item.value for item in [*ui_app.error, *ui_app.code])


def test_ui_validation(ui_app):
    app = ui_app
    app.button[-1].click().run()
    assert any('endpoint' in e.value.lower() for e in app.error)
    app.text_input[0].set_value('bad')
    for box in app.text_input:
        if box.label == 'Pool address':
            box.set_value('bad')
    app.button[-1].click().run()
    assert any('pool address' in e.value.lower() for e in app.error)


def test_csv_window(animator, tmp_path, monkeypatch):
    ticks = tmp_path / 'ticks.csv'
    pools = tmp_path / 'pools.csv'
    ticks.write_text('t,block,tickIdx,liquidityNet\n11,1,0,1\n22,2,0,1\n')
    pools.write_text('t,block,tick,liquidity\n11,1,0,1\n22,2,0,1\n')
    monkeypatch.setattr(animator, 'CSV_TICKS', ticks)
    monkeypatch.setattr(animator, 'CSV_POOLS', pools)
    monkeypatch.setitem(animator.RUN_CONFIG, 'decimals0', 6)
    monkeypatch.setitem(animator.RUN_CONFIG, 'decimals1', 18)
    assert animator.load_snapshots_from_csv(animator.POOL_ID)[0].t.tolist() == [11]


def test_empty_window(animator):
    edges, values = animator.ticks_to_profile(pd.DataFrame(), 100, 42, 6, 6)
    assert values.tolist() == [42]
    assert edges[0] <= 1.0001**100 < edges[-1]


def test_no_partial_animation(animator, monkeypatch):
    manifest = animator._initial_manifest([11,21])
    manifest.loc[0, 'status'] = 'done'
    monkeypatch.setattr(animator, 'fetch_and_checkpoint', lambda pool: (manifest, {}))
    with pytest.raises(RuntimeError, match='incomplete'):
        animator.load_snapshots_from_subgraph('pool')


def test_profile_covers_query_bounds(animator):
    ticks = pd.DataFrame(dict(tickIdx=[0], liquidityNet=[5]))
    edges, values = animator.ticks_to_profile(ticks, -2, 10, 6, 6, bounds=(-10,10))
    assert values.tolist() == [10,15]
    assert edges.tolist() == pytest.approx([1.0001**-10, 1, 1.0001**11])


def test_invalid_config(animator, monkeypatch):
    import os
    path = Path(os.environ['LIQUIDITY_CONFIG_PATH'])
    cfg = yaml.safe_load(path.read_text())
    for key, value in [('step_seconds',0), ('anim_fps',0), ('use_subgraph','false'), ('tick_window',-1)]:
        path.write_text(yaml.safe_dump({**cfg, key:value}))
        with pytest.raises(ValueError, match=key):
            animator.load_run_config()


def test_provider_error_not_persisted(animator, monkeypatch):
    monkeypatch.setattr(animator, '_get_latest_block_number_and_ts', lambda: (5,50))
    monkeypatch.setattr(animator, 'fetch_block_by_timestamp', Mock(side_effect=RuntimeError('sensitive')))
    animator.build_or_load_manifest()
    assert 'sensitive' not in animator.MANIFEST_PATH.read_text()


@pytest.mark.parametrize('bad_ticks,bad_pools', [
    ('11,1,0,1', '11,1,0,1\n11,1,2,3'),
    ('11,1,0,1', '11,2,0,1'),
    ('11,1,0,1', '11,1,0,1\n12,2,0,1'),
    ('11,1,0,', '11,1,0,1'),
    ('11,1,0,1', '11,1,0.5,1'),
    ('11,1,0,1\n11,1,0,2', '11,1,0,1'),
])
def test_csv_rejects_unpaired_or_ambiguous_frames(animator, tmp_path, monkeypatch, bad_ticks, bad_pools):
    ticks, pools = tmp_path / 'ticks.csv', tmp_path / 'pools.csv'
    ticks.write_text('t,block,tickIdx,liquidityNet\n' + bad_ticks + '\n')
    pools.write_text('t,block,tick,liquidity\n' + bad_pools + '\n')
    monkeypatch.setattr(animator, 'CSV_TICKS', ticks)
    monkeypatch.setattr(animator, 'CSV_POOLS', pools)
    monkeypatch.setitem(animator.RUN_CONFIG, 'decimals0', 6)
    monkeypatch.setitem(animator.RUN_CONFIG, 'decimals1', 18)
    with pytest.raises(ValueError):
        animator.load_snapshots_from_csv(animator.POOL_ID)
