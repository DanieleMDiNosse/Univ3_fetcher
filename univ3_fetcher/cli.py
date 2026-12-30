"""Offline first-run tools for an installed Univ3 Fetcher distribution."""
import argparse
import json
import logging
import sys
import os
from importlib.resources import files
from pathlib import Path

import pandas as pd

from univ3_fetcher import __version__
from univ3_fetcher.core.event_store import read_events, write_events


def main(argv=None):
    parser = argparse.ArgumentParser(prog='univ3', description=__doc__,
        epilog='Live commands: univ3-fetch-rpc, univ3-fetch-subgraph, univ3-liquidity, univ3-streamlit.')
    parser.add_argument('--version', action='version', version=f'%(prog)s {__version__}')
    commands = parser.add_subparsers(dest='command', required=True)
    init = commands.add_parser('init', help='Create a local template without overwriting existing files.')
    init.add_argument('kind', nargs='?', choices=['events', 'liquidity'], default='events')
    commands.add_parser('demo', help='Write and read a five-event Ethereum sample without network access.')
    args = parser.parse_args(argv)
    try:
        if args.command == 'init':
            name = 'liquidity_config.yml' if args.kind == 'liquidity' else 'data_fetch_config.yml'
            template = files('univ3_fetcher.config').joinpath('default_configs', name)
            with open(name, 'xb', opener=lambda path, flags: os.open(path, flags, 0o600)) as stream:
                stream.write(template.read_bytes())
            print(f'Created {name}. Set ETH_RPC_URL before downloading; The Graph also needs THEGRAPH_API_KEY.')
            return
        source = json.loads(files('univ3_fetcher').joinpath('sample.json').read_text(encoding='utf-8'))
        path = Path('sample.parquet')
        write_events(pd.DataFrame(source['events'], dtype=object), path, source='rpc', pool=source['pool'])
        frame = read_events(path, source='rpc', pool=source['pool'])
        print(f'{len(frame)} events • Ethereum USDC/WETH • {path} • offline sample')
        print(frame[['blockNumber', 'logIndex', 'eventType', 'L_after', 'price']].to_string(index=False))
        print('Price: USDC per WETH. Amounts in the file are integers in token base units.')
    except FileExistsError:
        parser.error('Output exists. Use an empty directory or move the existing file first.')


def run_command():
    """Isolate provider errors from terminal output in installed commands."""
    from univ3_fetcher.core.harvesters import rpc_harvester, subgraph_harvester
    from univ3_fetcher.core.liquidity import animator

    commands = {
        'univ3-fetch-rpc': (rpc_harvester, 'Download events from an Ethereum archive node.'),
        'univ3-fetch-subgraph': (subgraph_harvester, 'Download events from a subgraph and Ethereum receipts.'),
        'univ3-liquidity': (animator, 'Render a liquidity animation from snapshots.'),
    }
    name = Path(sys.argv[0]).stem
    module, description = commands[name]
    is_animation = module is animator
    filename = 'liquidity_config.yml' if is_animation else 'data_fetch_config.yml'
    variable = 'LIQUIDITY_CONFIG_PATH' if is_animation else 'DATA_FETCH_CONFIG_PATH'
    parser = argparse.ArgumentParser(prog=name, description=description)
    parser.add_argument('--config', type=Path, default=os.environ.get(variable, filename),
                        help=f'Local YAML configuration (default: {filename}).')
    path = parser.parse_args().config.expanduser().resolve()
    if not path.is_file():
        parser.error('No configuration file. Run univ3 init' + (' liquidity' if is_animation else '') + ' first.')
    previous = os.environ.get(variable)
    previous_log = logging.root.manager.disable
    try:
        os.environ[variable] = str(path)
        # Third-party retry messages sometimes include private endpoint URLs.
        logging.disable(logging.CRITICAL)
        if not is_animation:
            module.CONFIG_PATH = str(path)
        module.main()
    except FileExistsError:
        parser.error('Existing output. Use a fresh directory or resume with its original checkpoint.')
    except PermissionError:
        parser.error('Access denied. Check the provider key, subgraph permissions and writable paths.')
    except Exception as exc:
        # YAML, Web3 and provider exceptions may echo a credential or a complete request.
        parser.error(f'{type(exc).__name__}: check configuration, provider availability and checkpoint compatibility.')
    finally:
        logging.disable(previous_log)
        if previous is None:
            os.environ.pop(variable, None)
        else:
            os.environ[variable] = previous


if __name__ == '__main__':
    main()
