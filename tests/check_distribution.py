"""Run from outside the checkout, after installing the built wheel."""
from importlib.metadata import distribution
from importlib.resources import files
from univ3_fetcher import __version__

package = distribution('univ3-fetcher')
assert package.version == __version__
assert files('univ3_fetcher').joinpath('sample.json').is_file()
assert package.requires, 'Built package lost dependency metadata'
assert {e.name for e in package.entry_points} == {
    'univ3', 'univ3-fetch-rpc', 'univ3-fetch-subgraph', 'univ3-streamlit', 'univ3-liquidity',
}
assert all(callable(e.load()) for e in package.entry_points)
configs = files('univ3_fetcher.config').joinpath('default_configs')
assert {p.name for p in configs.iterdir()} == {'data_fetch_config.yml', 'liquidity_config.yml'}
print('Installed package, commands and bundled templates OK')
