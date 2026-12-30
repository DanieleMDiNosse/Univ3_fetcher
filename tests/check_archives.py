"""Check release contents without extracting files or printing matched values."""
import re
import sys
import tarfile
import zipfile
from pathlib import Path, PurePosixPath


RESOURCES = {
    'univ3_fetcher/sample.json',
    'univ3_fetcher/config/default_configs/data_fetch_config.yml',
    'univ3_fetcher/config/default_configs/liquidity_config.yml',
}
SOURCE_FILES = {
    'LICENSE', 'README.md', 'SECURITY.md', 'STRUCTURE.md', 'CHANGELOG.md',
    'docs/assets/event-window.png', 'docs/VALIDATION.md', 'requirements.txt',
    'tests/check_distribution.py', 'tests/check_archives.py', 'tests/conftest.py',
    'scripts/render_example.py', 'scripts/fetch_rpc.py', 'scripts/fetch_subgraph.py',
    'scripts/liquidity_animator.py', 'pyproject.toml', 'setup.py', 'MANIFEST.in',
}
# Additional tripwire for private provider paths. Short fake test URLs are intentional.
PRIVATE_PATH = re.compile(
    rb'(?:gateway\.thegraph\.com/api/[^/\s"\']{12,}/subgraphs/|'
    rb'\.infura\.io/v3/[\w-]{12,}|\.llamarpc\.com/(?:rpc/)?[\w-]{12,}|'
    rb'\.llamanodes\.com/(?:rpc/)?[\w-]{12,}|-----BEGIN [A-Z ]*PRIVATE KEY-----)',
    re.IGNORECASE,
)


def inspect_members(members, *, source):
    seen = set()
    for name, contents in members:
        path = PurePosixPath(name)
        if path.is_absolute() or '..' in path.parts or '\\' in name or name in seen:
            raise ValueError('Unsafe or duplicate archive member')
        seen.add(name)
        allowed = name in RESOURCES or re.fullmatch(r'univ3_fetcher/(?:\w+/)*\w+\.py', name)
        if source:
            allowed = allowed or name in SOURCE_FILES or name in {'setup.cfg', 'PKG-INFO'} or re.fullmatch(
                r'tests/test_\w+\.py|univ3_fetcher\.egg-info/(?:PKG-INFO|[\w.]+\.txt)', name)
        else:
            allowed = allowed or re.fullmatch(
                r'univ3_fetcher-[\w.]+\.dist-info/(?:METADATA|WHEEL|RECORD|licenses/LICENSE|[\w.]+\.txt)', name)
        if not allowed or {'data', 'runs', 'downloads', '__pycache__'}.intersection(path.parts):
            raise ValueError(f'Unexpected file in distribution: {name}')
        if PRIVATE_PATH.search(contents):
            raise ValueError(f'Possible embedded credential in {name}')
    expected = RESOURCES | (SOURCE_FILES if source else set())
    if not expected <= seen:
        raise ValueError(f'Missing distribution files: {sorted(expected - seen)}')
    return len(seen)


def source_members(archive, root):
    for member in archive:
        if member.isdir():
            continue
        if not member.isfile():
            raise ValueError('Non-regular source member')
        name = PurePosixPath(member.name).relative_to(root).as_posix()
        with archive.extractfile(member) as stream:
            yield name, stream.read()


def main(folder):
    wheel, = folder.glob('*.whl')
    source, = folder.glob('*.tar.gz')
    with zipfile.ZipFile(wheel) as archive:
        members = ((item.filename, archive.read(item)) for item in archive.infolist() if not item.is_dir())
        print('Wheel files checked:', inspect_members(members, source=False))
    with tarfile.open(source) as archive:
        members = source_members(archive, source.name.removesuffix('.tar.gz'))
        print('Source files checked:', inspect_members(members, source=True))


if __name__ == '__main__':
    main(Path(sys.argv[1]))
