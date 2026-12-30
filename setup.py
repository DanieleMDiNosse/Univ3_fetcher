"""
Setup configuration for univ3_fetcher package.
"""
from setuptools import setup, find_packages
from pathlib import Path

root = Path(__file__).parent
long_description = (root / "README.md").read_text(encoding="utf-8")
requirements = [line.strip() for line in (root / "requirements.txt").read_text(encoding="utf-8").splitlines()
                if line.strip() and not line.startswith("#")]

setup(
    name="univ3-fetcher",
    version="2.0.0b1",
    url="https://github.com/DanieleMDiNosse/Univ3_fetcher",
    license="GPL-3.0-only",
    description="Download Uniswap v3 pool events to Parquet and reconstruct active liquidity",
    long_description=long_description,
    long_description_content_type="text/markdown",
    author="DanieleMDiNosse",
    packages=find_packages(include=["univ3_fetcher", "univ3_fetcher.*"]),
    python_requires=">=3.11,<3.12",
    package_data={"univ3_fetcher": ["sample.json"], "univ3_fetcher.config": [
        "default_configs/data_fetch_config.yml", "default_configs/liquidity_config.yml"
    ]},
    install_requires=requirements,
    entry_points={
        "console_scripts": [
            "univ3=univ3_fetcher.cli:main",
            "univ3-fetch-subgraph=univ3_fetcher.cli:run_command",
            "univ3-fetch-rpc=univ3_fetcher.cli:run_command",
            "univ3-liquidity=univ3_fetcher.cli:run_command",
            "univ3-streamlit=univ3_fetcher.ui.streamlit_app:launch",
        ],
    },
    classifiers=[
        "Development Status :: 4 - Beta",
        "Intended Audience :: Developers",
        "Intended Audience :: Financial and Insurance Industry",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.11",
    ],
)

