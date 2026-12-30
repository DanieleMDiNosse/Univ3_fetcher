"""Importing this package must never start a network download."""

__all__ = ["subgraph_main", "rpc_main"]


def subgraph_main():
    from .subgraph_harvester import main
    return main()


def rpc_main():
    from .rpc_harvester import main
    return main()
