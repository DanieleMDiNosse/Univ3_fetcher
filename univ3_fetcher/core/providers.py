"""Credential handling shared by local downloaders. Never pass a key to another host."""
import os
import re

GATEWAY_URL = 'https://gateway.thegraph.com/api/subgraphs/id/5zvR82QoaXYFyDEKLZ9t6v9adgnptxYpKpSbxtgVENFV'


def gateway_headers(endpoint):
    if re.fullmatch(r'https://gateway\.thegraph\.com/api/subgraphs/id/[A-Za-z0-9]+', endpoint or ''):
        key = os.environ.get('THEGRAPH_API_KEY', '').strip()
        if key:
            return {'Authorization': f'Bearer {key}'}
    return {}


def rpc_urls(settings):
    urls = settings.get('json_rpc_urls', [])
    if urls == [] and os.environ.get('ETH_RPC_URL'):
        urls = [os.environ['ETH_RPC_URL']]
    if not isinstance(urls, list) or not urls or not all(isinstance(x, str) and x.strip() for x in urls):
        raise ValueError('Set ETH_RPC_URL or supply json_rpc_urls as a non-empty list of endpoint strings')
    return [x.strip() for x in urls]
