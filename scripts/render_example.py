"""Regenerate the README figure from the packaged Ethereum sample, offline."""
import json
from datetime import datetime, timezone
from pathlib import Path

from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure

ROOT = Path(__file__).resolve().parents[1]


def main():
    sample = json.loads((ROOT / 'univ3_fetcher/sample.json').read_text(encoding='utf-8'))
    events = sample['events']
    if len(events) != 5 or any(a['L_after'] != b['L_before'] for a, b in zip(events, events[1:])):
        raise ValueError('This layout requires the original contiguous five-event sample')
    values = [e['L_after'] / 1e18 for e in events]
    factor = events[1]['L_after'] / events[1]['L_before']
    labels = [e['eventType'].split('_')[0].title() for e in events]
    date = datetime.fromtimestamp(events[0]['timestamp'], timezone.utc).strftime('%Y-%m-%d')
    ink, muted, sea, red = '#102636', '#456071', '#007867', '#b13c55'
    fig = Figure(figsize=(12, 4.65), dpi=150, facecolor='#f6fafb')
    FigureCanvasAgg(fig)
    fig.text(.045, .876, 'Active liquidity after each event', fontsize=22, color=ink, weight='bold')
    fig.text(.046, .794, f'Ethereum  /  USDC–WETH  /  {date} UTC     •     L in units of 10¹⁸',
             fontsize=13, color=muted)
    fig.text(.953, .875, f'{factor:.1f}×', ha='right', color=sea, weight='bold', fontsize=26)
    fig.text(.953, .793, 'after the mint', ha='right', color=muted, fontsize=12)
    ax = fig.add_axes([.045, .235, .91, .49], facecolor='none')
    ax.set_xlim(-.5, len(events) - .5)
    ax.set_ylim(0, max(values) * 1.28)
    ax.axis('off')
    ax.axhline(0, color='#b6c8cf', linewidth=1.5)
    for i, (e, val, name) in enumerate(zip(events, values, labels)):
        color = {'Mint': sea, 'Swap': '#345a93', 'Burn': red}[name]
        ax.bar(i, val, color=color, width=.53)
        ax.annotate(f'{val:,.2f}', (i, val), xytext=(0, 7), textcoords='offset points',
                    ha='center', color=ink, fontsize=14, weight='bold')
        for dy, text, size, tint in [(-20, f'{name}  ·  log {e["logIndex"]}', 12, color),
                                     (-38, f'Block {e["blockNumber"]:,}', 11, muted)]:
            ax.annotate(text, (i, 0), xytext=(0, dy), textcoords='offset points',
                        ha='center', color=tint, fontsize=size)
    fig.text(.045, .025, 'Events are equally spaced in chain order, not elapsed time.',
             fontsize=10, color=muted)
    output = ROOT / 'docs/assets/event-window.png'
    output.parent.mkdir(exist_ok=True, parents=True)
    fig.savefig(output)


if __name__ == '__main__':
    main()
