"""Viking Invest — monthly Investor Update generator (equity book, demo forward-test).

Reproduces the November 2026 Investor Update layout exactly (header band, headline + KPI
tiles, "The engine — Odin", market context, rest of the book, P&L-by-strategy bars,
cumulative P&L line, management-information table, portfolio actions, outlook, disclaimer).

  * NUMBERS are computed live from ../equity-executions.json — never hand-typed.
  * PROSE lives in updates/<YYYY-MM>.json (edit per month; {placeholders} are filled in).
  * "Since last update" = the as_of date of the previous entry in updates/history.json.

Run:   python3 build_investor_update.py --period 2026-12            # build
       python3 build_investor_update.py --period 2026-12 --record   # build + log to history
Out:   out/investor-update-<period>.html / .pdf / .png
Needs: node + playwright (render.js) for PDF/PNG.  See INVESTOR_NOTE_CONVENTIONS.md.
"""
import argparse
import datetime as dt
import html
import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))
EXEC = os.path.join(HERE, '..', 'equity-executions.json')
HIST = os.path.join(HERE, 'updates', 'history.json')
OUT = os.path.join(HERE, 'out')

# Nordic codenames (IP shield) — order = management-information table order.
NICE = [('ma_pull_eq', 'Odin'), ('turtle_soup_eq', 'Thor'), ('holygrail_eq_m15', 'Vidar'),
        ('volbreak_eq', 'Freya'), ('fib_eq', 'Baldr'), ('twob_eq', 'Loki'), ('threepush_eq', 'Tyr'),
        ('turtle_soup_eq_m15', 'Njord'), ('holygrail_eq', 'Heimdall')]
PROVEN = {'ma_pull_eq', 'turtle_soup_eq'}
ODIN = 'ma_pull_eq'


def money(x):
    return ('$+{:,.0f}' if x >= 0 else '$-{:,.0f}').format(abs(x))


def rfmt(x):
    return f'{x:+.2f}R'


def stats(rs):
    n = len(rs)
    net = sum(r.get('profit_ccy') or 0 for r in rs)
    wr = 100.0 * sum(1 for r in rs if (r.get('profit_ccy') or 0) > 0) / n if n else 0.0
    ar = sum(r['realized_r'] for r in rs) / n if n else 0.0
    return {'n': n, 'net': net, 'wr': wr, 'avgr': ar}


def compute(since_date):
    rows = [r for r in json.load(open(EXEC))['executions']
            if r.get('realized_r') is not None and r.get('closed_ms')]
    T = lambda r: r['closed_ms'] / 1000.0
    since = dt.datetime.strptime(since_date, '%Y-%m-%d').replace(
        hour=23, minute=59, tzinfo=dt.timezone.utc).timestamp()
    last = max(T(r) for r in rows)
    per = {s: stats([r for r in rows if r['strategy'] == s]) for s, _ in NICE}
    period = [r for r in rows if T(r) > since]
    odin_p = [r for r in period if r['strategy'] == ODIN]
    o_all = sorted([r.get('profit_ccy') or 0 for r in rows if r['strategy'] == ODIN], reverse=True)
    day = {}
    for r in sorted(rows, key=T):
        d = dt.datetime.fromtimestamp(T(r), dt.timezone.utc).strftime('%Y-%m-%d')
        day[d] = day.get(d, 0) + (r.get('profit_ccy') or 0)
    cum, c = [], 0.0
    for d in sorted(day):
        c += day[d]; cum.append((d, c))
    legacy = sum(v['net'] for s, v in per.items() if s not in PROVEN)
    proven = sum(v['net'] for s, v in per.items() if s in PROVEN)
    tot = stats(rows)
    side = lambda d: stats([r for r in odin_p if r.get('dir') == d])
    return {
        'as_of': dt.datetime.fromtimestamp(last, dt.timezone.utc).strftime('%Y-%m-%d'),
        'per': per, 'tot': tot, 'cum': cum, 'since': since_date,
        'period': stats(period), 'odin_period': stats(odin_p),
        'week': stats([r for r in rows if T(r) > last - 7 * 86400]),
        'odin_long': side('bull'), 'odin_short': side('bear'),
        'thor_period': stats([r for r in period if r['strategy'] == 'turtle_soup_eq']),
        'top10_share': (sum(o_all[:10]) / sum(o_all)) if sum(o_all) else 0,
        'legacy': legacy, 'proven': proven,
    }


def placeholders(f):
    o, t = f['per'][ODIN], f['per']['turtle_soup_eq']
    return {
        'period_net': money(f['period']['net']), 'week_net': money(f['week']['net']),
        'odin_net': money(o['net']), 'odin_avgr': rfmt(o['avgr']), 'odin_n': o['n'],
        'odin_period_net': money(f['odin_period']['net']), 'odin_period_n': f['odin_period']['n'],
        'odin_long_n': f['odin_long']['n'], 'odin_short_n': f['odin_short']['n'],
        'odin_long_net': money(f['odin_long']['net']), 'odin_short_net': money(f['odin_short']['net']),
        'thor_net': money(t['net']), 'thor_avgr': rfmt(t['avgr']), 'thor_n': t['n'],
        'thor_period_n': f['thor_period']['n'], 'thor_period_net': money(f['thor_period']['net']),
        'legacy_net': money(f['legacy']), 'proven_net': money(f['proven']),
        'programme_net': money(f['tot']['net']),
    }


def bars_svg(f):
    items = [(name, f['per'][s]) for s, name in NICE if f['per'][s]['n']]
    vmax = max(max(v['net'] for _, v in items), 1); vmin = min(min(v['net'] for _, v in items), 0)
    W, LW, row, pad = 760, 190, 30, 10
    span = vmax - vmin; plotw = W - LW - 110
    x0 = LW + plotw * (-vmin / span)
    H = pad * 2 + row * len(items)
    out = [f'<svg viewBox="0 0 {W} {H}" width="100%" role="img" aria-label="Net P&amp;L by strategy">',
           f'<line x1="{x0:.1f}" y1="{pad - 2}" x2="{x0:.1f}" y2="{H - pad + 2}" stroke="#c9d3d8" stroke-width="1"/>']
    for i, (name, v) in enumerate(items):
        y = pad + i * row
        w = plotw * abs(v['net']) / span
        x = x0 if v['net'] >= 0 else x0 - w
        col = '#1f7a5a' if v['net'] >= 0 else '#b5432f'
        out.append(f'<text x="{LW - 12}" y="{y + 12}" text-anchor="end" class="bl">{name}</text>')
        out.append(f'<text x="{LW - 12}" y="{y + 24}" text-anchor="end" class="bs">n={v["n"]} · '
                   f'{rfmt(v["avgr"])} · {v["wr"]:.0f}% WR</text>')
        out.append(f'<rect x="{x:.1f}" y="{y + 4}" width="{max(w, 1.5):.1f}" height="18" rx="2" fill="{col}"/>')
        tx = (x0 + w + 6) if v['net'] >= 0 else (x0 + 6)
        out.append(f'<text x="{tx:.1f}" y="{y + 17}" class="bv" fill="{col}">{money(v["net"])}</text>')
    out.append('</svg>')
    return ''.join(out)


def line_svg(f, mark_date):
    cum = f['cum']; W, H, L, R, Tp, B = 760, 240, 70, 20, 16, 30
    ys = [v for _, v in cum]; lo, hi = min(ys + [0]), max(ys)
    sx = lambda i: L + (W - L - R) * i / max(len(cum) - 1, 1)
    sy = lambda v: Tp + (H - Tp - B) * (hi - v) / (hi - lo or 1)
    pts = ' '.join(f'{sx(i):.1f},{sy(v):.1f}' for i, (_, v) in enumerate(cum))
    area = f'{sx(0):.1f},{sy(0):.1f} ' + pts + f' {sx(len(cum) - 1):.1f},{sy(0):.1f}'
    out = [f'<svg viewBox="0 0 {W} {H}" width="100%" role="img" aria-label="Cumulative programme P&amp;L">']
    for v in (hi, (hi + lo) / 2, lo):
        out.append(f'<line x1="{L}" y1="{sy(v):.1f}" x2="{W - R}" y2="{sy(v):.1f}" stroke="#e3e9ec"/>'
                   f'<text x="{L - 8}" y="{sy(v) + 4:.1f}" text-anchor="end" class="ax">{money(v)}</text>')
    out.append(f'<line x1="{L}" y1="{sy(0):.1f}" x2="{W - R}" y2="{sy(0):.1f}" stroke="#9fb0b8" stroke-dasharray="3 3"/>')
    out.append(f'<polygon points="{area}" fill="#12454f" fill-opacity="0.07"/>')
    out.append(f'<polyline points="{pts}" fill="none" stroke="#12454f" stroke-width="2"/>')
    idx = [i for i, (d, _) in enumerate(cum) if d <= mark_date]
    if idx:
        mx = sx(idx[-1])
        out.append(f'<line x1="{mx:.1f}" y1="{Tp}" x2="{mx:.1f}" y2="{H - B}" stroke="#b88a2c" stroke-dasharray="4 3"/>'
                   f'<text x="{mx + 5:.1f}" y="{Tp + 10}" class="mk">last update</text>')
    step = max(len(cum) // 7, 1)
    for i in range(0, len(cum), step):
        out.append(f'<text x="{sx(i):.1f}" y="{H - 10}" text-anchor="middle" class="ax">{cum[i][0][5:]}</text>')
    lx, ly = sx(len(cum) - 1), sy(cum[-1][1])
    out.append(f'<circle cx="{lx:.1f}" cy="{ly:.1f}" r="4" fill="#12454f"/></svg>')
    return ''.join(out)


CSS = """
:root{--teal:#12454f;--green:#1f7a5a;--red:#b5432f;--ink:#1c2a30;--muted:#5d6f77;--rule:#dde5e8;--soft:#f4f7f8}
*{box-sizing:border-box}body{margin:0;background:#fff;color:var(--ink);font:15px/1.55 Georgia,'Times New Roman',serif}
.wrap{max-width:820px;margin:0 auto}
header{background:var(--teal);color:#fff;padding:34px 44px 30px}
header .k{font:600 12px/1 Helvetica,Arial,sans-serif;letter-spacing:.18em;opacity:.85}
header h1{font-size:30px;margin:14px 0 6px;font-weight:700}header p{margin:0 0 14px;opacity:.85}
.pill{display:inline-block;border:1px solid rgba(255,255,255,.45);border-radius:20px;padding:4px 12px;
 font:600 10.5px/1.2 Helvetica,Arial,sans-serif;letter-spacing:.06em}
main{padding:10px 44px 30px}
h2{font:700 12.5px/1 Helvetica,Arial,sans-serif;letter-spacing:.14em;color:var(--teal);text-transform:uppercase;margin:34px 0 14px}
.tiles{display:grid;grid-template-columns:repeat(4,1fr);gap:12px;margin-top:16px}
.tile{border:1px solid var(--rule);border-radius:6px;padding:14px}
.tile b{display:block;font-size:22px;color:var(--teal)}.tile b.neg{color:var(--red)}.tile b.pos{color:var(--green)}
.tile span{font:600 10px/1.3 Helvetica,Arial,sans-serif;letter-spacing:.08em;color:var(--muted);text-transform:uppercase}
.engine{border:1px solid var(--rule);border-left:4px solid var(--green);border-radius:6px;padding:22px;background:#fbfdfc}
.big{font-size:34px;font-weight:700;color:var(--green)}.big small{font-size:15px;color:var(--muted);font-weight:400}
.mb{display:grid;grid-template-columns:1fr 1fr;gap:12px;margin-top:14px}
.mb>div{border:1px solid var(--rule);border-radius:6px;padding:12px;background:#fff}
.mb .k{font:700 10px/1 Helvetica,Arial,sans-serif;letter-spacing:.1em;color:var(--muted)}
.mb b{display:block;font-size:20px;color:var(--teal);margin:6px 0 2px}.mb span{font-size:12px;color:var(--muted)}
.cap{font-size:12.5px;color:var(--muted);margin-top:10px}
.card{border:1px solid var(--rule);border-radius:6px;padding:16px 14px;background:var(--soft)}
.bl{font:700 13px Helvetica,Arial,sans-serif;fill:#1c2a30}.bs{font:10px Helvetica,Arial,sans-serif;fill:#6b7c83}
.bv{font:700 12px Helvetica,Arial,sans-serif}.ax{font:10px Helvetica,Arial,sans-serif;fill:#6b7c83}
.mk{font:600 10px Helvetica,Arial,sans-serif;fill:#b88a2c}
table{width:100%;border-collapse:collapse;font:13px Helvetica,Arial,sans-serif}
th{text-align:left;font-size:11px;letter-spacing:.08em;color:var(--muted);text-transform:uppercase;padding:8px 6px;border-bottom:1px solid var(--rule)}
td{padding:9px 6px;border-bottom:1px solid #eef2f4}td.n,th.n{text-align:right}
tr.tot td{font-weight:700;border-top:1px solid var(--ink);border-bottom:0}
.pos{color:var(--green)}.neg{color:var(--red)}
ul{padding-left:20px}li{margin-bottom:8px}
.disc{margin:30px 0 0;border:1px solid var(--rule);border-radius:6px;padding:16px;font-size:12px;color:var(--muted);background:var(--soft)}
"""


def build(period, record=False):
    hist = json.load(open(HIST))
    prev = [h for h in hist if h['period'] < period]
    since = prev[-1]['as_of'] if prev else '2000-01-01'
    copy = json.load(open(os.path.join(HERE, 'updates', f'{period}.json')))
    f = compute(since)
    ph = placeholders(f)
    fill = lambda s: s.format(**ph)
    o = f['per'][ODIN]
    cls = lambda x: 'pos' if x >= 0 else 'neg'

    tiles = [(money(o['net']), 'Odin · net (demo)', cls(o['net'])),
             (money(f['period']['net']), 'Since last update · net', cls(f['period']['net'])),
             (rfmt(o['avgr']), 'Odin · per trade', ''),
             (money(f['tot']['net']), 'Programme · net', cls(f['tot']['net']))]
    rows_html = ''.join(
        f'<tr><td>{name}</td><td class="n">{f["per"][s]["n"]}</td><td class="n">{f["per"][s]["wr"]:.0f}%</td>'
        f'<td class="n">{rfmt(f["per"][s]["avgr"])[:-1]}</td><td class="n {cls(f["per"][s]["net"])}">{money(f["per"][s]["net"])}</td></tr>'
        for s, name in NICE if f['per'][s]['n'])
    t = f['tot']
    rows_html += (f'<tr class="tot"><td>Total &mdash; all strategies</td><td class="n">{t["n"]}</td><td class="n">{t["wr"]:.0f}%</td>'
                  f'<td class="n">{rfmt(t["avgr"])[:-1]}</td><td class="n {cls(t["net"])}">{money(t["net"])}</td></tr>')

    doc = f"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Viking Invest — Investor Update {html.escape(copy['title_month'])}</title>
<style>{CSS}</style></head><body><div class="wrap">
<header><div class="k">VIKING INVEST</div><h1>Investor Update &mdash; {copy['title_month']}</h1>
<p>Systematic equity book &middot; demo forward-testing programme</p>
<span class="pill">DEMO / LIVE FORWARD-TEST &middot; NOT AUDITED LIVE RETURNS</span></header>
<main>
<h2>The headline</h2><p>{fill(copy['headline'])}</p>
<div class="tiles">{''.join(f'<div class="tile"><b class="{c}">{v}</b><span>{k}</span></div>' for v, k, c in tiles)}</div>

<h2>The engine &mdash; Odin</h2>
<div class="engine"><div class="big">{money(o['net'])} <small>net, {rfmt(o['avgr'])} / trade across {o['n']} live trades</small></div>
<p>{fill(copy['engine_body'])}</p>
<div class="mb"><div><div class="k">BACKTEST MODEL</div><b>+0.11 to +0.17R</b><span>per trade &middot; positive in both out-of-sample halves, across timeframes</span></div>
<div><div class="k">LIVE FORWARD-TEST</div><b>{rfmt(o['avgr'])} &middot; {money(o['net'])}</b><span>{o['n']} trades &middot; {o['wr']:.0f}% win rate, carried by asymmetric winners</span></div></div></div>
<p class="cap">{fill(copy['engine_honest'])}</p>

<h2>{copy['market_title']}</h2>{''.join(f'<p>{fill(p)}</p>' for p in copy['market'])}

<h2>The rest of the book</h2><ul>{''.join(f'<li>{fill(b)}</li>' for b in copy['rest'])}</ul><p>{fill(copy['rest_close'])}</p>

<h2>Net P&amp;L by strategy &mdash; demo forward-test</h2><div class="card">{bars_svg(f)}</div>

<h2>Cumulative P&amp;L &mdash; programme to date</h2><div class="card">{line_svg(f, since)}</div>
<p class="cap">Programme cumulative net from the first closed trade. The dashed gold line marks our previous update ({since}); everything to its right is this period.</p>

<h2>Management information</h2><table><thead><tr><th>Strategy</th><th class="n">Trades</th><th class="n">Win rate</th><th class="n">Avg R</th><th class="n">Net (demo)</th></tr></thead>
<tbody>{rows_html}</tbody></table>
<p class="cap">Demo account base $1,000,000. R = profit in units of the trade's initial risk. Figures net of commission on realised (closed) trades. Strategy names are internal reference codes.</p>

<h2>Portfolio actions this period</h2><ul>{''.join(f'<li>{fill(a)}</li>' for a in copy['actions'])}</ul>

<h2>Outlook</h2><p>{fill(copy['outlook'])}</p>

<div class="disc"><b>Important.</b> This update reports results from a <b>demo (paper) forward-testing programme</b> on a $1,000,000 simulated account &mdash; not audited live trading returns, and not an offer, solicitation, or advice. Demo results do not reflect real execution costs, financing, liquidity or slippage in all conditions, and <b>past or simulated performance is not indicative of future results.</b> Samples for several strategies remain statistically early. Figures are drawn from the programme's own execution log as of {f['as_of']}.</div>
</main></div></body></html>"""

    os.makedirs(OUT, exist_ok=True)
    base = os.path.join(OUT, f'investor-update-{period}')
    open(base + '.html', 'w').write(doc)
    import subprocess
    r = subprocess.run(['node', os.path.join(HERE, 'render.js'), base], capture_output=True, text=True)
    print(r.stdout.strip() or ('render failed: ' + r.stderr.strip()[-300:]))
    if record:
        hist = [h for h in hist if h['period'] != period] + [{
            'period': period, 'as_of': f['as_of'], 'odin_net': round(o['net']),
            'programme_net': round(f['tot']['net'])}]
        json.dump(sorted(hist, key=lambda h: h['period']), open(HIST, 'w'), indent=2)
    print(f"{period}: since {since} -> as_of {f['as_of']} | period {money(f['period']['net'])} | "
          f"Odin {money(o['net'])} ({rfmt(o['avgr'])}) | programme {money(f['tot']['net'])}")
    return base


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--period', required=True, help='YYYY-MM (needs updates/<period>.json)')
    ap.add_argument('--record', action='store_true', help='log this update to history.json')
    a = ap.parse_args()
    build(a.period, a.record)
