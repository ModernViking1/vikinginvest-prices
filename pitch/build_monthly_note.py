"""Viking Invest — monthly investor NOTE generator (Strategy "Odin").

Produces investor-note-<period>.pdf in the SAME visual language as the main
investor-pitch.pdf (reuses pitch styling), so every month's note is consistent
for investors. Figures are computed LIVE from equity-executions.json (ma_pull_eq
= codename Odin) — update nothing by hand; just rerun each month.

SCOPE / HONESTY (see pitch/INVESTOR_NOTE_CONVENTIONS.md):
  • Odin (ma_pull_eq) ONLY — the genuinely profitable equity strategy. The note
    must NOT imply a combined/multi-strategy return: the swing + intraday books
    are net-negative and are internal R&D, not investor-facing.
  • DEMO / simulated track record — labelled as such, explicitly, every time.
  • profit_ccy is NET (after commission + financing). Headline uses net.
  • IP-shielded: narrative arc only — no rule mechanics, thresholds, or file names.

Run:  python build_monthly_note.py            # auto period = latest month in data
      python build_monthly_note.py --period 2026-12
"""
import argparse
import json
import os
from collections import defaultdict
from datetime import datetime, timezone

from reportlab.lib.pagesizes import A4
from reportlab.lib.units import mm
from reportlab.lib.colors import white
from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle
from reportlab.pdfgen import canvas

from build_pitch import make_styles, bullet_para, INK, ACCENT, MUTED, RULE, BG_SOFT

_HERE = os.path.dirname(os.path.abspath(__file__))
EXEC = os.path.join(_HERE, '..', 'equity-executions.json')
STRATEGY = 'ma_pull_eq'          # codename Odin
CODENAME = 'Odin'


def _t(r):
    v = r.get('closed_ms') or 0
    return v / 1000.0 if v > 1e12 else v


def load_odin():
    ex = json.load(open(EXEC)).get('executions', [])
    rows = [r for r in ex if r.get('strategy') == STRATEGY and r.get('realized_r') is not None]
    by = defaultdict(lambda: {'n': 0, 'w': 0, 'net': 0.0, 'gross': 0.0})
    for r in rows:
        m = datetime.fromtimestamp(_t(r), timezone.utc).strftime('%Y-%m')
        net = r.get('profit_ccy') or 0.0
        by[m]['n'] += 1
        by[m]['w'] += 1 if net > 0 else 0
        by[m]['net'] += net
        by[m]['gross'] += r.get('gross_ccy') or 0.0
    first = min(_t(r) for r in rows); last = max(_t(r) for r in rows)
    return rows, dict(by), first, last


def _hf(month_label):
    def header_footer(canv: canvas.Canvas, doc):
        canv.saveState()
        canv.setFont('Helvetica-Bold', 9); canv.setFillColor(INK)
        canv.drawString(20 * mm, 287 * mm, 'VIKING INVEST')
        canv.setFont('Helvetica', 8.5); canv.setFillColor(MUTED)
        canv.drawRightString(190 * mm, 287 * mm, f'Strategy Update — {month_label}')
        canv.setStrokeColor(RULE); canv.setLineWidth(0.4)
        canv.line(20 * mm, 284 * mm, 190 * mm, 284 * mm)
        canv.setFont('Helvetica', 8)
        canv.drawCentredString(105 * mm, 12 * mm,
                               'Confidential — simulated track record, for early-investor discussions only · vikinginvest.org')
        canv.drawRightString(190 * mm, 12 * mm, f'Page {doc.page}')
        canv.restoreState()
    return header_footer


def gbp(x):
    return ('+£{:,.0f}' if x >= 0 else '−£{:,.0f}').format(abs(x))


def build(period=None):
    rows, by, first, last = load_odin()
    months = sorted(by)
    if period is None:
        period = months[-1]
    month_label = datetime.strptime(period, '%Y-%m').strftime('%B %Y')
    cum_net = sum(by[m]['net'] for m in months)
    cum_gross = sum(by[m]['gross'] for m in months)
    cum_n = sum(by[m]['n'] for m in months)
    cum_w = sum(by[m]['w'] for m in months)
    wr = 100.0 * cum_w / cum_n if cum_n else 0
    pos_months = sum(1 for m in months if by[m]['net'] > 0)
    span = (datetime.fromtimestamp(first, timezone.utc).strftime('%d %b'),
            datetime.fromtimestamp(last, timezone.utc).strftime('%d %b %Y'))

    out_path = os.path.join(_HERE, f'investor-note-{period}.pdf')
    doc = SimpleDocTemplate(out_path, pagesize=A4, leftMargin=20 * mm, rightMargin=20 * mm,
                            topMargin=22 * mm, bottomMargin=18 * mm,
                            title=f'Viking Invest — Strategy Update {month_label}', author='Viking Invest')
    s = make_styles()
    story = []

    story += [
        Paragraph('Viking Invest', s['h1']),
        Paragraph(f'Monthly Strategy Update — Strategy &ldquo;{CODENAME}&rdquo; · systematic equity programme · '
                  f'{month_label} · <b>simulated / demo track record</b>', s['tagline']),
    ]

    story += [
        Paragraph('Performance summary', s['h2']),
        Paragraph(
            f'{CODENAME}, our systematic rules-based equity strategy, has returned '
            f'<b>{gbp(cum_net)}</b> net on a simulated book over {span[0]}&ndash;{span[1]}, '
            f'<b>profitable in {pos_months} of {len(months)} months</b> of operation. It has done so across '
            f'two distinct market regimes &mdash; October&rsquo;s elevated, tech-led volatility and the calmer, '
            f'range-bound tape of November&ndash;December &mdash; consistent with a <b>regime-agnostic</b> equity '
            f'approach rather than one dependent on a single environment.', s['body']),
    ]

    tbl = [['Month', 'Trades', 'Win rate', 'Net P&L']]
    for m in months:
        d = by[m]
        tbl.append([datetime.strptime(m, '%Y-%m').strftime('%b %Y'),
                    str(d['n']), f"{100.0 * d['w'] / d['n']:.0f}%", gbp(d['net'])])
    tbl.append(['Cumulative', str(cum_n), f'{wr:.0f}%', gbp(cum_net)])
    t = Table(tbl, colWidths=[42 * mm, 30 * mm, 34 * mm, 54 * mm])
    t.setStyle(TableStyle([
        ('BACKGROUND', (0, 0), (-1, 0), ACCENT), ('TEXTCOLOR', (0, 0), (-1, 0), white),
        ('FONTNAME', (0, 0), (-1, 0), 'Helvetica-Bold'),
        ('FONTNAME', (0, -1), (-1, -1), 'Helvetica-Bold'),
        ('FONTSIZE', (0, 0), (-1, -1), 9.5), ('LEADING', (0, 0), (-1, -1), 13),
        ('ALIGN', (1, 0), (-1, -1), 'CENTER'), ('ALIGN', (3, 0), (3, -1), 'RIGHT'),
        ('LEFTPADDING', (0, 0), (-1, -1), 7), ('RIGHTPADDING', (0, 0), (-1, -1), 7),
        ('TOPPADDING', (0, 0), (-1, -1), 5), ('BOTTOMPADDING', (0, 0), (-1, -1), 5),
        ('ROWBACKGROUNDS', (0, 1), (-1, -2), [white, BG_SOFT]),
        ('LINEABOVE', (0, -1), (-1, -1), 0.5, RULE), ('LINEBELOW', (0, 0), (-1, -1), 0.3, RULE),
    ]))
    story += [Spacer(1, 4), t, Spacer(1, 2),
              Paragraph(f'Net of simulated commission and financing (gross {gbp(cum_gross)} before costs).', s['caption'])]

    story += [
        Paragraph('How to read these numbers', s['h2']),
        bullet_para(f'<b>Lower win-rate, higher-conviction profile.</b> About {wr:.0f}% of trades win; '
                    f'returns come from letting winners outrun losers, not from hit-rate. Expect losing streaks '
                    f'within an upward curve.', s),
        bullet_para('<b>October was an outlier.</b> It benefited from an exceptional volatility spike; '
                    'November and December reflect more representative, normalised conditions. We would guide to '
                    'the recent monthly run-rate &mdash; not October&rsquo;s &mdash; as the base case.', s),
    ]

    story += [
        Paragraph('Risk governance', s['h2']),
        Paragraph(
            f'{CODENAME} sits within a framework that <b>forward-validates every strategy and sub-component '
            f'against out-of-sample evidence and retires anything that does not earn its place.</b> Underperforming '
            f'experimental strategies are pruned systematically and quickly on that basis &mdash; the programme is '
            f'built to cut losers, not defend them.', s['body']),
    ]

    story += [
        Paragraph('Important disclosures', s['h2']),
        Paragraph(
            f'The figures above are from a <b>simulated / demo account</b> and do not represent returns on client '
            f'capital. This note concerns <b>the {CODENAME} strategy only</b> and is <b>not</b> representative of any '
            f'other strategy or of a combined multi-strategy return. Simulated results have inherent limitations and '
            f'are not a reliable indicator of future performance. Nothing here is investment advice or an offer.',
            s['caption']),
        Spacer(1, 8),
        Paragraph('<b>Contact:</b> kmma@vikinginvest.org · vikinginvest.org', s['caption']),
    ]

    doc.build(story, onFirstPage=_hf(month_label), onLaterPages=_hf(month_label))
    print(f'Wrote {out_path}  (net {gbp(cum_net)}, n={cum_n}, {pos_months}/{len(months)} months +)')
    return out_path


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--period', default=None, help='YYYY-MM label (default: latest month in data)')
    build(ap.parse_args().period)
