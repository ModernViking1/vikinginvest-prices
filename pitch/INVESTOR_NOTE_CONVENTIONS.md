# Investor Update — conventions (READ before producing any investor update)

The monthly **Investor Update** must look identical month to month. The canonical layout is the
**November 2026 Investor Update** (header band → headline + 4 KPI tiles → "The engine — Odin" →
market context → rest of the book → net-P&L-by-strategy bars → cumulative P&L line →
management-information table → portfolio actions → outlook → disclaimer box).
`build_investor_update.py` reproduces it. Do **not** use `build_pitch.py` (that's the June
pitch deck, a different document) and do not invent a new layout.

## How to produce next month's update
```bash
cd pitch
cp updates/2026-12.json updates/2027-01.json     # then rewrite the prose for the new period
python3 build_investor_update.py --period 2027-01           # draft → out/investor-update-2027-01.{html,pdf,png}
# owner reviews the PNG/PDF … then, once approved and sent:
python3 build_investor_update.py --period 2027-01 --record  # logs as_of to updates/history.json
```
- **Numbers**: computed live from `equity-executions.json` — never hand-typed.
- **Prose**: `updates/<YYYY-MM>.json`, with `{placeholders}` filled from the data
  (`period_net`, `week_net`, `odin_net`, `odin_avgr`, `odin_long_net`, `odin_short_net`,
  `thor_net`, `legacy_net`, `proven_net`, `programme_net`, … — see `placeholders()`).
- **"This period"** = since the previous entry's `as_of` in `updates/history.json`.
  Only run `--record` after the owner approves, or the next period's baseline is wrong.
- Rendering: `render.js` (Node + the pre-installed Playwright). Python Playwright isn't installed.

## Scope
- **The systematic equity book (MT5)**, headlined by **Odin** (`ma_pull_eq`). The table lists all
  nine equity strategies by codename; "Programme net" = equity book total.
- Currency is **USD ($)**, demo account base **$1,000,000**. (Not £.)
- **Never include the cTrader swing / intraday books** or present a combined all-books return. As of
  Dec 2026 they're net-negative R&D (swing ≈ −$343k, intraday ≈ −$210k) and not investor-facing.

## Honesty guardrails (non-negotiable)
1. Header pill + disclaimer: **demo / live forward-test, not audited live returns.**
2. **If the period was down, the headline says so.** The tiles show "Since last update · net"
   (not a cherry-picked best week). A good final week can be mentioned, never lead.
3. Always include the **honest-read caption**: per-trade R vs the +0.11–0.17R backtest model,
   and concentration (Dec 2026: Odin's top-10 trades = 121% of its net).
4. Market context is described **from the book's own data** (long/short split, which side made
   money). Don't assert specific macro events you can't verify — the owner adds macro colour.
5. Never call a tier/filter/sub-strategy "better" without a both-OOS forward number
   (cam_rev R+ lesson).
6. Send the draft for the owner to vet **before** it goes to any investor.

## IP shield
Narrative only: no rule mechanics ("moving average", "pullback", "mean-reversion"), no
thresholds, no file/function names. Codenames only.

| tag | codename | | tag | codename |
|---|---|---|---|---|
| ma_pull_eq | **Odin** | | twob_eq | Loki |
| turtle_soup_eq | **Thor** | | threepush_eq | Tyr |
| holygrail_eq_m15 | Vidar | | turtle_soup_eq_m15 | Njord |
| volbreak_eq | Freya | | holygrail_eq | Heimdall |
| fib_eq | Baldr | | | |

"Proven" = Odin + Thor; everything else is the legacy group.

## History
- 2026-11 (as_of 2026-11-20): Odin $+190,287 (413 trades, +0.12R), programme $+121,750.
  Made with a scratchpad-only generator that was lost; figures re-derived and reconcile exactly.
- 2026-12 (as_of 2026-12-18): Odin $+166,244 (754, +0.04R), programme $+97,087, period −$24,663
  (giveback), final week +$44,142, legacy wind-down complete.
