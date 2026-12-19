# Investor note — conventions (READ before producing any investor note)

Monthly investor-facing performance note. Keep it **consistent month-to-month** and
**honest**. When asked for "an updated investor note / deck", follow this.

## How to generate (the canonical, consistent way)
```bash
cd pitch && python3 build_monthly_note.py            # period = latest month in data
cd pitch && python3 build_monthly_note.py --period 2026-12
```
- Output: `pitch/investor-note-<YYYY-MM>.pdf` (one per month, archived).
- Figures are computed **live from `equity-executions.json`** (strategy `ma_pull_eq`) — never hand-typed.
- Visual style is **imported from `build_pitch.py`** (same fonts/colours/header/footer as the main
  `investor-pitch.pdf`), so every note matches the deck. Needs `reportlab` (`pip install reportlab`).

## Scope — Odin (the equity/MA strategy) ONLY
- The note covers **`ma_pull_eq` = codename "Odin"** — the one genuinely profitable strategy
  (net +£166k demo as of 2026-12, positive every month).
- **Do NOT present a combined / multi-strategy / whole-book return.** As of Dec 2026 the other books
  are net-**negative** (demo): swing ≈ −£343k, intraday ≈ −£210k; combined all-books ≈ −£457k. Those
  are internal R&D, **not investor-facing**. Presenting Odin's gains as the program's return would be
  materially misleading. The note says explicitly it is "the Odin strategy only".
- Scope was confirmed by the owner (2026-12-19): equity/MA strategy only.

## Non-negotiable honesty guardrails
1. **DEMO / simulated** label on every note — these are not returns on client capital. Say it plainly.
2. **Net figures** headline (`profit_ccy` is already net of commission + financing; gross shown as a
   footnote). Gross ≠ gross_ccy+commission exactly because of swaps.
3. **"October is an outlier"** — Oct was an exceptional-volatility month (+£112k) vs Nov +£36k / Dec +£18k.
   The note guides to the recent run-rate, NOT October's, as the base case. Don't imply Oct's pace continues.
4. **Lower-WR / higher-conviction** profile (~47% WR) — note that returns come from winners > losers and
   that losing streaks happen.
5. Never claim a sub-strategy/tier is "better" without a both-OOS forward number (see the cam_rev R+
   lesson — a backtest tier claim advertised as profitable that was actually negative forward).

## IP-shield (same rule as RULES_VERSION_NOTES / release notes)
Narrative arc only. **No** rule mechanics (no "moving average", "pullback", "mean-reversion"),
**no** threshold values, **no** file/function names, **no** class-by-class WR breakdown.
Call it "a systematic, rules-based equity strategy (codename Odin)".

## Nordic codename map (NICE) — equity book
| real tag | codename |
|---|---|
| ma_pull_eq | **Odin** |
| turtle_soup_eq | Thor |
| volbreak_eq | Freya |
| fib_eq | Baldr |
| threepush_eq | Tyr |
| twob_eq | Loki |
| holygrail_eq | Heimdall |
| holygrail_eq_m15 | Vidar |
| turtle_soup_eq_m15 | Njord |

## Workflow when asked
1. Rerun `build_monthly_note.py` (always use live numbers — don't trust a remembered figure).
2. Sanity-check the computed totals against the weekly `live_r_check.py` output.
3. Send the PDF for the owner to vet **before** it goes to any investor (compliance-sensitive).
4. Keep `build_monthly_note.py` + this file committed so the format never drifts.
