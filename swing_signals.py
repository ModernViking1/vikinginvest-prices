"""Live swing-signal feed for the ISOLATED demo swing cBot.

Runs the two validated swing edges on the latest published data and emits the
FRESH, actionable ones to swing-signals.json for a separate cBot to market-execute
on a demo account:
  s5_rsi   = Multi-TF Confluence, 4H RSI-50-cross trigger   (best edge)
  hs_macro = H&S fired against a high-confidence macro-EW read

A signal is 'fresh' when its entry bar is within FRESH_HOURS of the data edge —
i.e., it just triggered, so the demo cBot enters at market now. The cBot dedups
on `id` and ignores anything past `expiry_ts`.

Schema is MARKET-ENTRY oriented: the feed supplies the STOP LEVEL + direction +
reward:risk; the cBot computes entry (market fill), R = |fill-stop|, target =
fill ± rr*R, and volume from r_pct. This keeps swing execution correct without
inheriting the intraday cBot's pullback-limit / 45-min-expiry logic.

Writes swing-signals.json ONLY (nothing the intraday cBot or dashboard reads).
"""
import json, os, bisect
from datetime import datetime, timezone, timedelta
from detect_triggers import PAIR_CLASS
from backtest_rsi_per_class import _bars_norm
from unified_shadow_harness import detect_hs, detect_s5, detect_ob, detect_tl, detect_w5pb, detect_s5_rsi_wide, detect_fibgz, detect_fibgz_trend, detect_fredtl, detect_threepush, detect_engulf_manip, detect_asianglitch, detect_wm, detect_obfvg, detect_gbreak, detect_gtrend, detect_fma, detect_twob, detect_cam_rev, detect_mmove, detect_holygrail, detect_holygrail_m15, detect_sweeprev, detect_volbreak, detect_zbreak, CAM_CRYPTO_PILOT
from trend_regime import build_regime, passes_gate, _at, CHOP_LO

_HERE = os.path.dirname(os.path.abspath(__file__))   # repo root — works in CI and locally
HIST = os.path.join(_HERE, 'historical-ohlc.json')
OUT = os.path.join(_HERE, 'swing-signals.json')
FRESH_HOURS = 24          # look-back window for emitting signals (>= data latency + feed interval)
EXPIRY_HOURS = 12         # a signal is valid to fill for this long after its bar (tolerates data-publish lag)
CAM_SESS_CLOSE_H = 22     # cam_rev limit self-expires at this UTC hour (== detect_cam_rev's CAM_SESS_CLOSE)
CAM_FRESH_HOURS = 2       # cam_rev resting-limit freshness cap (still floored by the 22:00 session close).
# Entry is at the rejection CLOSE (reverted from the pivot on 2026-10-01: pivot limits rested at R3/S3
# but never filled live — the cBot placed nothing, no positions or pending orders, for ~10h of uptime
# after the pivot went live, while close-entry filled reliably before). Close-entry fills fast, so 2h
# is the validated cap that sheds the stale-signal fills (resting limit filling hours later into a
# round-trip-into-stop). Feed-side only (cBot self-expires at expiry_ts).
# Regime-tiered sizing for cam_rev (2026-09-22). The 3-yr backtest (cam_gap_session_backtest.py, C1)
# found cam_rev converts far better in a strongly-trending h1 regime (chop < CHOP_LO): +0.682R / 84% WR,
# OOS-stable, vs +0.486R / 74% in a rangey regime. Rather than GATE (which would forfeit the bulk of the
# total-R that the many rangey trades still earn), tilt the risk: up-size strong-trend fades, down-size
# rangey ones. Emitted per-signal as risk_mult; the cBot multiplies its base RiskPct by it and tags the
# trade comment / Telegram alert with the regime (R+ = strong / R- = range).
CAM_REGIME_STRONG_MULT = 1.5   # strong-trend h1 regime (chop < CHOP_LO): up-size
CAM_REGIME_RANGE_MULT = 0.75   # rangey h1 regime (chop >= CHOP_LO): down-size


def _session_close_ts(entry_ts):
    """Epoch seconds of the trigger day's session close (CAM_SESS_CLOSE_H:00 UTC). If the entry is
    already at/after the close, roll to the next day's close. Used to cap the cam_rev resting limit
    so it can only fill in-session (thin-liquidity guardrail)."""
    dt = datetime.fromtimestamp(entry_ts, timezone.utc)
    close = dt.replace(hour=CAM_SESS_CLOSE_H, minute=0, second=0, microsecond=0)
    if entry_ts >= close.timestamp():
        close += timedelta(days=1)
    return int(close.timestamp())
RR = 2.0
R_PCT = 1.0               # % of demo balance risked per swing trade
# Validated class scope: S5-rsi positive on all classes; H&S weak on minor.
HS_CLASSES = {'comm', 'crypto', 'index', 'major'}
S5_CLASSES = {'comm', 'crypto', 'index', 'major', 'minor'}
# Order Blocks (2026-07-11) — added as a 4th OBSERVED candidate on the demo cBot.
# Marginal edge (daily 1:2 +0.09R, 4/6 walk-forward folds); universe-wide, daily.
OB_CLASSES = {'comm', 'crypto', 'index', 'major', 'minor'}
# Trendline break-and-retest w/ no-wick confirmation (2026-07-14) — 5th OBSERVED
# candidate. 4H only; +0.26R, 5/6 walk-forward folds, robust to parameter sweeps.
# Positive on comm/crypto/index/minor; majors negative (thin) — excluded.
TL_CLASSES = {'comm', 'crypto', 'index', 'minor'}
# Elliott wave-5 pullback (Bratby Trade-the-Fifth) (2026-07-15) — 6th OBSERVED
# candidate, WEAKEST. Aggregate 4H is only breakeven and it failed walk-forward
# universe-wide; kept ONLY because comm/crypto at 4H were positive on both OOS
# halves. Scoped to those two classes; observe on demo, don't trust the backtest.
W5PB_CLASSES = {'comm', 'crypto'}
# s5_rsi + WIDE Bollinger-bandwidth gate (2026-07-15) — 7th OBSERVED candidate.
# A SUBSET of s5_rsi (same class scope): backtest ~doubles s5_rsi expectancy
# (+0.48R -> +0.94R), 6/6 walk-forward folds, robust to BB params. Runs in
# parallel to plain s5_rsi; wide setups therefore emit under BOTH tags (demo
# double-places those overlaps — acceptable observation artifact).
S5W_CLASSES = {'comm', 'crypto', 'index', 'major', 'minor'}
# Dantev Fibonacci golden-zone reversal (2026-07-16) — 9th OBSERVED candidate,
# COMMODITIES + H1 only, fixed RR2. Thin edge (+0.06R, PF ~1.1) but the only cell
# in the Dantev class breakdown positive on BOTH OOS halves. cBot-executable.
FIBGZ_CLASSES = {'comm'}
# 3-push + break-of-structure + retest reversal (2026-07-18) — 11th OBSERVED
# candidate, COMMODITIES + 4H only. Thin (n=40, +0.19R, both OOS halves +,
# parameter-robust) but only 3/6 walk-forward folds — observe, don't trust.
THREEPUSH_CLASSES = {'comm'}
# 4H manipulation engulfing reversal (2026-07-18) — 12th OBSERVED candidate, CRYPTO
# only. Engulf that sweeps recent lows then closes in-trend. +0.14R, WR 38%, n=315,
# parameter-robust, 4/6 folds, both OOS halves + — stronger than the other thin adds.
ENGULF_CLASSES = {'crypto'}
# Exposure control: collapse all fresh signals on a pair into ONE live position so
# correlated strategies don't stack (e.g. s5_rsi + s5_rsi_wide + tl_nowick all
# short the same pair on the same bar = 3x one directional bet). Highest-conviction
# strategy wins the tag; the rest are recorded as cofire for stats/visibility. The
# shadow harness still logs EVERY signal independently, so per-strategy VOLUME stats
# are unaffected — this caps only live demo exposure, mirroring the intraday cBot's
# one-position-per-symbol rule. Order = validated backtest expectancy, best first.
# 'Asian-session gold glitch' (2026-07-22) — 14th OBSERVED candidate, XAUUSD only,
# H1, session-timed sweep-reversal at RR3 (self-gates to xauusd in the detector).
# cBot-executable (market entry + 3R bracket); +0.18..+0.28R at 3:1 with both OOS
# halves positive, robust across the reference-hour/buffer/hold grid. GOLD-ONLY —
# every other pair/class is negative. Lowest live priority so it never suppresses
# an established edge on gold; still shadow-logged and recorded as cofire.
# W/M neckline-break reversal (2026-07-23) — 15th OBSERVED candidate, CRYPTO only,
# H1, fixed 1:1 (self-gates to crypto). Emits on the neckline break (market entry ~
# break price). Thin but the only class surviving a realistic fill (+0.09R, both OOS
# halves +, robust across pivot/tolerance). Lowest live priority.
# 2026-07-23: ob now REQUIRES a reversal candle (engulf/3-bar/pin bar) at the retrace
# bar — validated filter that lifted ob from fragile (+0.087R, fails walk-forward) to
# robust (+0.257R, WR 42%, both OOS halves +). Folded into detect_ob; no separate tag.
# OB+FVG retrace (2026-07-25) — 18th OBSERVED candidate, XRPUSD + USDCAD H1 only,
# fixed RR2 market entry. Parameter-robust per-pair cells (+0.23..+0.29R median).
# FTSE100/BTCUSD H1 run shadow-only (obfvg_w) to decide edge vs noise forward.
# Gold playbook (2026-07-27) — 19th/20th OBSERVED candidates, XAUUSD only:
# gbreak = #3 volatility-confirmed range breakout (H1, RR2) — the robust standout
#          (15/15 parameter cells pass both OOS halves); highest gold priority.
# gtrend = #1 50/200 EMA trend pullback (H4, RR2, choppiness filter removed —
#          it hurt in testing). Both self-gate to xauusd and are cBot-executable.
PRIORITY = {'s5_rsi_wide': 0, 's5_rsi': 1, 'hs': 2, 'ob': 3, 'cam_rev': 4, 'fibgz_t': 5, 'w5_pullback': 6, 'fred_tl': 7, 'threepush': 8, 'engulf_manip': 9, 'asianglitch': 10, 'wm': 11, 'obfvg': 12, 'gbreak': 13, 'gtrend': 14, 'fma_gold': 15, 'twob': 16, 'twob_cm': 17, 'twob_ix': 18, 'mmove': 19, 'holygrail_cm': 20, 'holygrail_cm_m15': 21, 'sweeprev': 22, 'volbreak': 23, 'zbreak_crypto': 24}

# Demo-only pilots — emitted to the swing feed but flagged so the cBot executes them
# ONLY on a demo account (skips on live). Lets a candidate accrue REAL forward fills
# on demo before risking live capital. Remove a tag to promote it to live.
#   fma_gold (2026-08-07) — FMA liquidity-sweep + 50-EMA reclaim reversal, m15 gold, RR2.
#     Cross-validated in-sample (native m15 + 12-month m5->m15), but zero forward evidence
#     yet — demo-first per decision.
# 2026-09-18 — PROMOTED to full live after the 3-year deep backtest: cam_rev, mmove,
# holygrail_cm, holygrail_cm_m15 each stay profitable in BOTH out-of-sample halves over 3yr,
# so they graduate from demo-only pilots to live strategies — now inside the per-pair exposure
# cap (no more stacking on top of a live position) and priced into PRIORITY above. fma_gold
# stays a demo pilot (thin n, 2nd-half edge marginal); mmove_c4 was demoted outright.
DEMO_ONLY = {'fma_gold', 'sweeprev', 'volbreak', 'zbreak_crypto'}   # demo-first (cam_rev promoted to live exec 2026-11-26)

# Demoted to observer-only — genuine-forward decay on live data since tracking began
# (see swing-shadow-log.json GENUINE FORWARD). The harness still runs each detector and
# logs it as an observer, so it keeps accumulating forward evidence — it is simply held
# back from the cBot feed until it re-earns a slot (target: n>=40 fwd, BOTH OOS halves +).
# To re-promote, delete the tag from DEMOTED.
#   tl_nowick  (2026-08-03)  fwd n=38  WR 18.4%  -0.475R  — negative across every class
#   fib_gz     (2026-08-05)  fwd n=86  WR 29%    -0.136R  (OOS 2nd half -0.241, decaying;
#              full-history +0.061R was carried by the in-sample half) AND live demo 0/5
#              -5.16R (5 straight stop-outs). Marginal model edge that has rolled negative
#              forward and is live-confirmed losing → demote.
#   wm         (2026-08-05)  live demo WR 13%  -6.5R  — crypto-only 1:1 mean-reversion that
#              has decayed hard on the live account (mostly straight stop-outs). Held back
#              from the cBot; harness keeps logging it as an observer to see if it recovers.
#   w5_pullback(2026-08-07)  fwd n=52  WR 13%  -0.638R  BOTH OOS halves - (-0.576/-0.701).
#              Kept LIVE on 2026-08-03 to fatten the sample before a keep/kill call; the
#              sample has now climbed and the decay persisted / worsened (was -0.314R),
#              with the first OOS half now also negative. The weekly observer review
#              flagged it a DROP → demote. Harness keeps logging it as an observer.
#   gtrend     (2026-08-12)  fwd n=33  WR 3%  -0.924R  — 50/200 EMA trend-pullback on gold
#              H4. Strongly +ve in-sample (+0.341R) but has collapsed forward: the recent
#              gold regime doesn't suit pullback entries (it keeps fading the trend and
#              getting stopped). Meets the DROP gate (n>=25, exp<-0.05R). Held back from the
#              cBot; harness keeps logging it — and its INVERTED mirror (gtrend_inv) — as
#              observers to see whether the decay is regime-transient or structural.
#   engulf_manip — DEMOTED 2026-08-12 (fwd -0.087R), RE-PROMOTED 2026-08-24: recovered to
#              fwd n=99 +0.176R with BOTH OOS halves balanced (+0.157/+0.194) — it held up
#              over the cycle it was on watch, so the earlier dip was noise, not decay.
#   threepush  (2026-08-12)  fwd n=13  WR 0%   -1.006R  — thin but a 0% WR that long is a
#              broken-in-regime signal (P~0.1%), not variance. Early cut vs bleeding to n=25.
#   ob         (2026-08-12)  fwd n=15  WR 13%  -0.611R  — thin, both OOS halves negative.
#   s5_rsi_wide(2026-08-24)  fwd n=26  -0.105R  — meets the DROP gate; rolled negative forward.
# 2026-09-18 — 3-year deep backtest demotions. asianglitch, obfvg and the mmove_c4 demo
# pilot each fail the both-OOS-halves-positive test over the full 3-year window (each is
# negative in the FIRST half: asianglitch -0.046, obfvg -0.139, mmove_c4 -0.119), so they
# come off the cBot feed — live AND demo. The harness keeps observing them, so they can
# re-earn a slot if the forward record turns durable. mmove_c4 was already the concentration-
# flagged (silver-only) pilot; the 3-year window confirms it isn't robust.
# 2026-09-28 — weekly observer-review demotions. Both meet the DROP gate (expectancy <0 with a
# collapsing 2nd OOS half): fred_tl fwd -0.052R [OOS +0.241/-0.322]; fma_gold fwd -0.070R
# [OOS +0.043/-0.180]. Off the cBot feed (fred_tl was live xauusd; fma_gold was the demo-only
# gold pilot). The harness keeps observing both, so they can re-earn a slot on a durable turn.
DEMOTED = {'tl_nowick', 'fib_gz', 'wm', 'w5_pullback', 'gtrend', 'threepush', 'ob',
           'asianglitch', 'obfvg', 'mmove_c4', 'fred_tl', 'fma_gold', 'twob', 'twob_cm',
           'holygrail_cm', 's5_rsi', 's5_rsi_wide'}
# cam_rev RE-PROMOTED 2026-11-25 (user, demo): removed from DEMOTED. Its UNFILTERED edge is a DROP
# (-0.063R fwd, and it ran -0.226R live before) — but under the now-live SMA200 trend filter its
# genuine forward record flips to PROMOTE (+0.089R, both-OOS, n=260). Promoted FILTERED (in
# TREND_FILTER_STRATS) and DEMO-FIRST (in DEMO_ONLY): trades on the demo account to accrue real
# filtered-live evidence, skipped on any live account until that record confirms. FX/index/comm +
# crypto pilot only — no equities (separate MT5 book).
# s5_rsi + s5_rsi_wide DEMOTED 2026-10-03 — their edge was inflated by the same daily/weekly
# look-ahead (detect_s5 read the containing 21:00 bar; fixed to the last fully-closed bar). On the
# causal 3-yr re-validation: s5_rsi -0.046R (1st OOS half -0.163) — negative; s5_rsi_wide +0.033R
# but FAILS both-OOS (1st half -0.069), so this morning's s5_rsi_wide promotion is reverted. Held
# back from the cBot; harness keeps observing both for a durable causal turn.
# cam_rev DEMOTED 2026-10-03 — the strategy's edge was a look-ahead artifact. After the detector
# was made causal (Camarilla levels now sourced only from fully-closed daily bars), the 3-yr
# re-validation collapsed: realistic limit-execution -0.259R/trade, 37% WR, NEGATIVE in every
# asset class and BOTH OOS halves (crypto -0.223, major -0.277, minor -0.257, index -0.252,
# comm -0.286). This matches the live demo record (-0.23R) — live was honest; the +0.472R/75%
# "validation" was the ~13h look-ahead. Held back from the cBot (and the R+ Telegram alert, which
# reads the feed). Harness keeps observing it. Removing from DEMOTED would re-list it; don't,
# unless a genuinely causal edge is found.
# twob (crypto) + twob_cm (commodities/metals) DEMOTED 2026-10-02 (weekly review): live forward
# test net -35R (29% WR) and -28R (12% WR) respectively, chronic both all-time and last-30d,
# every crypto/metal pair net-negative. twob_ix (indices) stays LIVE — the only sibling that
# holds up (+0.85R, 50% WR; JP225/DE40/FRA40 positive). Harness keeps observing the demoted two.
# 2026-10-03 — weekly observer-review changes:
#   holygrail_cm (H1 commodities) DEMOTED — meets the DROP gate: fwd n=192 WR 47% -0.068R with
#     BOTH OOS halves negative (-0.029/-0.106). Its m15 sibling holygrail_cm_m15 stays LIVE
#     (PROMOTE, +0.061R both halves +). Harness keeps observing holygrail_cm (H1).
#   s5_rsi_wide RE-PROMOTED — off DEMOTED (was demoted 2026-08-24 at fwd -0.105R). The forward
#     record recovered and held: n=93 WR 44% +0.292R with BOTH OOS halves + (+0.213/+0.368).

# 2026-09-18 — per-(strategy, pair) demotions from the 3-year deep backtest. Each pair is
# net-negative in BOTH OOS halves over 3yr on that strategy, while the strategy is healthy
# overall — so the pair comes off the cBot feed for THAT strategy only; the harness keeps
# observing it. twob_cm/xauusd -0.062R (usoil/silver keep twob_cm well +); hs on eurgbp/cadjpy/
# gbpcad/ftse100 each both-OOS-negative (hs's ~2,500-trade book stays strongly positive).
PAIR_DEMOTED = {('twob_cm', 'xauusd'), ('hs', 'eurgbp'), ('hs', 'cadjpy'),
                ('hs', 'gbpcad'), ('hs', 'ftse100')}

# 2026-09-18 — minimum-sample gate, SCOPED to net-negative per-pair edges. A few (strategy, pair)
# splits are net-negative over the 3-year book but on too few trades to trust — e.g. s5_rsi/xauusd
# -0.32R at n=17 (one OOS half still +ve), hs/nzdjpy -0.01R at n=32. Rather than DEMOTE them on
# noise (they don't fail both halves, unlike the PAIR_DEMOTED set above) — or run a blanket n<MIN
# gate that would also park PROFITABLE thin pairs (s5_rsi/ethusd +0.85R at n=21, natgas +0.68R at
# n=16) — hold back only pairs that are BOTH thin (n < THIN_MIN_N) AND net-negative in the 3yr
# summary. Self-releasing: once a pair earns n >= THIN_MIN_N from more demo fills, or turns
# net-positive, it flows again on the next deep-backtest refresh — no code change needed. The
# harness still observes it throughout. Fail-open: missing/unreadable summary -> empty gate.
THIN_MIN_N = 40
BT_SUMMARY = os.path.join(_HERE, 'backtest-summary.json')

def _load_thin_neg_held():
    """{(strategy, pair)} that are thin (n < THIN_MIN_N) AND net-negative in the 3yr per-pair book."""
    held = set()
    try:
        lbp = json.load(open(BT_SUMMARY)).get('live_by_pair', {})
        for strat, pairs in lbp.items():
            items = pairs.items() if isinstance(pairs, dict) else [(r.get('pair'), r) for r in pairs]
            for pair, st in items:
                if not isinstance(st, dict):
                    continue
                if st.get('n', 0) < THIN_MIN_N and st.get('exp', 0.0) < 0:
                    held.add((strat, pair))
    except Exception:
        pass
    return held

THIN_NEG_HELD = _load_thin_neg_held()

# Pairs blacklisted from LIVE emission across ALL strategies (the cBot never sees a signal
# on them). xptusd (platinum) 2026-09-08: net -£53.8K over 24 trades at 12% WR — every
# attributable strategy 0-8% (twob_cm alone -£44K). Thin/gappy/wide-spread; no strategy
# respects its structure. The shadow harness still OBSERVES these (evidence continues);
# only live emission is blocked. Keep in sync with build_signals_json.LIVE_BLACKLIST.
# wtiusd (WTI crude) 2026-12-02: net -$12.4K over 19 live trades at 26% WR in the last 3 months —
# losing across 4 of 5 strategies (twob_cm, hs, cam_rev, holygrail_cm_m15; only holygrail_cm +$1.4K
# on n=2). Pair-specific toxicity, not one bad strategy. Shadow harness keeps observing it.
LIVE_BLACKLIST = {'xptusd', 'wtiusd'}

# STRIP TO SURVIVORS (user 2026-10-21). The swing book's live demo record (swing-executions.json,
# 533 closed fills) was NET -$342.7K cumulative / -$13.4K last week at -0.38R / 32% WR — the live-vs-
# model gap (spread/slippage) eats the thin model edges, same failure that sank the EU equity book,
# magnified. Only twob_ix (+$8.5K, n55), asianglitch (+$7.6K, n9) and engulf_manip (+$9.5K, n11; on
# watch — +net but ~0 R) are net-positive. Emit ONLY these to the live feed; EVERYTHING else stays
# shadow-observed (evidence continues) but STOPS trading. Re-add a strategy here once it re-earns a
# live-positive record. (Note: on the demo account demo_only still TRADES, so stripping = not emitting
# to the feed, not demo_only.)
# asianglitch PULLED 2026-10-25 (user) — the weekly observer review flagged it a persistent
# forward-loss drop candidate (n=46, -0.251R). Stops emitting to the live feed; stays shadow-observed
# so evidence continues. Re-add here only if it re-earns a live-positive record.
LIVE_STRATS = {'twob_ix', 'engulf_manip', 'gbreak', 'cam_rev'}  # cam_rev live exec, trend-filtered (2026-11-26)

# ── SMA200 trend-alignment filter on the LIVE feed (2026-11-25) ──────────────────────────────
# Validated both-OOS on every testable live swing strategy (historical-ohlc, live-model scoring):
# twob_ix +0.118->+0.177R, engulf_manip +0.071->+0.241R (fixes OOS instability), gbreak
# +0.311->+0.377R, mmove_m15 +0.235->+0.335R. Same mechanism the equity book uses — the directional
# piece the regime-STRENGTH gate (passes_gate) was missing: keep longs above the SMA200, shorts below.
# Applied ONLY to the live roster (TREND_FILTER_STRATS); observers are logged ungated by the harness.
TREND_FILTER_STRATS = {'twob_ix', 'engulf_manip', 'gbreak', 'cam_rev'}

def _trend_aligned(bars, entry_ts, direction, n=200):
    """SMA{n} directional alignment: longs only above the SMA, shorts only below. Fail-open on cold
    history (live feeds always carry >200 bars; this only trims if data is unexpectedly short)."""
    if len(bars) < n + 1:
        return True
    i = bisect.bisect_left([b['_ts'] for b in bars], entry_ts)
    if i < n or i >= len(bars):
        return True
    sma = sum(b['c'] for b in bars[i - n:i]) / n
    up = bars[i]['c'] > sma
    return up if direction in ('bull', 'buy', 'long') else (not up)
# gbreak PROMOTED 2026-11-22 (user): H1 xauusd volatility-confirmed range breakout (RR2, 3 scaled
# legs). Observer record +0.440R, n=97, both OOS halves +, 15/15 parameter cells robust; the cleanest
# promotion-ready candidate (gold-only by design, so no hidden concentration; no live-vs-model flag).
# Self-gates to xauusd in detect_gbreak; the cBot already executes gold. Watch its first live fills
# against the +0.440R model — the swing book carries a persistent live-vs-model slippage gap.

# Scaled exit for the 2:1 gold signals (2026-08-01) — bank profit progressively instead of a
# single far TP. gbreak/gtrend are emitted as THREE legs (1/3 risk each, SHARED stop) with
# targets at 1R / 2R / 3R. The cBot opens one market position per signal id, so 3 ids = 3
# partial take-profits: the first two bank on the way up and only the runner rides to 3R, so
# a winner can't fully round-trip to a loss. Backtest: ~RR2 expectancy (gbreak +0.256R) with
# progressive banking. asianglitch stays single-TP at 3:1 (scaling it costs more than it saves).
# Requires the swing cBot / account to allow multiple positions per symbol (cTrader hedging mode).
SCALED_GOLD = {'gbreak', 'gtrend'}
SCALE_LEGS = (1.0, 2.0, 3.0)

# Post-loss re-entry cooloff (validated on twob_cm 2026-09-05). After a LOSING twob_cm close
# on a symbol, block NEW twob_cm entries on that symbol for REENTRY_COOLOFF_H hours. LOSERS
# ONLY — a winning close never arms it, so two profitable trades on the same symbol inside the
# window are fine (subject only to the one-position-per-pair cap). Full-history backtest: cuts
# the correlated same-pair loss clusters ~40% and the worst losing streak 15->12 while LIFTING
# per-trade expectancy (+0.171R -> +0.205R, both OOS halves +). Targets the metals whipsaw that
# stacked 4 silver + 4 platinum longs into one -21.6K week. Reads swing-executions.json.
REENTRY_COOLOFF = {'twob_cm'}
REENTRY_COOLOFF_H = 12
SWING_EXECS = os.path.join(_HERE, 'swing-executions.json')


def _stop_breached(bars, trigger_ts, data_end, stop, d):
    """True if price traded through `stop` on any bar strictly after the trigger bar up to
    the data edge — i.e. the setup's invalidation level was hit between the trigger and now.
    A bar's high/low bounds any intrabar extreme, so h1 resolution is sufficient. Fail-open
    (never block emission on bad data)."""
    try:
        for b in bars:
            ts = b['_ts']
            if ts <= trigger_ts:
                continue
            if ts > data_end:
                break
            if (d == 'bear' and b['h'] >= stop) or (d == 'bull' and b['l'] <= stop):
                return True
    except Exception:
        return False
    return False


# _synth_current_daily removed 2026-10-03. It appended a synthetic current-day daily bar so the
# old (calendar-day-keyed) detect_cam_rev could fire intraday — but with >=2 daily bars missing at
# session open (the norm, given OANDA's 21:00-start daily bars) it mis-keyed today's levels off a
# PARTIAL m15 aggregate, producing wrong-level live trades the model never made (the live-vs-model
# selection gap). detect_cam_rev is now causal and sources the last fully-closed daily bar directly,
# so the synth is obsolete and the live feed passes raw `daily`.


def _last_loss_closes():
    """{(strategy, SYMBOL): latest losing-close ts (sec)} for cooloff-scoped strategies.
    A loss is any closed fill with realized_r < 0 (stop-out or a manual/broker close in the
    red) — matches the backtest, which armed the cooloff on every r<0 close. Fail-open."""
    out = {}
    try:
        ex = json.load(open(SWING_EXECS)).get('executions', [])
    except Exception:
        return out
    for r in ex:
        if r.get('event') != 'closed':
            continue
        st = r.get('strategy') or ''
        rr = r.get('realized_r')
        ts = r.get('ts')
        if st not in REENTRY_COOLOFF or not isinstance(rr, (int, float)) or rr >= 0 or ts is None:
            continue
        sym = (r.get('symbol') or r.get('pair') or '').upper()
        if sym:
            out[(st, sym)] = max(out.get((st, sym), 0), ts / 1000.0)
    return out


def main():
    d = json.load(open(HIST)); pairs = d.get('pairs', {})
    data_end = 0
    for pk in pairs:
        h1 = pairs[pk].get('h1', [])
        if h1:
            b = _bars_norm(h1)
            if b:
                data_end = max(data_end, b[-1]['_ts'])
    fresh_after = data_end - FRESH_HOURS * 3600
    loss_closes = _last_loss_closes()   # {(strategy, SYMBOL): last losing-close ts} — post-loss cooloff

    rows = []
    for pk in [x for x in PAIR_CLASS if x in pairs]:
        if pk in LIVE_BLACKLIST:        # blacklisted from live emission (observed but not traded)
            continue
        h1 = _bars_norm(pairs[pk].get('h1', [])); daily = _bars_norm(pairs[pk].get('daily', []))
        m15 = _bars_norm(pairs[pk].get('m15', []))   # for the m15 fma_gold demo pilot only
        draw = pairs[pk].get('daily', [])
        if len(h1) < 400 or len(daily) < 80:
            continue
        # Trend-quality regime series for THIS pair (ADX + Choppiness), used by the gate below.
        h1_regime = build_regime(h1); m15_regime = build_regime(m15) if len(m15) >= 40 else None
        cls = PAIR_CLASS.get(pk)
        found = []
        if cls in S5_CLASSES:
            found += detect_s5(pk, h1, daily, 'rsi')
        if cls in HS_CLASSES:
            found += detect_hs(pk, h1, daily, draw)
        if cls in OB_CLASSES:
            found += detect_ob(pk, h1, daily)   # ob now requires reversal-candle confirmation (2026-07-23)
        if cls in TL_CLASSES:
            found += detect_tl(pk, h1, daily)
        if cls in W5PB_CLASSES:
            found += detect_w5pb(pk, h1, daily)
        if cls in S5W_CLASSES:
            found += detect_s5_rsi_wide(pk, h1, daily)
        if cls in FIBGZ_CLASSES:
            found += detect_fibgz(pk, h1, daily)
        # fibgz_t (2026-10-15) — TREND-GATED golden-zone fib, the fix for the demoted fib_gz.
        # Self-gates to comm (h1+4h, SMA50>100>200 align) and major FX (h1, align + London/NY
        # session). Validated over the 3yr all-class book (dantev_winner_overlay.py): the trend
        # filter is the parameter from Deni's winning record that ports, RR2. Robust both-OOS cells
        # only: comm 4h +0.232R PF1.39, comm h1 +0.071R PF1.11, major h1 +0.169R PF1.27.
        found += detect_fibgz_trend(pk, h1, daily)
        # ── PROMOTIONS 2026-10-16 (observer forward record → DEMO cBot feed) ──────────────
        # Promoted from observer-only to accrue real-fill evidence on demo. All three flagged
        # demo_only: the cBot's live exit (fixed RR2 for crypto / 1R trail for index-comm-minor)
        # differs from the harness trailing/structural scorer, so the demo record is the true
        # validation — the same live-vs-model gap that sank twob/tl_nowick. Fwd (shadow log):
        # sweeprev +0.097R n93 (80% WR, both OOS+); volbreak +0.136R n551; zbreak_crypto +0.192R n273.
        for s in detect_sweeprev(pk, h1, daily):           # 4h swept-extreme reversal, structural target
            if s['strategy'] != 'sweeprev':
                continue
            _R = abs(s['entry'] - s['stop'])
            if _R > 0:
                s['rr'] = round(abs(s['target'] - s['entry']) / _R, 3)   # emit the structural-target RR
            found.append(s)
        found += [s for s in detect_volbreak(pk, h1) if s['strategy'] == 'volbreak']            # CRYPTO only (volbreak_ix stays demoted)
        found += [s for s in detect_zbreak(pk, h1, daily) if s['strategy'] == 'zbreak_crypto']  # CRYPTO only
        found += detect_fredtl(pk, h1, daily)   # self-gates to xauusd only
        found += detect_asianglitch(pk, h1, daily)   # self-gates to xauusd only; emits rr=3.0
        found += detect_wm(pk, h1, daily)            # self-gates to crypto only; H1 1:1, emits rr=1.0
        found += detect_obfvg(pk, h1, daily)         # self-gates to xrpusd/usdcad H1; OB+FVG retrace, RR2
        found += detect_gbreak(pk, h1, daily)        # self-gates to xauusd H1; range breakout + expanding ATR, RR2
        found += detect_gtrend(pk, h1, daily)        # self-gates to xauusd H4; 50/200 EMA trend pullback (no choppiness filter), RR2
        # twob (2026-08-11) — 2B failed-breakout reversal, crypto H1. PROMOTED to live: genuine
        # forward n=52 WR 52% +0.090R, BOTH OOS halves +. Validated at a FIXED RR2 (re-scored
        # forward +0.080R), so it emits at the default RR2.
        # twob_cm (2026-08-12) — commodities H1 sibling PROMOTED: fwd n=74 +0.449R both OOS halves
        # +, edge SURVIVES fixed RR2 (re-scored fwd n=61 +0.328R, forward > in-sample).
        # twob_ix (2026-08-20) — indices H1 sibling PROMOTED after turning +ve: fwd n=169 +0.044R
        # both OOS halves +, and at the cBot's fixed RR2 it re-scores fwd n=168 +0.161R (forward >
        # in-sample). Thin edge partly carried by a recent streak — watch its live-vs-model gap.
        found += [s for s in detect_twob(pk, h1) if s['strategy'] in ('twob', 'twob_cm', 'twob_ix')]
        # FMA ($100->$1M) liquidity-sweep + 50-EMA reclaim reversal — GOLD only, m15, RR2.
        # DEMO-FIRST PILOT: emitted to the (demo) swing feed with demo_only=True so the cBot
        # skips it on any live account until it earns forward evidence. detect_fma also emits
        # commodities/index tags — those stay observer-only, so filter to fma_gold here.
        found += [s for s in detect_fma(pk, m15) if s['strategy'] == 'fma_gold']
        # cam_rev (2026-09-13) — Camarilla pivot reversal + session filter, RR1. The only candidate
        # this session to survive the cost-stress (comm/index robust; major/minor cost-sensitive).
        # Gates to major/minor/index/comm PLUS the crypto pilot (btc/eth/xrp/sol via
        # CAM_CRYPTO_PILOT in the harness). Fully LIVE across all those classes — crypto was
        # promoted from demo-only to live 2026-09-19 at the user's direction. The cBot fills at
        # MARKET, so the live WR will likely lag the observer's precise-close 72-84% (tight-R fade
        # is fill-sensitive); the observer runs in parallel as the clean benchmark.
        # 2026-10-03 — pass RAW daily (was _synth_current_daily). detect_cam_rev now sources levels
        # CAUSALLY from the last fully-closed daily bar (bisect lookup), so it fires on today's m15
        # bars using the prior session's levels without needing a synthetic current-day bar — and it
        # now matches the model exactly (the synth hack created the live-vs-model selection gap).
        found += detect_cam_rev(pk, m15, daily)
        # DEMO-ONLY observer promotions (2026-09-13, user-directed "prove on demo/prop first").
        # These four cleared n>=40 + both OOS halves in the shadow harness but had NOT yet earned
        # a live emitter; wired demo_only so the cBot accrues real-fill/real-spread evidence while
        # they're kept OFF any live account. Exit models line up with the cBot: mmove/mmove_c4 are
        # fixed-RR2 (score()); holygrail_cm/_m15 are trail-open, which the cBot's 1R comm-trailing
        # reproduces (crypto/major trailing is off, so mmove rides the fixed RR2 correctly).
        #  • mmove          — crypto H1, multi-pair (no concentration flag); open question is real
        #                     crypto spread, which the demo fill answers.
        #  • holygrail_cm_m15 / holygrail_cm — comm (oil-led); top-heavy on wtiusd but the edge
        #                     survives ex-oil (well-sampled), so a genuine lean, not a single-pair fluke.
        #  • mmove_c4       — comm 4h; FLAGGED: the concentration guard HOLDS this (all R is xagusd,
        #                     NEGATIVE ex-silver). Wired at the user's explicit request; forward demo
        #                     is the cleanest test of whether the silver-only edge is real or noise.
        found += [s for s in detect_mmove(pk, h1, daily) if s['strategy'] in ('mmove', 'mmove_c4')]
        found += [s for s in detect_holygrail(pk, h1) if s['strategy'] == 'holygrail_cm']
        found += [s for s in detect_holygrail_m15(pk, m15) if s['strategy'] == 'holygrail_cm_m15']
        if cls in THREEPUSH_CLASSES:
            found += detect_threepush(pk, h1, daily)
        if cls in ENGULF_CLASSES:
            found += detect_engulf_manip(pk, h1, daily)
        for s in found:
            if s['entry_ts'] < fresh_after:
                continue
            if s['strategy'] in DEMOTED:   # detected but held back from the cBot; harness still logs it
                continue
            if (s['strategy'], pk) in PAIR_DEMOTED:   # per-pair 3yr demotion; harness still observes it
                continue
            if (s['strategy'], pk) in THIN_NEG_HELD:   # thin (n<40) + net-negative 3yr edge — min-sample gate
                continue
            # TREND-QUALITY GATE (2026-09-17) — regime-matched entry filter. Momentum/trend
            # strategies fire only in a trending regime; reversal/fade strategies only outside a
            # strong trend (see trend_regime.py). Forward-validated +0.082R -> +0.106R, both OOS
            # halves. Measured on the signal's own timeframe, causally. The harness still logs the
            # ungated signal, so the observation bench keeps the full regime record; only the LIVE
            # feed is gated. Strategies in neither camp pass through untouched.
            _reg = m15_regime if (s.get('tf') == 'm15' and m15_regime) else h1_regime
            if not passes_gate(s['strategy'], _reg, s['entry_ts']):
                continue
            # SMA200 trend-alignment filter on the LIVE roster (see TREND_FILTER_STRATS note above).
            if s['strategy'] in TREND_FILTER_STRATS:
                _tb = m15 if (s.get('tf') == 'm15') else h1
                if not _trend_aligned(_tb, s['entry_ts'], s['dir']):
                    continue
            # STOP-INVALIDATION guard (2026-09-09). The cBot fills at market whenever it first
            # sees a fresh signal within the 12h window, and the feed runs on GitHub's laggy
            # hourly cron — so a signal can be published (and filled) hours after its trigger.
            # If price has ALREADY traded through the STOP between the trigger bar and now, the
            # setup is dead: filling it late just chases a broken level (e.g. USDCHF hs on this
            # date — stop breached 3h after the trigger, filled 9h late, straight -1R). Refuse to
            # emit it. Causal (past bars only). Backtest (guard_backtest): a no-op at prompt fills,
            # and it holds swing expectancy positive under fill-lag where the unguarded feed goes
            # negative. Scan on the signal's own timeframe; a bar's H/L bounds any intrabar extreme.
            _gb = m15 if s.get('tf') == 'm15' else h1
            if _stop_breached(_gb, s['entry_ts'], data_end, s['stop'], s['dir']):
                continue
            # post-loss re-entry cooloff (losers-only): skip a NEW entry that fires within
            # REENTRY_COOLOFF_H of the last LOSING close on this symbol+strategy. A winning
            # close never populates loss_closes, so back-to-back winners are unaffected.
            if s['strategy'] in REENTRY_COOLOFF:
                lc = loss_closes.get((s['strategy'], pk.upper()))
                if lc is not None and s['entry_ts'] < lc + REENTRY_COOLOFF_H * 3600:
                    continue
            # Regime-tiered sizing for cam_rev: classify the h1 trend-quality regime at the signal's
            # entry (causal), tag it, and scale risk. Non-cam_rev strategies keep neutral sizing.
            _regime = None
            _risk_mult = 1.0
            if s['strategy'] == 'cam_rev':
                _chop = _at(h1_regime, s['entry_ts'])[1]
                if _chop is not None:
                    _regime = 'strong' if _chop < CHOP_LO else 'range'
                    _risk_mult = CAM_REGIME_STRONG_MULT if _chop < CHOP_LO else CAM_REGIME_RANGE_MULT
                # momentum-of-break trim: half-size the 1.5-2.0x-ATR rejection band (>2.0x is already
                # dropped by the detector). mombreak_mult defaults to 1.0 when absent.
                _risk_mult *= s.get('mombreak_mult', 1.0)
            sid = f"{s['strategy']}:{pk}:{int(s['entry_ts'])}"
            rows.append({
                'id': sid,
                'strategy': s['strategy'],
                'regime': _regime,          # 'strong' | 'range' | None (cam_rev only)
                'risk_mult': round(_risk_mult, 3),
                'pair': pk,
                'symbol': pk.upper(),
                'class': cls,
                'dir': s['dir'],
                'stop': round(s['stop'], 8),
                'ref_entry': round(s['entry'], 8),   # reference only; cBot enters at market
                'pivot': round(s['pivot'], 8) if s.get('pivot') is not None else None,  # cam_rev R3/S3 — informational (alert reference), not executed
                'rr': s.get('rr', RR),   # per-signal RR (asianglitch=3.0); others default to RR (2.0)
                'r_pct': R_PCT,
                # 2026-10-05 — ALL swing strategies now use LIMIT entry (was market for non-cam_rev).
                # The per-strategy execution reconciliation (exec_reconcile.py) showed MARKET fills
                # drift ~0.5R from the model entry (late market chase) — the main reason live ran
                # below the backtest (e.g. hs: 92% right bars but -0.21R vs model, 0.54R entry drift,
                # 211m latency). swing_limit_backtest.py then confirmed a resting LIMIT at the entry
                # fills 99-100% on EVERY swing strategy (unlike cam_rev's fade, these structural/
                # momentum levels get revisited) with expectancy within ~0.02-0.04R of the immediate-
                # fill baseline. So a limit fills reliably AND aligns the live fill with the backtest
                # entry, removing the drift. The cBot rests the limit at ref_entry for the 12h window.
                'entry_mode': 'limit',
                # cBot skips demo_only on a live account. cam_rev is LIVE for its robust classes
                # (major/minor/index/comm) but the crypto pilot (btc/eth/xrp/sol) is DEMO-ONLY:
                # the 3yr limit-execution backtest (cam_limit_backtest.py) showed crypto cam_rev is
                # break-even at best and NEGATIVE under any placement latency (-0.12R@30m .. -0.23R@2h,
                # both OOS halves red), so it stays off live capital and is observed on demo only.
                'demo_only': (s['strategy'] in DEMO_ONLY)
                             or (s['strategy'] == 'cam_rev' and pk in CAM_CRYPTO_PILOT),
                'trigger_ts': int(s['entry_ts']),
                'created_ts': int(data_end),
                # cam_rev rests a LIMIT at ref_entry. Two guardrails on how long it may rest: (1) a 2h
                # FRESHNESS cap (CAM_FRESH_HOURS) — stale-signal fills convert worse and produce the ugly
                # round-trip-into-stop run-overs; and (2) the trigger day's session close (22:00 UTC) so it
                # can only fill in-session (off-session fills convert 54% vs 76% WR). The order self-expires
                # at whichever comes first. Market strategies keep the full 12h window.
                'expiry_ts': (min(int(s['entry_ts'] + CAM_FRESH_HOURS * 3600), _session_close_ts(s['entry_ts']))
                              if s['strategy'] == 'cam_rev'
                              else int(s['entry_ts'] + EXPIRY_HOURS * 3600)),
                'state': 'triggered',
            })

    # ---- exposure dedup: one live position per pair (highest-conviction wins) ----
    # Demo-only pilots bypass the cap — they run on a separate (demo) account and must be
    # allowed to trade their pair independently to accrue forward evidence, rather than be
    # suppressed by the higher-priority live signals on the same pair (e.g. fma_gold vs the
    # live gold gbreak/gtrend).
    demo_rows = [r for r in rows if r.get('demo_only')]
    # Demo-only pilots skip the dedup loop below, so give them the same cofire/suppressed
    # shape the deduped rows carry (single-strategy, nothing suppressed) — otherwise the
    # summary print and any consumer that reads these keys hits a KeyError.
    for r in demo_rows:
        r.setdefault('cofire', [r['strategy']])
        r.setdefault('cofire_dirs', [f"{r['strategy']}:{r['dir']}"])
        r.setdefault('suppressed', 0)
    live_rows = [r for r in rows if not r.get('demo_only')]
    by_pair = {}
    for r in live_rows:
        by_pair.setdefault(r['pair'], []).append(r)
    total_raw = len(rows); deduped = []
    for pk, group in by_pair.items():
        group.sort(key=lambda r: (PRIORITY.get(r['strategy'], 9), -r['trigger_ts']))
        primary = dict(group[0])
        primary['cofire'] = sorted({g['strategy'] for g in group})
        primary['cofire_dirs'] = sorted({f"{g['strategy']}:{g['dir']}" for g in group})
        primary['suppressed'] = len(group) - 1
        deduped.append(primary)
    rows = deduped + demo_rows          # demo-only pilots bypass the per-pair cap
    # STRIP TO SURVIVORS — emit ONLY the net-positive live strategies; everything else is dropped from
    # the live feed (still shadow-observed, just not traded). See LIVE_STRATS note above.
    rows = [r for r in rows if r['strategy'] in LIVE_STRATS]

    # ---- scaled exit: split the 2:1 gold signals into 3 partial-TP legs (1R/2R/3R) ----
    scaled = []
    for r in rows:
        if r['strategy'] in SCALED_GOLD and r['pair'] == 'xauusd':
            n = len(SCALE_LEGS)
            for i, rr in enumerate(SCALE_LEGS, 1):
                leg = dict(r)
                leg['id'] = f"{r['id']}:t{i}"
                leg['rr'] = rr                       # per-leg target: 1R / 2R / 3R
                leg['r_pct'] = round(R_PCT / n, 6)   # 1/3 risk each -> total risk = R_PCT
                leg['scaled_leg'] = i; leg['scaled_legs'] = n
                scaled.append(leg)
        else:
            scaled.append(r)
    rows = scaled

    # newest first, stable
    rows.sort(key=lambda r: (-r['trigger_ts'], r['id']))
    out = {
        'schema_version': 1,
        'generated': datetime.now(timezone.utc).isoformat() if False else None,  # stamped by CI env below
        'data_end_ts': int(data_end),
        'raw_signal_count': total_raw,   # pre-dedup (shadow harness logs all of these)
        'count': len(rows),
        'signals': rows,
    }
    # deterministic 'generated' from data_end so re-runs on identical data don't churn
    out['generated'] = datetime.fromtimestamp(data_end, timezone.utc).isoformat()
    with open(OUT, 'w') as f:
        json.dump(out, f, indent=1)
    print(f"swing-signals.json: {len(rows)} live position(s) after dedup from {total_raw} raw signal(s) "
          f"(data_end {int(data_end)}, fresh window {FRESH_HOURS}h)")
    for r in rows[:20]:
        extra = f"  cofire={r['cofire']}" if r.get('suppressed') else ""
        print(f"  {r['id']:<40} {r['dir']:<4} stop={r['stop']} rr={r['rr']}{extra}")


if __name__ == '__main__':
    main()
