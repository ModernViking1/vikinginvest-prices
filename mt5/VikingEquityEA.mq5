//+------------------------------------------------------------------+
//|                                            VikingEquityEA.mq5     |
//|   Viking Invest — equity (.EQ) demo pilot executor for MT5       |
//|                                                                  |
//|  Polls the published equity-signals.json feed and executes the  |
//|  .EQ book (holygrail_eq / holygrail_eq_m15 / twob_eq /          |
//|  volbreak_eq) on an MT5 account. Entry = market on a fresh       |
//|  'armed' signal; exit = TRAILING RUNNER (arm at +ArmR, ride     |
//|  DistR behind the best price, hard time-horizon from            |
//|  trail_hold_bars x timeframe). SL-only on entry (no fixed TP).  |
//|                                                                  |
//|  SCAFFOLD — demo-first. Default is DEMO-ONLY and it refuses to   |
//|  trade a live account unless you explicitly opt in. Test on the  |
//|  demo account, confirm fills match the feed, THEN consider live. |
//|  The signal server never connects here: this EA pulls a public   |
//|  read-only JSON; your account credentials never leave MT5.       |
//|                                                                  |
//|  SETUP (one-time): MT5 → Tools → Options → Expert Advisors →     |
//|    tick "Allow WebRequest for listed URL" and add:              |
//|       https://cdn.jsdelivr.net                                   |
//|    Attach to ONE chart (any symbol); it manages all .EQ symbols. |
//+------------------------------------------------------------------+
#property copyright "Viking Invest"
#property version   "1.11"
#property strict

#include <Trade/Trade.mqh>
#include <Trade/PositionInfo.mqh>

input string InpFeedURL      = "https://cdn.jsdelivr.net/gh/ModernViking1/vikinginvest-prices@main/equity-signals.json";
input string InpLocalFile    = "";        // if set, read this file from MQL5/Files instead of the URL
                                          //   (bridge mode — equity_bridge.py writes it there). e.g. "equity-signals.json"
input int    InpPollSeconds  = 30;        // feed poll cadence (OANDA/equity feed refreshes ~15 min)
input double InpRiskPct      = 0.5;       // risk per trade, % of account equity
input long   InpMagic        = 5204940;   // EA magic (ties positions to this EA)
input int    InpMaxAgeMin    = 120;       // skip a signal whose entry bar is older than this
input bool   InpAllowLive    = false;     // HARD GUARD: false = trade DEMO accounts only
input int    InpMaxOpenPerSym= 1;         // max concurrent EA positions per symbol
input int    InpSlippagePts  = 30;        // max deviation (points)
input double InpMaxNotionalPct = 20.0;    // cap a position's NOTIONAL at this % of equity (the real
                                          //   size governor for stock CFDs — tight stops would make
                                          //   pure 0.5%-risk sizing hugely over-leveraged). EU/UK/JP/HK.
input double InpMaxNotionalPctUS = 100.0; // US (.NAS/.NYSE) notional cap — raised from 20%. equity_cap_sweep
                                          //   over 3yr: US commission is ~1.2bp (vs EU 22-26bp), so the
                                          //   tight-stop m15 strategies are starved at 20% (risk ~0.03% not
                                          //   0.5%). 20%->100% ~3x's US net with DD only ~8%->11%. EU stays
                                          //   at InpMaxNotionalPct (20%) — a higher cap there just amplifies
                                          //   the 20x commission drag.
input double InpMaxLot       = 100000.0;  // absolute lot backstop (notional cap normally binds first)
input double InpMinNotionalFracPct = 1.0; // SPEC-SANITY guard (US): skip a fill whose TRUE notional
                                          // (lots*price*contractSize) is below this % of equity. A flaky/
                                          // zero SYMBOL_TRADE_TICK_VALUE (seen on IC Markets US CFDs after
                                          // a weekend reconnect) blows up the risk/notional math and
                                          // collapses the size to a junk fraction (0.1-12u) while legit
                                          // sizing is hundreds/1000s (always several % of equity). Validates
                                          // with reliable inputs only (price+contract), NOT tickVal. 0 = OFF.
input double InpMaxLossPct   = 4.0;       // CATASTROPHIC BACKSTOP: force-close any position whose floating
                                          //   loss exceeds this % of equity (0 = off). equity_gap_study
                                          //   found earnings-scale gaps can blow a tight-stop position far
                                          //   past -1R (worst -235R); the raised US cap amplifies the $ hit.
                                          //   NOTE: this cannot undo an instantaneous overnight gap (the loss
                                          //   realises at the gapped open) — the earnings blackout in the
                                          //   bridge is the primary gap defence; this bounds everything else
                                          //   (fast intraday crashes, short tails, continued post-gap bleed).
input bool   InpSpikeGuard      = true;   // BAD-TICK SPIKE GUARD on exit management. The broker's US CFD
                                          //   feed occasionally prints a lone outlier tick (the flaky
                                          //   tick-value issue). Without this, such a spike could latch the
                                          //   trail's 'best' (over-tightening the stop -> premature exit on
                                          //   reversion) or trip the backstop on a phantom floating loss.
                                          //   When on, a mark that jumps > InpSpikeMaxMovePct vs the last
                                          //   TRUSTED mark is treated as suspect and IGNORED for best/trail/
                                          //   backstop until a 2nd check confirms it. NOTE: this guards the
                                          //   EA's OWN exit decisions only; the broker-side SL is unchanged
                                          //   (the broker already filters bad ticks for execution).
input double InpSpikeMaxMovePct = 3.0;    // a per-check mark jump beyond this % of price is a suspect spike
input bool   InpVerbose      = true;      // log decisions
// ── Execution fixes (2026-10-08) ──────────────────────────────────────────────
input string InpEntryMode    = "limit";   // "limit" = rest a limit AT the model entry (aligns fills
                                          //   with the backtest; a favourable market price fills now);
                                          //   "market" = legacy immediate market entry.
input double InpMaxSpreadPct = 40.0;      // SPREAD GATE: skip if the live spread exceeds this % of the
                                          //   stop distance (R) — cuts the wide-spread/gappy fills that
                                          //   closed worse than -1R in the live record.
input int    InpLimitExpiryMin = 240;     // a resting limit entry expires unfilled after this (no chase)
input double InpTrailDistR    = 0.75;     // trail the stop this many R behind the best price once armed
                                          //   (arm stays +1R). 0.75 beat 1.0 by +0.020R/trade over 137k
                                          //   signals / 3yr / both OOS halves / every asset class.
// ── Weekend-flat + portfolio risk cap (2026-10-19; eod_study + cross-region review) ───────────
input bool   InpWeekendFlat        = true;   // close EA positions before the weekend. eod_study (152k trades):
                                             //   the Fri->Mon gap is -0.043R / 54% adverse; a flat-before-weekend
                                             //   rule ~2x's the book's expectancy (+0.013 vs +0.006R).
input int    InpWkndFlatMinBefore  = 10;     // flatten this many minutes before a symbol's FRIDAY session close
input bool   InpIntradayFlat        = true;   // INTRADAY SESSION-FLAT — RE-ENABLED 2026-12-25 (user, option B: HALF-SIZE overnight, see
                                             // KeepFrac). Trigger: 2026-12-22 US open — 5 overnight ma_pull positions gapped
                                             // past stops in one rotation (long semis/tech + short defensives, -$46k), and live
                                             // per-trade edge (~+0.02R net) is not paying for the overnight tail.
                                             // History: DISABLED 2026-11-16 (user). It was a BLUNT
                                             // fix for the overnight gap-through tail (2026-11-03: ma_pull longs
                                             // gapped past stops at the open). The over-extension STRETCH GATE
                                             // (bridge-side _ma_stretch_ok) is the PRECISE fix: it already drops the
                                             // non-extended trades that were gapping, so what remains has enough
                                             // mean-reversion follow-through to PAY for overnight exposure. On the
                                             // stretch-filtered set, HOLDING earns +0.164R/trade (both-OOS) vs
                                             // +0.117R flat — +40% total R; the cost is a fatter gap-tail (capped by
                                             // the 4% backstop). Re-enable (true) to flatten the listed strats again;
                                             // STRATEGY-SPECIFIC (swing h1/4h books were always meant to hold).
input string InpIntradayFlatStrats  = "ma_pull_eq"; // comma list of strategy tags (comment prefix) to flatten at
                                             // the close, e.g. "ma_pull_eq,holygrail_eq_m15". Others untouched.
input double InpIntradayFlatKeepFrac= 0.5;   // 2026-12-25: 0.5 (user, option B). fraction of the position to KEEP overnight: 0.0 = full flat (the
                                             // study's recommendation); 0.5 = half-size overnight (keeps ~89% of
                                             // edge, cuts the gap tail ~70%). Trims once per day held into close.
input int    InpIntradayFlatMinBefore = 10;  // trim/flatten this many minutes before the symbol's session close
// PORTFOLIO caps DISABLED for demo full-strategy testing (user 2026-10-20): at 1000-units/symbol the
// high-priced names (LLY/BLK/MA …) stack to ~300% notional, so a 150% cap blocked ~all new entries
// incl. ma_pull_eq. On demo the only cost of high leverage is bigger P&L swings (= more test data),
// and the per-position 4% backstop + weekend-flat still apply. *** RE-ENABLE BEFORE ANY LIVE FUNDING ***
// (notional ~150%, risk ~8%) — leverage stacking is a real risk on live capital. Shrink-to-fit when >0.
input double InpMaxBookNotionalPct = 0.0;    // PORTFOLIO cap: TOTAL open notional, % equity (0=OFF; set ~150 live)
input double InpMaxBookRiskPct     = 0.0;    // PORTFOLIO cap: TOTAL open risk-to-stop, % equity (0=OFF; set ~8 live)
input double InpSectorRiskCapPct   = 1.5;    // CORRELATION cap: max concurrent RISK-to-stop per SECTOR per
                                             // DIRECTION, % equity (0=OFF). The real fix for a correlated
                                             // cluster — e.g. the 2026-11-02 ma_pull run that put 11 longs
                                             // (mostly financials) on at once and stacked the one-side risk.
                                             // Shrink-to-fit: a new entry is sized DOWN to the sector's
                                             // remaining budget (not rejected — a count cap bled ~50% of
                                             // edge in the sim via first-come selection). Book-wide (ALL .EQ
                                             // strategies count). Default from the 3yr ma_pull concurrency
                                             // sim (~halves the sleeve's max drawdown at 1.5%); IN-SAMPLE —
                                             // forward-validate / tune on the next MT5 export before trusting.
input double InpDirRiskCapPct      = 3.0;    // DIRECTION cap: max TOTAL concurrent risk-to-stop on one side
                                             // (all longs OR all shorts), % equity (0=OFF). TIGHTENED 6->3
                                             // 2026-11-19 (user): with overnight holds on, a market-wide gap
                                             // can blow a whole one-sided book through its stops at the open
                                             // (11-18/11-19: clusters of longs gapped -1.5..-2R). At 3% even a
                                             // ~2R one-sided gap caps the new loss near ~6% of equity (was ~12%
                                             // at 6%). Backstop above the per-sector cap. Interacts with
                                             // InpMaxBookRiskPct (both-sides) if set.
input bool   InpEodDirTrim         = true;   // EOD OVERNIGHT one-sided cap (user 2026-11-19): N min before the
                                             // US close, if a side's open risk-to-stop still exceeds
                                             // InpDirRiskCapPct, CLOSE positions on that side (UN-ARMED first —
                                             // they carry the full gap-new-loss; trailing winners are left) until
                                             // it's back under. The entry cap already holds this intraday, but it
                                             // is NOT retroactive: positions opened under an older/higher cap
                                             // would otherwise carry overnight above the new cap. Once/day.
input int    InpCloseOnlyRetryMin  = 3;      // after a CLOSE_ONLY reject (rc 10044 — symbol in a transient
                                             //   out-of-session/pre-open/post-close window), back off this many
                                             //   minutes per symbol then retry. The signal is KEPT (not dropped)
                                             //   so it fills on reopen while still within its max-age window.

CTrade        trade;
CPositionInfo pos;

// per-ticket trail state (rebuilt on init from open EA positions)
struct TrailState { ulong ticket; double entry; double initStop; double R; int dir; bool armed; double best; datetime expiry;
                    double trustedPx; int suspectN;      // spike-guard: last trusted mark + consecutive-suspect count
                    int flatDay; };                      // intraday-flat: yyyymmdd it was last trimmed (once/day guard)
TrailState gStates[];
int        gEodTrimDay = 0;   // yyyymmdd the EOD one-sided overnight cap last ran (once/day guard)
// per-symbol close-only backoff (rc 10044): retry-after timestamps so a transient out-of-session
// window doesn't make us re-send every poll, while the signal stays alive to fill on reopen.
string   gCoSym[];
datetime gCoUntil[];
string      gActed[];          // signal ids already acted this session (dedup)
string      gActedFile = "viking_equity_acted.csv";
string      gOpenLedger = "equity_trades_open.csv";   // ticket->entry/SL so WR/RR can be computed

//+------------------------------------------------------------------+
int OnInit()
  {
   trade.SetExpertMagicNumber(InpMagic);
   trade.SetDeviationInPoints(InpSlippagePts);
   trade.SetTypeFillingBySymbol(_Symbol);
   LoadActed();
   RebuildStates();
   EventSetTimer(MathMax(5, InpPollSeconds));
   PrintFormat("VikingEquityEA init — demo-only=%s, risk=%.2f%%, feed=%s",
               (string)(!InpAllowLive), InpRiskPct, InpFeedURL);
   PrintFormat("  weekend-flat=%s (%dm pre Fri close) | book caps: notional<=%.0f%%, risk<=%.1f%% of equity",
               (string)InpWeekendFlat, InpWkndFlatMinBefore, InpMaxBookNotionalPct, InpMaxBookRiskPct);
   PrintFormat("  correlation caps: sector<=%.2f%%/dir, direction<=%.2f%% of equity (0=off) | EOD dir-trim=%s",
               InpSectorRiskCapPct, InpDirRiskCapPct, (string)InpEodDirTrim);
   PrintFormat("  intraday-flat=%s strats=[%s] keep=%.0f%% (%dm pre close)",
               (string)InpIntradayFlat, InpIntradayFlatStrats, 100.0*InpIntradayFlatKeepFrac, InpIntradayFlatMinBefore);
   if(!IsTradeableAccount())
      Print("WARNING: live account + AllowLive=false → EA will NOT place trades (demo guard).");
   return(INIT_SUCCEEDED);
  }

void OnDeinit(const int reason){ EventKillTimer(); }

//+------------------------------------------------------------------+
//| Poll the feed on the timer                                       |
//+------------------------------------------------------------------+
void OnTimer()
  {
   AdoptNewPositions();                         // track any limit-entry fill before managing/trailing
   ManageOpen(true);                            // trail/time-exit + heartbeat every 30s — NOT dependent
                                                // on the chart symbol ticking (the AAPL.NAS-quiet trap)
   string body;
   bool ok = (StringLen(InpLocalFile) > 0) ? ReadLocalBody(InpLocalFile, body) : HttpGet(InpFeedURL, body);
   if(!ok)
      return;                                   // transient fetch/read failure → try next tick

   // kill-switch / demo-default are top-level; signals is the array
   if(JTopBool(body, "killed"))
     { if(InpVerbose) Print("feed kill_switch active — standing down"); return; }

   string arr;
   if(!ExtractArray(body, "signals", arr))
      return;

   string objs[];
   int n = SplitObjects(arr, objs);
   for(int i=0;i<n;i++)
      ProcessSignal(objs[i]);
  }

//+------------------------------------------------------------------+
//| Manage trailing + time-exit                                      |
//| Runs from BOTH OnTick and OnTimer. OnTick alone is unreliable: it |
//| only fires on the ATTACHED chart's symbol, so if that symbol is   |
//| quiet (e.g. AAPL.NAS between ticks) the trail on every OTHER open  |
//| position never updates. Calling it on the 30s timer guarantees the |
//| runner exit ratchets regardless of the chart symbol's tick flow.   |
//+------------------------------------------------------------------+
void ManageOpen(bool beat=false)
  {
   EodDirTrim();                                   // EOD one-sided overnight cap (self-guarded: window + once/day)
   for(int i=ArraySize(gStates)-1; i>=0; i--)
     {
      if(!PositionSelectByTicket(gStates[i].ticket)) { Remove(i); continue; }
      string sym = PositionGetString(POSITION_SYMBOL);
      double bid = SymbolInfoDouble(sym, SYMBOL_BID);
      double ask = SymbolInfoDouble(sym, SYMBOL_ASK);
      double px  = (gStates[i].dir>0) ? bid : ask;      // conservative mark for the open side
      double R   = gStates[i].R;
      if(R<=0){ continue; }

      // hard time horizon
      if(TimeCurrent() >= gStates[i].expiry)
        { trade.PositionClose(gStates[i].ticket); if(InpVerbose) PrintFormat("%s: horizon close", sym); continue; }

      // BAD-TICK SPIKE GUARD — a lone outlier mark must not drive the trail or the backstop. A mark
      // that jumps > InpSpikeMaxMovePct vs the last TRUSTED mark is suspect and ignored for price-based
      // exit management until a 2nd consecutive check confirms the move (then it becomes trusted). Time-
      // based exits (horizon above, weekend below) are unaffected; the broker-side SL is unchanged.
      bool pxTrusted = true;
      if(InpSpikeGuard)
        {
         if(gStates[i].trustedPx <= 0) gStates[i].trustedPx = px;          // seed on the first managed tick
         else
           {
            double movePct = MathAbs(px - gStates[i].trustedPx) / gStates[i].trustedPx * 100.0;
            if(movePct > InpSpikeMaxMovePct)
              {
               gStates[i].suspectN++;
               if(gStates[i].suspectN >= 2) { gStates[i].trustedPx = px; gStates[i].suspectN = 0; }  // 2 in a row = real
               else { pxTrusted = false;
                      if(beat) PrintFormat("SPIKE-GUARD %-10s px=%.4f jumped %.1f%% vs trusted %.4f — ignored this check",
                                           sym, px, movePct, gStates[i].trustedPx); }
              }
            else { gStates[i].trustedPx = px; gStates[i].suspectN = 0; }    // normal mark
           }
        }

      // catastrophic per-position backstop — force-close if the floating loss exceeds InpMaxLossPct
      // of equity. Bounds the tail the gap study exposed (worst -235R) + any fast intraday blowup.
      // Gated on pxTrusted so a phantom spike can't trip it (a real breach confirms within one check).
      if(InpMaxLossPct > 0 && pxTrusted)
        {
         double eqNow = AccountInfoDouble(ACCOUNT_EQUITY);
         double fpl   = PositionGetDouble(POSITION_PROFIT) + PositionGetDouble(POSITION_SWAP);
         if(eqNow > 0 && fpl < -InpMaxLossPct/100.0 * eqNow)
           {
            trade.PositionClose(gStates[i].ticket);
            if(InpVerbose) PrintFormat("%s: MAX-LOSS backstop close (floating %.2f = %.1f%% of equity)", sym, fpl, 100.0*fpl/eqNow);
            continue;
           }
        }

      // weekend-flat — close before the weekend (eod_study: holding over the Fri->Mon gap is a net drag)
      if(NearWeekendClose(sym))
        { trade.PositionClose(gStates[i].ticket); if(InpVerbose) PrintFormat("%s: WEEKEND-FLAT close", sym); continue; }

      // INTRADAY SESSION-FLAT — for the configured strategies (default ma_pull_eq), don't carry past the US
      // close. Kills the overnight gap-through tail (the 2026-11-03 blowups). Strategy comes from the position
      // comment prefix (the signal id "strat:pair:ts"); a mangled/absent comment just fails safe (no flatten).
      // KeepFrac=0 => full close; >0 => trim to that fraction once per day (residual keeps trailing).
      if(InpIntradayFlat && NearSessionCloseToday(sym))
        {
         string cmt = PositionGetString(POSITION_COMMENT);
         int cp = StringFind(cmt, ":"); string strat = (cp > 0) ? StringSubstr(cmt, 0, cp) : cmt;
         MqlDateTime nd; TimeToStruct(TimeCurrent(), nd);
         int today = nd.year*10000 + nd.mon*100 + nd.day;
         if(InList(strat, InpIntradayFlatStrats) && gStates[i].flatDay != today)
           {
            double vol  = PositionGetDouble(POSITION_VOLUME);
            double vmin = SymbolInfoDouble(sym, SYMBOL_VOLUME_MIN);
            double vstp = SymbolInfoDouble(sym, SYMBOL_VOLUME_STEP);
            double keep = (InpIntradayFlatKeepFrac > 0) ? vol*InpIntradayFlatKeepFrac : 0.0;
            if(vstp > 0) keep = MathFloor(keep/vstp)*vstp;
            if(keep < vmin)
              { trade.PositionClose(gStates[i].ticket);          // full flat: no day-guard, retries till it closes
                if(InpVerbose) PrintFormat("%s: INTRADAY-FLAT close (%s)", sym, strat); continue; }
            double closeVol = vol - keep;
            if(closeVol >= vmin && trade.PositionClosePartial(gStates[i].ticket, closeVol))
              { gStates[i].flatDay = today;                       // trim once/day only on a SUCCESSFUL partial close
                if(InpVerbose) PrintFormat("%s: INTRADAY-FLAT trim %.2f->%.2f (keep %.0f%%, %s)",
                                           sym, vol, keep, 100.0*InpIntradayFlatKeepFrac, strat); }
            // residual kept overnight — fall through so the trailing runner keeps managing it
           }
        }

      // track best price — SPIKE-GUARDED: never latch 'best' onto an unconfirmed outlier mark
      if(pxTrusted)
        {
         if(gStates[i].dir>0) gStates[i].best = MathMax(gStates[i].best, px);
         else                 gStates[i].best = MathMin(gStates[i].best, px);
        }

      // arm once profit >= ArmR*R (ArmR folded into initStop distance == 1R; arm at +1R)
      double profitR = (gStates[i].dir>0) ? (px-gStates[i].entry)/R : (gStates[i].entry-px)/R;
      if(pxTrusted && !gStates[i].armed && profitR >= 1.0) gStates[i].armed = true;    // arm at +1R (TRAIL_ARM)

      int    dg    = (int)SymbolInfoInteger(sym, SYMBOL_DIGITS);
      double curSL = PositionGetDouble(POSITION_SL);
      // where the trail WOULD sit (shown pre-arm too, so you can see it waiting)
      double trailSL = NormalizeDouble((gStates[i].dir>0) ? gStates[i].best - InpTrailDistR*R : gStates[i].best + InpTrailDistR*R, dg);

      // HEARTBEAT — one line per open position per poll, so the Experts log shows the runner is live:
      // armed state, R, current profit in R, best price seen, and where the trailing stop sits/will sit.
      if(beat)
         PrintFormat("HB %-10s %-4s %s  R=%.4f  profit=%+.2fR  px=%.4f  best=%.4f  SL %.4f->%.4f",
                     sym, (gStates[i].dir>0?"buy":"sell"), (gStates[i].armed?"ARMED":"wait "),
                     R, profitR, px, gStates[i].best, curSL, (gStates[i].armed?trailSL:curSL));

      if(!gStates[i].armed) continue;

      // trail 1R behind the best (TRAIL_DIST=1R) — only on a trusted mark ('best' is already spike-guarded)
      bool improve = pxTrusted && ((gStates[i].dir>0) ? (trailSL > curSL) : (trailSL < curSL || curSL==0));
      if(improve)
        {
         double tp = PositionGetDouble(POSITION_TP);
         if(trade.PositionModify(gStates[i].ticket, trailSL, tp))
            PrintFormat("TRAIL %-10s SL %.4f -> %.4f  (best %.4f, %.2fR behind; now +%.2fR)",
                        sym, curSL, trailSL, gStates[i].best, InpTrailDistR, profitR);
         else
            PrintFormat("TRAIL FAIL %-10s -> %.4f: %d %s", sym, trailSL,
                        trade.ResultRetcode(), trade.ResultRetcodeDescription());
        }
     }
  }

void OnTick(){ ManageOpen(false); }   // responsive trail on the attached symbol's ticks (quiet)

//+------------------------------------------------------------------+
//| Decide + place a single signal                                  |
//+------------------------------------------------------------------+
void ProcessSignal(const string obj)
  {
   string id    = JGetStr(obj, "id");
   string sym   = JGetStr(obj, "sym");
   string dirS  = JGetStr(obj, "dir");
   string state = JGetStr(obj, "state");
   double entry = JGetNum(obj, "entry");
   double stop  = JGetNum(obj, "stop");
   double ageM  = JGetNum(obj, "age_min");
   bool   demo  = JGetBool(obj, "demo_only");
   double armR  = JGetNum(obj, "trail_arm_r");    // informational; arm/dist are 1R by design
   double holdB = JGetNum(obj, "trail_hold_bars");
   string tf    = JGetStr(obj, "tf");
   double maxAge= JGetNum(obj, "max_age_min");    // per-signal age cap (e.g. 4h needs >120); 0 => default
   if(maxAge <= 0) maxAge = InpMaxAgeMin;
   if(id=="" || sym=="" || entry<=0 || stop<=0) return;

   // demo guard
   if(demo && !IsTradeableAccount())
     { if(InpVerbose) PrintFormat("skip %s — demo_only but account not demo (AllowLive=%s)", id, (string)InpAllowLive); return; }
   if(ageM > maxAge) { if(InpVerbose) PrintFormat("skip %s — stale (%.0f>%.0f min)", id, ageM, maxAge); return; }
   if(AlreadyActed(id))    return;
   if(OpenCountForSymbol(sym) + PendingCountForSymbol(sym) >= InpMaxOpenPerSym) return;  // count resting limits too
   if(!SymbolSelect(sym, true)) { PrintFormat("skip %s — symbol %s not in Market Watch", id, sym); return; }
   if((ENUM_SYMBOL_TRADE_MODE)SymbolInfoInteger(sym, SYMBOL_TRADE_MODE)==SYMBOL_TRADE_MODE_DISABLED) return;
   if(NearWeekendClose(sym)) { if(InpVerbose) PrintFormat("skip %s — weekend-flat window (no new entry before the weekend)", id); return; }
   if(InCloseOnlyCooldown(sym)) return;   // backing off after a recent close-only (10044) reject on this symbol

   int dir = (dirS=="bull") ? 1 : -1;
   if(MathAbs(entry - stop) <= 0) return;

   int    digits = (int)SymbolInfoInteger(sym, SYMBOL_DIGITS);
   double point  = SymbolInfoDouble(sym, SYMBOL_POINT);
   double ask    = SymbolInfoDouble(sym, SYMBOL_ASK);
   double bid    = SymbolInfoDouble(sym, SYMBOL_BID);
   // broker minimum distance between market and a stop/pending (stock CFDs enforce it -> retcode 10016)
   double minDist = (double)SymbolInfoInteger(sym, SYMBOL_TRADE_STOPS_LEVEL) * point;

   // SPREAD GATE — skip a wide-spread fill (the fills that closed worse than -1R in the live record).
   double Rmodel = MathAbs(entry - stop);
   double spread = ask - bid;
   if(Rmodel > 0 && spread > (InpMaxSpreadPct/100.0)*Rmodel)
     { if(InpVerbose) PrintFormat("skip %s — spread %.5f = %.0f%% of R (cap %.0f%%)", id, spread, 100.0*spread/Rmodel, InpMaxSpreadPct); return; }

   // ENTRY MODE — rest a LIMIT at the model entry so the fill matches the backtest, EXCEPT when the
   // market is already at a favourable price (take it now) or within the broker's min pending distance.
   bool useMarket = (InpEntryMode != "limit");
   if(!useMarket)
     {
      if(dir>0 && ask <= entry) useMarket = true;           // can buy now at/below the model entry
      if(dir<0 && bid >= entry) useMarket = true;           // can sell now at/above the model entry
      if(dir>0 && (ask - entry) < minDist) useMarket = true; // limit would sit too close to market
      if(dir<0 && (entry - bid) < minDist) useMarket = true;
     }

   if(useMarket)
     {
      double price = (dir>0) ? ask : bid;
      double sl = stop;
      if((dir>0 && sl>=price) || (dir<0 && sl<=price))
        { if(InpVerbose) PrintFormat("skip %s — SL %.5f wrong side of market %.5f (setup moved)", id, sl, price); return; }
      if(dir>0 && (price-sl)<minDist) sl = price - minDist;
      if(dir<0 && (sl-price)<minDist) sl = price + minDist;
      sl = NormalizeDouble(sl, digits);
      double R = MathAbs(price - sl); if(R<=0) return;
      double lots = LotsForRisk(sym, R, price, dir);
      if(lots<=0) { PrintFormat("skip %s — lot sizing <=0", id); return; }
      bool ok = (dir>0) ? trade.Buy(lots, sym, 0.0, sl, 0.0, id)
                        : trade.Sell(lots, sym, 0.0, sl, 0.0, id);
      if(!ok) { HandleOrderFail(id, sym, dirS); return; }
      ulong ticket = trade.ResultOrder();
      ulong ptk = FindPositionByComment(sym, id);
      double holdSec = holdB * TfMinutes(tf) * 60.0;
      ulong statetk = (ptk>0?ptk:ticket);
      AddState(statetk, price, sl, R, dir, TimeCurrent()+(datetime)holdSec);
      LogOpen(statetk, id, sym, dir, price, sl, lots);
      MarkActed(id);
      PrintFormat("PLACED(mkt) %s %s %.2f @ %.4f SL %.4f (R=%.4f)", sym, dirS, lots, price, sl, R);
      return;
     }

   // LIMIT at the model entry — rests until filled or expires (no chase). AdoptNewPositions() picks it
   // up on fill (reading the id from the position comment) so the trailing runner tracks it from there.
   double lp = NormalizeDouble(entry, digits);
   double sll = stop;
   if((dir>0 && sll>=lp) || (dir<0 && sll<=lp))
     { if(InpVerbose) PrintFormat("skip %s — SL %.5f wrong side of entry %.5f", id, sll, lp); return; }
   if(dir>0 && (lp-sll)<minDist) sll = lp - minDist;
   if(dir<0 && (sll-lp)<minDist) sll = lp + minDist;
   sll = NormalizeDouble(sll, digits);
   double Rl = MathAbs(lp - sll); if(Rl<=0) return;
   double lotsL = LotsForRisk(sym, Rl, lp, dir);
   if(lotsL<=0) { PrintFormat("skip %s — lot sizing <=0", id); return; }
   datetime exp = TimeCurrent() + (datetime)(InpLimitExpiryMin*60);
   bool okL = (dir>0) ? trade.BuyLimit(lotsL, lp, sym, sll, 0.0, ORDER_TIME_SPECIFIED, exp, id)
                      : trade.SellLimit(lotsL, lp, sym, sll, 0.0, ORDER_TIME_SPECIFIED, exp, id);
   if(!okL) { HandleOrderFail(id, sym, dirS); return; }
   MarkActed(id);
   PrintFormat("LIMIT %s %s %.2f @ %.4f SL %.4f (R=%.4f, exp %dm) — adopts on fill", sym, dirS, lotsL, lp, sll, Rl, InpLimitExpiryMin);
  }

// Append an opened trade to the ledger (ticket,id,sym,dir,entry,initSL,lots,open_epoch). The bridge
// matches these to MT5's closed deals to compute realised R-multiples (win rate / RR).
void LogOpen(ulong tk, const string id, const string sym, int dir, double entry, double sl, double lots)
  {
   int h = FileOpen(gOpenLedger, FILE_READ|FILE_WRITE|FILE_TXT|FILE_ANSI|FILE_SHARE_READ|FILE_SHARE_WRITE);
   if(h==INVALID_HANDLE) return;
   FileSeek(h, 0, SEEK_END);
   FileWriteString(h, StringFormat("%I64u,%s,%s,%d,%.5f,%.5f,%.2f,%I64d\n",
                                    tk, id, sym, dir, entry, sl, lots, (long)TimeCurrent()));
   FileClose(h);
  }

//+------------------------------------------------------------------+
//| Portfolio exposure + weekend-flat helpers                        |
//+------------------------------------------------------------------+
// Total open NOTIONAL across all this-EA positions, in account currency.
double BookNotionalCcy()
  {
   double tot = 0;
   for(int i = PositionsTotal()-1; i >= 0; i--)
     {
      ulong tk = PositionGetTicket(i);
      if(!PositionSelectByTicket(tk)) continue;
      if(PositionGetInteger(POSITION_MAGIC) != InpMagic) continue;
      string s = PositionGetString(POSITION_SYMBOL);
      double tv = SymbolInfoDouble(s, SYMBOL_TRADE_TICK_VALUE);
      double tz = SymbolInfoDouble(s, SYMBOL_TRADE_TICK_SIZE);
      if(tz > 0)
         tot += PositionGetDouble(POSITION_VOLUME) * PositionGetDouble(POSITION_PRICE_OPEN) * tv / tz;
     }
   return tot;
  }

// Total open RISK-to-initial-stop across this-EA positions (account ccy), from tracked gStates.R.
double BookRiskCcy()
  {
   double tot = 0;
   for(int i = ArraySize(gStates)-1; i >= 0; i--)
     {
      if(!PositionSelectByTicket(gStates[i].ticket)) continue;
      string s = PositionGetString(POSITION_SYMBOL);
      double tv = SymbolInfoDouble(s, SYMBOL_TRADE_TICK_VALUE);
      double tz = SymbolInfoDouble(s, SYMBOL_TRADE_TICK_SIZE);
      if(tz > 0)
         tot += (gStates[i].R / tz) * tv * PositionGetDouble(POSITION_VOLUME);
     }
   return tot;
  }

// ── Sector map for the correlation cap (InpSectorRiskCapPct) ────────────────────────────────────────
// AUTHORITATIVE copy of the symbol->sector grouping. It lives HERE (not in the feed) because the EA must
// classify ALREADY-OPEN positions by symbol to sum sector risk, which a per-signal feed field can't do.
// KEEP IN SYNC with equity_bridge.py's SYMBOLS universe: when a US/JP name is added there, add its base
// ticker to the right line below (see the matching note by SYMBOLS in equity_bridge.py). Base ticker =
// the part before the FINAL '.' (so "BRK-B.NYSE"->"BRK-B", "7267.TSE"->"7267"). Unknown names -> "OTHER"
// (OTHER is still capped as its own bucket, so a forgotten symbol fails safe = throttled, not unlimited).
bool InList(const string tok, const string csv)
  {
   string parts[]; int n = StringSplit(csv, ',', parts);
   for(int i = 0; i < n; i++) if(parts[i] == tok) return true;
   return false;
  }
string SymbolSector(const string sym)
  {
   int cut = StringLen(sym);
   for(int i = StringLen(sym)-1; i >= 0; i--) if(StringGetCharacter(sym, i) == '.') { cut = i; break; }
   string b = StringSubstr(sym, 0, cut);   // base ticker
   if(InList(b, "AAPL,MSFT,NVDA,ASML,SNOW,WDAY,ADBE,AMD,AVGO,CRM,IBM,INTU,TXN,ACN,6758")) return "TECH";
   if(InList(b, "AXP,JPM,BLK,MA,BRK-B,GS,COIN,HOOD,BAC,V,8306"))                           return "FIN";
   if(InList(b, "LLY,TMO,MCK,ABBV,AMGN,JNJ,UNH,DHR,ISRG"))                                 return "HLTH";
   if(InList(b, "AMZN,TSLA,MCD,COST,MELI,AZO,HD,LOW,7267,7974"))                           return "CONS";
   if(InList(b, "GWW,DE,GD,FDX,UNP,GE,HON,RTX"))                                           return "IND";
   if(InList(b, "CVX"))                                                                    return "ENERGY";
   return "OTHER";
  }

// Open RISK-to-initial-stop on ONE DIRECTION (account ccy), from tracked gStates — mirrors BookRiskCcy.
double DirRiskCcy(int dir)
  {
   double tot = 0;
   for(int i = ArraySize(gStates)-1; i >= 0; i--)
     {
      if(gStates[i].dir != dir) continue;
      if(!PositionSelectByTicket(gStates[i].ticket)) continue;
      string s = PositionGetString(POSITION_SYMBOL);
      double tv = SymbolInfoDouble(s, SYMBOL_TRADE_TICK_VALUE);
      double tz = SymbolInfoDouble(s, SYMBOL_TRADE_TICK_SIZE);
      if(tz > 0) tot += (gStates[i].R / tz) * tv * PositionGetDouble(POSITION_VOLUME);
     }
   return tot;
  }
// Open RISK-to-initial-stop on one SECTOR + DIRECTION (account ccy).
double SectorRiskCcy(const string sec, int dir)
  {
   double tot = 0;
   for(int i = ArraySize(gStates)-1; i >= 0; i--)
     {
      if(gStates[i].dir != dir) continue;
      if(!PositionSelectByTicket(gStates[i].ticket)) continue;
      string s = PositionGetString(POSITION_SYMBOL);
      if(SymbolSector(s) != sec) continue;
      double tv = SymbolInfoDouble(s, SYMBOL_TRADE_TICK_VALUE);
      double tz = SymbolInfoDouble(s, SYMBOL_TRADE_TICK_SIZE);
      if(tz > 0) tot += (gStates[i].R / tz) * tv * PositionGetDouble(POSITION_VOLUME);
     }
   return tot;
  }

// Weekend-flat window: true on FRIDAY within InpWkndFlatMinBefore of this symbol's last Friday session
// close. Per-symbol (SymbolInfoSessionTrade), so US and JP each flatten at their own close. If the
// session can't be read we return false (don't force-close at a guessed time).
bool NearWeekendClose(const string sym)
  {
   if(!InpWeekendFlat) return false;
   MqlDateTime now; TimeToStruct(TimeCurrent(), now);
   if(now.day_of_week != 5) return false;                 // 0=Sun .. 5=Fri .. 6=Sat
   datetime a, b; int lastTo = -1;
   for(int s = 0; s < 8; s++)
     { if(!SymbolInfoSessionTrade(sym, FRIDAY, (uint)s, a, b)) break; lastTo = (int)b; }
   if(lastTo <= 0) return false;
   int secNow = now.hour*3600 + now.min*60 + now.sec;
   return secNow >= lastTo - InpWkndFlatMinBefore*60;
  }

// Daily session-close window: true within InpIntradayFlatMinBefore of THIS symbol's session close on the
// CURRENT weekday (any day, unlike NearWeekendClose which is Friday-only). Per-symbol via SymbolInfoSessionTrade
// so US and JP flatten at their own close. False if the session can't be read (don't close at a guessed time).
bool NearSessionCloseToday(const string sym)
  {
   MqlDateTime now; TimeToStruct(TimeCurrent(), now);
   datetime a, b; int lastTo = -1;
   ENUM_DAY_OF_WEEK dow = (ENUM_DAY_OF_WEEK)now.day_of_week;
   for(int s = 0; s < 8; s++)
     { if(!SymbolInfoSessionTrade(sym, dow, (uint)s, a, b)) break; lastTo = (int)b; }
   if(lastTo <= 0) return false;
   int secNow = now.hour*3600 + now.min*60 + now.sec;
   return secNow >= lastTo - InpIntradayFlatMinBefore*60;
  }

// Per-position risk-to-initial-stop in account ccy (one gStates entry) — the term DirRiskCcy sums.
double PosRiskCcy(int i)
  {
   if(!PositionSelectByTicket(gStates[i].ticket)) return 0.0;
   string s = PositionGetString(POSITION_SYMBOL);
   double tv = SymbolInfoDouble(s, SYMBOL_TRADE_TICK_VALUE);
   double tz = SymbolInfoDouble(s, SYMBOL_TRADE_TICK_SIZE);
   if(tz <= 0) return 0.0;
   return (gStates[i].R / tz) * tv * PositionGetDouble(POSITION_VOLUME);
  }

// EOD OVERNIGHT one-sided cap (InpEodDirTrim). N min before the US close, enforce DirRiskCcy(dir) <= the
// InpDirRiskCapPct budget for the overnight carry by CLOSING same-side positions — UN-ARMED first (they hold
// the full gap-new-loss; armed/trailing winners are left to run), then by lowest profit. Once per day. The
// entry cap already keeps this intraday, but is not retroactive (positions opened under an older/higher cap
// would carry overnight above the new cap); this re-enforces it at the moment that matters.
void EodDirTrim()
  {
   if(!InpEodDirTrim || InpDirRiskCapPct <= 0) return;
   // trigger only inside a US symbol's session-close window (US names share one close); once/day
   bool nearUsClose = false;
   for(int i = ArraySize(gStates)-1; i >= 0; i--)
     {
      if(!PositionSelectByTicket(gStates[i].ticket)) continue;
      string s = PositionGetString(POSITION_SYMBOL);
      if((StringFind(s, ".NAS") >= 0 || StringFind(s, ".NYSE") >= 0) && NearSessionCloseToday(s)) { nearUsClose = true; break; }
     }
   if(!nearUsClose) return;
   MqlDateTime nd; TimeToStruct(TimeCurrent(), nd);
   int today = nd.year*10000 + nd.mon*100 + nd.day;
   if(gEodTrimDay == today) return;                       // already enforced today

   double equity = AccountInfoDouble(ACCOUNT_EQUITY);
   double cap    = equity * (InpDirRiskCapPct/100.0);
   for(int dir = -1; dir <= 1; dir += 2)                  // -1 short, +1 long
     {
      double cur = DirRiskCcy(dir);
      if(cur <= cap) continue;
      // rank this side's positions by close-priority: UN-ARMED first, then lowest profitR
      int    idx[];  double score[];  int m = 0;
      for(int i = ArraySize(gStates)-1; i >= 0; i--)
        {
         if(gStates[i].dir != dir) continue;
         if(!PositionSelectByTicket(gStates[i].ticket)) continue;
         string s = PositionGetString(POSITION_SYMBOL);
         double px = (dir>0) ? SymbolInfoDouble(s, SYMBOL_BID) : SymbolInfoDouble(s, SYMBOL_ASK);
         double pr = (gStates[i].R>0) ? ((dir>0) ? (px-gStates[i].entry) : (gStates[i].entry-px))/gStates[i].R : 0.0;
         ArrayResize(idx, m+1); ArrayResize(score, m+1);
         idx[m] = i; score[m] = (gStates[i].armed ? 1000.0 : 0.0) + pr;   // armed ranked last; lowest profit first
         m++;
        }
      // simple selection sort by score ascending, closing until back under cap
      for(int a = 0; a < m && cur > cap; a++)
        {
         int best = a;
         for(int b = a+1; b < m; b++) if(score[b] < score[best]) best = b;
         int ti = idx[best]; double ts = score[best];
         idx[best]=idx[a]; score[best]=score[a]; idx[a]=ti; score[a]=ts;
         double contrib = PosRiskCcy(idx[a]);
         ulong  tk = gStates[idx[a]].ticket;
         if(trade.PositionClose(tk))
           { cur -= contrib;
             if(InpVerbose) PrintFormat("EOD-DIRTRIM close ticket=%I64u (%s side risk %.0f -> %.0f, cap %.0f)",
                                        tk, (dir>0?"LONG":"SHORT"), cur+contrib, cur, cap); }
        }
     }
   // mark done only once both sides are within cap, so a rejected close retries on the next poll in-window
   if(DirRiskCcy(1) <= cap && DirRiskCcy(-1) <= cap) gEodTrimDay = today;
  }

//+------------------------------------------------------------------+
//| Risk-based position sizing                                       |
//+------------------------------------------------------------------+
double LotsForRisk(const string sym, double stopDist, double price, int dir)
  {
   double equity   = AccountInfoDouble(ACCOUNT_EQUITY);
   double riskMoney= equity * (InpRiskPct/100.0);
   double tickVal  = SymbolInfoDouble(sym, SYMBOL_TRADE_TICK_VALUE);
   double tickSize = SymbolInfoDouble(sym, SYMBOL_TRADE_TICK_SIZE);
   if(tickVal<=0 || tickSize<=0) return 0.0;
   double lossPerLot = (stopDist / tickSize) * tickVal;   // account-currency loss per 1.0 lot at the stop
   if(lossPerLot<=0) return 0.0;
   double lots = riskMoney / lossPerLot;
   // NOTIONAL CAP — the real governor for stock CFDs. A tight structural stop makes pure 0.5%-risk
   // sizing demand a notional far above the account; cap each position at InpMaxNotionalPct of equity
   // (so on tight-stop names the realised risk is simply < the 0.5% target, which is conservative).
   // Convert to ACCOUNT currency. `price` is in the symbol's QUOTE currency, so for a JPY/HKD-quoted
   // stock (price in the hundreds/thousands) contract*price wildly overstated the notional and throttled
   // the size to a handful of units (e.g. Tokyo names capped at ~24-52). tickVal/tickSize is the
   // account-currency value of a 1.0 price move per lot (= contract x quote->account FX), so
   // price*tickVal/tickSize is the true notional per lot in account currency.
   double lotsByRisk = lots;                 // pre-cap, for the sizing log
   double notionalPerLot = price * tickVal / tickSize;
   // Region-aware notional cap: US (.NAS/.NYSE) uses the raised InpMaxNotionalPctUS so the cheap-commission
   // US book can be risk-sized; everything else (EU/UK/JP/HK) keeps the conservative InpMaxNotionalPct.
   double notCapPct = (StringFind(sym, ".NAS") >= 0 || StringFind(sym, ".NYSE") >= 0)
                      ? InpMaxNotionalPctUS : InpMaxNotionalPct;
   double maxLotsByNotional = -1.0;
   if(notionalPerLot > 0)
     {
      maxLotsByNotional = (equity * (notCapPct/100.0)) / notionalPerLot;
      lots = MathMin(lots, maxLotsByNotional);
     }
   // PORTFOLIO caps (shrink-to-fit) — never let TOTAL open notional/risk across all EA positions exceed
   // the book budget. Per-position caps miss leverage stacking (several ~100%-notional names at once).
   if(InpMaxBookNotionalPct > 0 && notionalPerLot > 0)
     {
      double freeNot = equity*(InpMaxBookNotionalPct/100.0) - BookNotionalCcy();
      lots = MathMin(lots, (freeNot > 0 ? freeNot/notionalPerLot : 0.0));
     }
   if(InpMaxBookRiskPct > 0 && lossPerLot > 0)
     {
      double freeRisk = equity*(InpMaxBookRiskPct/100.0) - BookRiskCcy();
      lots = MathMin(lots, (freeRisk > 0 ? freeRisk/lossPerLot : 0.0));
     }
   // CORRELATION caps (shrink-to-fit) — throttle concurrent risk per DIRECTION and per SECTOR+direction so
   // a correlated cluster can't stack the book's one-side risk (the 2026-11-02 ma_pull financials run). A
   // new entry is sized DOWN to the remaining budget rather than rejected (the concurrency sim showed a
   // first-come count cap bled ~50% of edge; sizing-to-fit keeps the edge-per-dollar). Book-wide: every
   // open .EQ position in this direction/sector counts. Uses INITIAL R (gStates.R), same basis as the book
   // caps above. _sec is reused by the sub-vmin fit check below.
   string _sec = SymbolSector(sym);
   double lotsPreCorr = lots;
   if(InpDirRiskCapPct > 0 && lossPerLot > 0)
     {
      double freeDir = equity*(InpDirRiskCapPct/100.0) - DirRiskCcy(dir);
      lots = MathMin(lots, (freeDir > 0 ? freeDir/lossPerLot : 0.0));
     }
   if(InpSectorRiskCapPct > 0 && lossPerLot > 0)
     {
      double freeSec = equity*(InpSectorRiskCapPct/100.0) - SectorRiskCcy(_sec, dir);
      lots = MathMin(lots, (freeSec > 0 ? freeSec/lossPerLot : 0.0));
     }
   if(InpVerbose && lots < lotsPreCorr - 1e-9)
      PrintFormat("  corr-cap %s/%s %s: dirRisk=%.0f/%.0f secRisk=%.0f/%.0f  lots %.2f->%.2f",
                  sym, _sec, (dir>0?"LONG":"SHORT"), DirRiskCcy(dir), equity*(InpDirRiskCapPct/100.0),
                  SectorRiskCcy(_sec,dir), equity*(InpSectorRiskCapPct/100.0), lotsPreCorr, lots);
   // clamp to symbol volume constraints + the absolute backstop
   double vmin = SymbolInfoDouble(sym, SYMBOL_VOLUME_MIN);
   double brokerMax = SymbolInfoDouble(sym, SYMBOL_VOLUME_MAX);
   double vmax = MathMin(brokerMax, InpMaxLot);
   double vstep= SymbolInfoDouble(sym, SYMBOL_VOLUME_STEP);
   if(vstep>0) lots = MathFloor(lots/vstep)*vstep;
   // If the portfolio budget squeezed size below the min lot, DON'T open (vs forcing vmin up, which would
   // breach the cap). A sub-vmin size from a tight-stop risk target still opens at vmin IF it fits the book.
   if(lots < vmin)
     {
      bool fits = (InpMaxBookNotionalPct <= 0 || BookNotionalCcy() + vmin*notionalPerLot <= equity*(InpMaxBookNotionalPct/100.0))
               && (InpMaxBookRiskPct     <= 0 || BookRiskCcy()     + vmin*lossPerLot     <= equity*(InpMaxBookRiskPct/100.0))
               && (InpDirRiskCapPct      <= 0 || DirRiskCcy(dir)    + vmin*lossPerLot     <= equity*(InpDirRiskCapPct/100.0))
               && (InpSectorRiskCapPct   <= 0 || SectorRiskCcy(_sec,dir)+vmin*lossPerLot  <= equity*(InpSectorRiskCapPct/100.0));
      if(!fits)
        { if(InpVerbose) PrintFormat("skip %s — cap full (bookNot=%.0f bookRisk=%.0f dirRisk[%s]=%.0f secRisk[%s]=%.0f)",
             sym, BookNotionalCcy(), BookRiskCcy(), (dir>0?"L":"S"), DirRiskCcy(dir), _sec, SectorRiskCcy(_sec,dir)); return 0.0; }
      lots = vmin;
     }
   lots = MathMin(vmax, lots);
   // SPEC-SANITY guard (US) — a flaky/zero SYMBOL_TRADE_TICK_VALUE (seen after a weekend reconnect on IC
   // Markets US CFDs) blows up the risk/notional math and collapses the size to a junk fraction (0.1-12u)
   // while legit sizing is hundreds/1000s. Validate the FINAL size with ONLY reliable inputs — live price
   // + contract size (profit ccy == account ccy for US names) — never tickVal. Even a wide-stop or
   // vmax-capped legit position is several % of equity, so a true notional below the guard means the tick
   // data is garbage: SKIP rather than open an unmanageable micro-position that just clutters the book.
   bool _isUS = (StringFind(sym, ".NAS") >= 0 || StringFind(sym, ".NYSE") >= 0);
   if(_isUS && InpMinNotionalFracPct > 0 && lots > 0)
     {
      double contractSz = SymbolInfoDouble(sym, SYMBOL_TRADE_CONTRACT_SIZE);
      if(contractSz <= 0) contractSz = 1.0;
      double trueNotional = lots * price * contractSz;               // account ccy (USD) for US names
      if(trueNotional < equity * (InpMinNotionalFracPct/100.0))
        {
         PrintFormat("skip %s — spec-sanity: notional %.0f < %.1f%% equity (%.0f); bad tick data "
                     "(tickVal=%.6f tickSize=%.6f) — NOT opening a junk %.2f-lot fill",
                     sym, trueNotional, InpMinNotionalFracPct, equity*(InpMinNotionalFracPct/100.0),
                     tickVal, tickSize, lots);
         return 0.0;
        }
     }
   // Sizing breakdown so it's visible WHICH cap binds (risk target vs the region notional cap vs the
   // broker's own max volume per order). A size far below the risk target with lots==brokerMax means
   // the broker caps that symbol (e.g. many EU/UK stock CFDs max out at 1000 units) — not an EA bug.
   if(InpVerbose)
      PrintFormat("SIZE %-10s px=%.4f risk=%.0f/%.4f=%.0f  notCap=%.0f  brokerMax=%.0f  -> %.2f%s",
                  sym, price, riskMoney, lossPerLot, lotsByRisk, maxLotsByNotional, brokerMax, lots,
                  (lots >= brokerMax && lotsByRisk > brokerMax) ? "  [BROKER-CAPPED]" : "");
   return lots;
  }

//+------------------------------------------------------------------+
//| Helpers: account / positions                                    |
//+------------------------------------------------------------------+
bool IsTradeableAccount()
  {
   bool isDemo = (AccountInfoInteger(ACCOUNT_TRADE_MODE)==ACCOUNT_TRADE_MODE_DEMO);
   return isDemo || InpAllowLive;                 // live only if explicitly allowed
  }
int OpenCountForSymbol(const string sym)
  {
   int c=0;
   for(int i=PositionsTotal()-1;i>=0;i--)
      if(pos.SelectByIndex(i) && pos.Symbol()==sym && pos.Magic()==InpMagic) c++;
   return c;
  }
ulong FindPositionByComment(const string sym, const string id)
  {
   for(int i=PositionsTotal()-1;i>=0;i--)
      if(pos.SelectByIndex(i) && pos.Symbol()==sym && pos.Magic()==InpMagic && pos.Comment()==id)
         return pos.Ticket();
   return 0;
  }
bool InState(ulong tk)
  {
   for(int i=ArraySize(gStates)-1;i>=0;i--) if(gStates[i].ticket==tk) return true;
   return false;
  }
int PendingCountForSymbol(const string sym)
  {
   int c=0;
   for(int i=OrdersTotal()-1;i>=0;i--)
     {
      ulong tk=OrderGetTicket(i);
      if(tk==0) continue;
      if(OrderGetString(ORDER_SYMBOL)==sym && OrderGetInteger(ORDER_MAGIC)==InpMagic) c++;
     }
   return c;
  }
bool InCloseOnlyCooldown(const string sym)
  {
   for(int i=0;i<ArraySize(gCoSym);i++) if(gCoSym[i]==sym) return (TimeCurrent() < gCoUntil[i]);
   return false;
  }
void SetCloseOnlyCooldown(const string sym)
  {
   for(int i=0;i<ArraySize(gCoSym);i++)
      if(gCoSym[i]==sym) { gCoUntil[i]=TimeCurrent()+InpCloseOnlyRetryMin*60; return; }
   int n=ArraySize(gCoSym); ArrayResize(gCoSym,n+1); ArrayResize(gCoUntil,n+1);
   gCoSym[n]=sym; gCoUntil[n]=TimeCurrent()+InpCloseOnlyRetryMin*60;
  }

void HandleOrderFail(const string id, const string sym, const string dirS)
  {
   int rc=(int)trade.ResultRetcode();
   PrintFormat("ORDER FAIL %s %s: %d %s", sym, dirS, rc, trade.ResultRetcodeDescription());
   // CLOSE_ONLY (rc 10044) is TRANSIENT — the symbol only allows closing right now (out-of-session /
   // pre-open / post-close). Do NOT mark acted: keep the signal so it RETRIES and fills on reopen while
   // still within max_age. Back off per symbol so we don't re-send every poll.
   if(rc==TRADE_RETCODE_CLOSE_ONLY)
     { SetCloseOnlyCooldown(sym); PrintFormat("  -> %s close-only now (rc %d); backing off %dm, will retry while fresh", sym, rc, InpCloseOnlyRetryMin); return; }
   // STRUCTURAL rejects that won't clear for THIS signal's direction -> mark acted, stop hammering.
   if(rc==TRADE_RETCODE_LONG_ONLY || rc==TRADE_RETCODE_SHORT_ONLY || rc==TRADE_RETCODE_TRADE_DISABLED)
     { MarkActed(id); PrintFormat("  -> %s %s not openable (rc %d); skipping this signal", sym, dirS, rc); }
  }
// Adopt any open EA position not yet tracked (e.g. a LIMIT entry that just filled) so the trailing
// runner manages it. Reconstructs R from the position's SL and logs it to the ledger via its comment.
void AdoptNewPositions()
  {
   for(int i=PositionsTotal()-1;i>=0;i--)
     {
      if(!pos.SelectByIndex(i) || pos.Magic()!=InpMagic) continue;
      ulong tk=pos.Ticket();
      if(InState(tk)) continue;
      int dir=(pos.PositionType()==POSITION_TYPE_BUY)?1:-1;
      double entry=pos.PriceOpen(); double sl=pos.StopLoss();
      double R=(sl>0)?MathAbs(entry-sl):0.0;
      AddState(tk, entry, sl, R, dir, TimeCurrent()+(datetime)(10*24*3600));
      LogOpen(tk, pos.Comment(), pos.Symbol(), dir, entry, sl, pos.Volume());
      if(InpVerbose) PrintFormat("adopted %s pos %I64u @ %.4f SL %.4f (limit fill / external)", pos.Symbol(), tk, entry, sl);
     }
  }

void AddState(ulong tk, double entry, double initStop, double R, int dir, datetime expiry)
  {
   int n=ArraySize(gStates); ArrayResize(gStates, n+1);
   gStates[n].ticket=tk; gStates[n].entry=entry; gStates[n].initStop=initStop;
   gStates[n].R=R; gStates[n].dir=dir; gStates[n].armed=false;
   gStates[n].best=entry; gStates[n].expiry=expiry;
   gStates[n].trustedPx=0.0; gStates[n].suspectN=0;     // spike-guard seeds on the first managed tick
   gStates[n].flatDay=0;                                // intraday-flat once/day guard (not yet trimmed)
  }
void Remove(int i){ int n=ArraySize(gStates); if(i<0||i>=n)return; gStates[i]=gStates[n-1]; ArrayResize(gStates,n-1); }

void RebuildStates()
  {
   ArrayResize(gStates,0);
   for(int i=PositionsTotal()-1;i>=0;i--)
     {
      if(!pos.SelectByIndex(i) || pos.Magic()!=InpMagic) continue;
      int dir = (pos.PositionType()==POSITION_TYPE_BUY)?1:-1;
      double entry = pos.PriceOpen();
      double initStop = pos.StopLoss();
      double R = (initStop>0)? MathAbs(entry-initStop) : 0.0;   // best-effort after restart
      // horizon unknown after restart → default a generous 10 trading days
      AddState(pos.Ticket(), entry, initStop, R, dir, TimeCurrent()+(datetime)(10*24*3600));
     }
  }

//+------------------------------------------------------------------+
//| Dedup (session memory + file so a restart doesn't re-enter)     |
//+------------------------------------------------------------------+
bool AlreadyActed(const string id)
  {
   for(int i=ArraySize(gActed)-1;i>=0;i--) if(gActed[i]==id) return true;
   return false;
  }
void MarkActed(const string id)
  {
   int n=ArraySize(gActed); ArrayResize(gActed,n+1); gActed[n]=id;
   int h=FileOpen(gActedFile, FILE_READ|FILE_WRITE|FILE_TXT|FILE_ANSI);
   if(h!=INVALID_HANDLE){ FileSeek(h,0,SEEK_END); FileWriteString(h, id+"\n"); FileClose(h); }
  }
void LoadActed()
  {
   int h=FileOpen(gActedFile, FILE_READ|FILE_TXT|FILE_ANSI);
   if(h==INVALID_HANDLE) return;
   while(!FileIsEnding(h)){ string s=FileReadString(h); if(StringLen(s)>0){ int n=ArraySize(gActed); ArrayResize(gActed,n+1); gActed[n]=s; } }
   FileClose(h);
  }

//+------------------------------------------------------------------+
//| HTTP GET via WebRequest                                          |
//+------------------------------------------------------------------+
bool HttpGet(const string url, string &out)
  {
   char post[]; char result[]; string headers; string rhead;
   ResetLastError();
   int code = WebRequest("GET", url, "", 5000, post, result, rhead);
   if(code==-1)
     { PrintFormat("WebRequest failed (%d). Allow the URL in Tools>Options>Expert Advisors.", GetLastError()); return false; }
   if(code!=200){ if(InpVerbose) PrintFormat("feed HTTP %d", code); return false; }
   out = CharArrayToString(result, 0, WHOLE_ARRAY, CP_UTF8);
   return StringLen(out)>0;
  }

// Read the whole signal file from MQL5/Files (bridge mode). The equity_bridge.py process writes it
// atomically, so a partial read is unlikely; a failed/empty read just skips this cycle.
bool ReadLocalBody(const string fname, string &out)
  {
   int h = FileOpen(fname, FILE_READ|FILE_TXT|FILE_ANSI|FILE_SHARE_READ|FILE_SHARE_WRITE);
   if(h==INVALID_HANDLE)
     { if(InpVerbose) PrintFormat("local feed %s not found yet (err %d)", fname, GetLastError()); return false; }
   out = "";
   while(!FileIsEnding(h))
      out += FileReadString(h);
   FileClose(h);
   return StringLen(out) > 0;
  }

//+------------------------------------------------------------------+
//| Minimal JSON helpers for our FLAT signal schema                 |
//|  (not a general JSON parser — tailored to equity-signals.json)  |
//+------------------------------------------------------------------+
int TfMinutes(const string tf){ if(tf=="m15") return 15; if(tf=="h1") return 60; if(tf=="m5") return 5; if(tf=="4h") return 240; return 60; }

bool JTopBool(const string body, const string key)
  {
   string v; if(!RawValue(body, key, v)) return false;
   return (StringFind(v,"true")>=0);
  }
string JGetStr(const string obj, const string key)
  {
   string v; if(!RawValue(obj, key, v)) return "";
   int a=StringFind(v,"\""); if(a<0) return "";
   int b=StringFind(v,"\"",a+1); if(b<0) return "";
   return StringSubstr(v, a+1, b-a-1);
  }
double JGetNum(const string obj, const string key)
  {
   string v; if(!RawValue(obj, key, v)) return 0.0;
   return StringToDouble(v);
  }
bool JGetBool(const string obj, const string key)
  {
   string v; if(!RawValue(obj, key, v)) return false;
   return (StringFind(v,"true")>=0);
  }
// returns the raw text right after "key": up to the next comma/brace
bool RawValue(const string s, const string key, string &out)
  {
   int k=StringFind(s, "\""+key+"\"");
   if(k<0) return false;
   int c=StringFind(s, ":", k); if(c<0) return false;
   int end=c+1; int depth=0; bool inStr=false;
   for(int i=c+1;i<StringLen(s);i++)
     {
      ushort ch=StringGetCharacter(s,i);
      if(ch=='"' ) inStr=!inStr;
      if(inStr){ end=i+1; continue; }
      if(ch=='{'||ch=='[') depth++;
      if(ch=='}'||ch==']'){ if(depth==0){ end=i; break; } depth--; }
      if(ch==',' && depth==0){ end=i; break; }
      end=i+1;
     }
   out=StringSubstr(s, c+1, end-(c+1));
   return true;
  }
// pull the array text for "key":[ ... ]
bool ExtractArray(const string s, const string key, string &out)
  {
   int k=StringFind(s, "\""+key+"\""); if(k<0) return false;
   int a=StringFind(s, "[", k); if(a<0) return false;
   int depth=0; bool inStr=false;
   for(int i=a;i<StringLen(s);i++)
     {
      ushort ch=StringGetCharacter(s,i);
      if(ch=='"') inStr=!inStr;
      if(inStr) continue;
      if(ch=='[') depth++;
      if(ch==']'){ depth--; if(depth==0){ out=StringSubstr(s, a, i-a+1); return true; } }
     }
   return false;
  }
// split a JSON array string into its top-level { } object substrings
int SplitObjects(const string arr, string &objs[])
  {
   ArrayResize(objs,0);
   int depth=0, start=-1; bool inStr=false;
   for(int i=0;i<StringLen(arr);i++)
     {
      ushort ch=StringGetCharacter(arr,i);
      if(ch=='"') inStr=!inStr;
      if(inStr) continue;
      if(ch=='{'){ if(depth==0) start=i; depth++; }
      else if(ch=='}'){ depth--; if(depth==0 && start>=0){ int n=ArraySize(objs); ArrayResize(objs,n+1); objs[n]=StringSubstr(arr,start,i-start+1); start=-1; } }
     }
   return ArraySize(objs);
  }
//+------------------------------------------------------------------+
