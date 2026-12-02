// ============================================================================
// VikingSwingBridge — ISOLATED demo swing executor
// ----------------------------------------------------------------------------
// Trades ONLY swing-signals.json (the separate swing feed), independently of the
// intraday VikingInvestSignalBridge. Runs the two validated swing edges
// (S5+RSI, H&S+macro) as MARKET orders with swing-appropriate execution:
//   - market entry at the current price when a fresh signal arrives (NOT a
//     pullback limit — swing entries are momentum-confirmation, enter now)
//   - structural stop from the feed; target = entry ± rr*R computed at fill
//   - own risk budget, own OrderLabel, own seen-ids file -> cannot disturb the
//     intraday bot's positions or dedup state
//
// SAFETY: this is written to mirror the proven idioms in VikingInvestSignalBridge
// (JSON parse, ComputeVolume, ExecuteMarketOrder, naked-position guard, dedup).
// It has NOT been compiled in the authoring environment — build + run it on a
// DEMO account only, verify the first few fills against the feed, before trusting
// it. It never touches real capital unless deliberately attached to a live acct.
// ============================================================================
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net.Http;
using System.Threading.Tasks;
using cAlgo.API;
using cAlgo.API.Internals;
// cAlgo.API ships its own File / HttpMethod types that collide with the BCL ones.
// Alias the BCL versions (same pattern as VikingInvestSignalBridge) to disambiguate.
using IOFile = System.IO.File;
using HttpMethod = System.Net.Http.HttpMethod;

namespace cAlgo.Robots
{
    [Robot(AccessRights = AccessRights.FullAccess, AddIndicators = false)]
    public class VikingSwingBridge : Robot
    {
        // 2026-12-02 — default moved from jsdelivr to raw.githubusercontent. jsdelivr IGNORES the
        // query string on /gh/ paths, so CacheBust()'s ?t= was a no-op against its edge cache: when
        // its purge got rate-limited the cBot read a feed frozen for ~1.5h (heartbeat green, zero
        // placements) and a restart couldn't clear it (staleness is server-side). raw.githubusercontent
        // is commit-invalidated (short, self-refreshing cache, no purge dependency), so the feed stays
        // current. Overridable per-instance via this parameter.
        [Parameter("Swing signals URL", DefaultValue = "https://raw.githubusercontent.com/ModernViking1/vikinginvest-prices/main/swing-signals.json", Group = "Feed")]
        public string SignalsUrl { get; set; }

        [Parameter("Poll seconds", DefaultValue = 180, MinValue = 15, MaxValue = 600, Group = "Feed")]
        public int PollSeconds { get; set; }

        [Parameter("Risk % per trade", DefaultValue = 1.0, MinValue = 0.1, MaxValue = 5.0, Group = "Risk")]
        public double RiskPct { get; set; }

        // 2026-09-17 — daily-loss circuit breaker (mirrors the intraday bot). Once the day's
        // realized loss crosses this % of start-of-day equity, NEW swing entries are blocked
        // until 00:00 UTC; open positions keep running on their own stops. Caps the damage on a
        // whipsaw day whatever the cause. Applies on demo too (no live gate). 0 disables it.
        [Parameter("Daily loss limit (% of equity)", DefaultValue = 3.0, MinValue = 0.0, MaxValue = 15.0, Group = "Risk")]
        public double DailyLossPctLimit { get; set; }

        [Parameter("Max concurrent swing positions", DefaultValue = 20, MinValue = 1, MaxValue = 50, Group = "Risk")]
        public int MaxConcurrent { get; set; }

        [Parameter("Min stop (pips)", DefaultValue = 5.0, MinValue = 0.0, Group = "Risk")]
        public double MinStopPips { get; set; }

        // 2026-09-21 — HARD position-size cap. cam_rev's tight Camarilla stops make %-risk sizing
        // demand very large positions that hit the broker max (e.g. 50 lots on EURNZD). A single
        // max-size resting LIMIT then consumes the account's margin, so the next fade limits
        // (DJ30, NZDUSD, XAGUSD…) are rejected for insufficient funds — leaving only one pending
        // order. Cap every order to this many lots (0 = off) so many fade limits can rest at once.
        // Set it small relative to the account; also lower "Risk % per trade" for the same effect.
        [Parameter("Max position size (lots), 0=off", DefaultValue = 0.0, MinValue = 0.0, Group = "Risk")]
        public double MaxLots { get; set; }

        // 2026-09-25 — cam_rev 24h TIME-EXIT. The 3yr backtest (cam_exit_corr_backtest.py) holds a
        // fade 24h and excludes unresolved trades; live holds indefinitely until stop/TP, so a loser
        // can ride for days (the multi-day drawdown positions we saw). Force-close any cam_rev
        // position still open this many hours after entry — EV-neutral on the backtest (+11,811R vs
        // +11,833R hold; only ~7% linger past 24h) but it aligns live to the backtest and kills the
        // long drawdown-riders. Applies to cam_rev ONLY; other strategies hold to their own logic.
        // 0 = off. Default 24h = 96 m15 bars (CAM_HOLD).
        [Parameter("cam_rev max hold (hours), 0=off", DefaultValue = 24.0, MinValue = 0.0, Group = "Risk")]
        public double CamMaxHoldHours { get; set; }

        // 2026-09-10 — MAX SIGNAL AGE (direct staleness cap). The drift / stop-invalidation guards
        // only catch the CONSEQUENCES of a late fill; a signal can still be hours stale yet sit near
        // ref_entry with its stop intact and slip through (observed: a 5h-late fma_gold fill). Swing
        // triggers are H1/m15 bars, so with the external pinger live a fill should land within
        // minutes; anything hours old means the pinger/cron lagged and the market has moved on — a
        // late fill then just chases (or wrongly reverses an open position, as the 5h fma long did).
        // Reject outright when the signal is older than this, mirroring the intraday bot's 60-min
        // cap. The feed's 12h ExpiryTs is the outer validity bound; this is the tighter freshness gate.
        [Parameter("Max signal age (minutes)", DefaultValue = 120, MinValue = 5, MaxValue = 1440, Group = "Risk")]
        public double MaxSignalAgeMin { get; set; }

        // 2026-09-09 — STALE-FILL guards. The feed emits market-entry signals with a 12h expiry
        // and runs on GitHub's laggy hourly cron, so a fill can land many hours after the trigger
        // at a price disconnected from the setup. Two live losses on one day exposed this:
        //   • USDCHF hs   — filled 9h late into a setup whose stop had ALREADY been breached.
        //   • USDCAD obfvg— filled 8h late 33 pips from ref_entry, inflating an 8.5-pip stop to 41.
        // Guard 1 (Max entry drift R): refuse a fill whose |entry-stop| exceeds (1+this)*|ref-stop|,
        // i.e. cap how much a drifted market fill may inflate the intended risk. 0 disables.
        // Guard 2 (stop-invalidation) always on: refuse if price already traded through the stop
        // between the trigger bar and now. Backtest (guard_backtest/tol_backtest): both are no-ops
        // at prompt fills and hold swing expectancy positive under the fill-lag that caused these.
        [Parameter("Max entry drift (R)", DefaultValue = 0.5, MinValue = 0.0, Group = "Risk")]
        public double MaxEntryDriftR { get; set; }

        // 2026-08-07 — 1R trailing stop. Backtest (trail_partial_research.py): once a trade is
        // +1R in profit, trail the stop 1R behind the best price. Big win on indices
        // (-0.137R -> -0.048R) + comm + minors; neutral on majors, marginally negative on crypto,
        // so those two classes are left unmanaged (ShouldTrail). First trail lands at break-even,
        // then ratchets — so a deep-profit reversal banks a gain instead of a full stop-out.
        [Parameter("1R trailing stop", DefaultValue = true, Group = "Risk")]
        public bool TrailingStop { get; set; }

        // 2026-08-20 — naked-position sweep. The placement guard only checks for a missing stop
        // at open; a position can still end up stopless later (bot restart losing in-memory
        // state, a manual SL removal, or a legacy orphan). This periodic sweep re-applies a
        // protective stop to any of OUR positions that has none — restoring the original 1R when
        // known, else a % fallback — and flattens one already beyond that stop.
        [Parameter("Protect naked positions", DefaultValue = true, Group = "Risk")]
        public bool ProtectNakedPositions { get; set; }

        [Parameter("Naked-stop fallback %", DefaultValue = 1.5, MinValue = 0.1, Group = "Risk")]
        public double NakedStopPct { get; set; }

        [Parameter("Order label", DefaultValue = "VikingSwing", Group = "Execution")]
        public string OrderLabel { get; set; }

        // ---- execution auto-publish (optional; local JSONL always written) ----
        [Parameter("Auto-publish executions to repo", DefaultValue = false, Group = "Publish")]
        public bool AutoPublishToRepo { get; set; }

        [Parameter("GitHub PAT (contents:write)", DefaultValue = "", Group = "Publish")]
        public string GhPersonalAccessToken { get; set; }

        [Parameter("GitHub repo owner", DefaultValue = "ModernViking1", Group = "Publish")]
        public string GhRepoOwner { get; set; }

        [Parameter("GitHub repo name", DefaultValue = "vikinginvest-prices", Group = "Publish")]
        public string GhRepoName { get; set; }

        private static HttpClient _http = new HttpClient { Timeout = TimeSpan.FromSeconds(10) };
        // ── Auto-reconnect ────────────────────────────────────────────────────────────────────────
        // A long-lived HttpClient poisons its connection pool after a network blip (the socket/DNS goes
        // zombie): every request then times out until the PROCESS restarts — which is exactly the
        // "poll thread dead (zombie/disconnect)" the watchdog has been catching. Track HTTP health and
        // rebuild the client after a few failures in a row, plus periodically, so the bot self-heals
        // without a manual restart. OnTimer keeps running throughout; only the client is swapped.
        private int _httpFails = 0;
        private DateTime _httpBorn = DateTime.UtcNow;
        private void HttpOk() { _httpFails = 0; }
        private void HttpFail() { if (++_httpFails >= 3) RebuildHttp("3 consecutive HTTP failures"); }
        private void RebuildHttp(string why)
        {
            try { _http.Dispose(); } catch { }
            _http = new HttpClient { Timeout = TimeSpan.FromSeconds(10) };
            _httpFails = 0; _httpBorn = DateTime.UtcNow;
            try { Print($"🔄 [VikingSwing] HTTP client rebuilt (auto-reconnect) — {why}"); } catch { }
        }
        private DateTime _lastBeat = DateTime.MinValue;   // last liveness heartbeat dispatch
        private readonly HashSet<long> _timeExitIds = new HashSet<long>();  // cam_rev positions closed by the 24h time-exit (tag the close reason)
        private readonly HashSet<string> _seenIds = new HashSet<string>();
        // In-flight guard: a signal id is CLAIMED here at the very top of Consider (right after the
        // triggered/dir checks), and removed when it becomes _seenIds or on a transient retry.
        // _seenIds is only stamped AFTER the order returns, and PollAsync's _busy flag clears once
        // the Consider loop is scheduled (not after it runs) — so two closely-spaced Consider passes
        // for the same id could both clear the top check and double-place (observed: gbreak :t1
        // twice, 32ms apart). The claim used to live just before ExecuteMarketOrder, far below the
        // dedup work, leaving that window open; claiming at the top (check + Add adjacent) closes it.
        private readonly HashSet<string> _inFlight = new HashSet<string>();
        // Signal ids we placed as resting LIMIT orders (fade entries), awaiting fill. OnPositionOpened
        // consumes an id from here to write the 'placed' exec + bookkeeping when the limit fills; a
        // market fill's id is never in this set, so the inline market path is never double-written.
        private readonly HashSet<string> _pendingLimitIds = new HashSet<string>();
        // Positions.Closed can fire more than once for the same position — dedup so a close is
        // logged (and its R added to the daily-loss tally) exactly once.
        private readonly HashSet<long> _closedIds = new HashSet<long>();
        // 'placed' must be written exactly once per position, whichever path sees the open first —
        // the inline market path OR OnPositionOpened. This also recovers a limit that filled AFTER a
        // restart (its id is gone from _pendingLimitIds), which otherwise never logged/alerted 'placed'.
        private readonly HashSet<long> _placedWritten = new HashSet<long>();
        // Serialise appends to the local exec log; an external reader (ingest/publish) can hold a
        // transient lock, so writes are also retried under this lock.
        private readonly object _execFileLock = new object();
        private readonly Dictionary<long, string> _positionIdToSignalId = new Dictionary<long, string>();
        // Trailing-stop state (per open position): original risk unit R, the pair (for scope),
        // and the best favourable price seen so far.
        private readonly Dictionary<long, double> _posR = new Dictionary<long, double>();
        private readonly Dictionary<long, string> _posPair = new Dictionary<long, string>();
        private readonly Dictionary<long, double> _posPeak = new Dictionary<long, double>();
        // Trailing is applied to indices, commodities and FX minors (where it helps). Crypto and
        // FX majors showed no benefit in the backtest, so they are excluded. Unknown pair (e.g. a
        // restart-orphaned position) defaults to trailing, since it is net-positive overall.
        private static readonly HashSet<string> _noTrailPairs = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
        {
            "btcusd","ethusd","solusd","xrpusd","suiusd","taousd","nearusd","adausd","dogeusd","ltcusd",  // crypto
            "eurusd","gbpusd","usdjpy","usdcad","usdchf","audusd","nzdusd"                                 // FX majors
        };
        private static bool ShouldTrail(string pair)
        {
            return string.IsNullOrEmpty(pair) || !_noTrailPairs.Contains(pair);
        }
        // Instruments this broker EXISTS but has trading DISABLED on (order sent -> broker
        // rejects with "Trading is disabled"). Confirmed from the journal on Raw Trading /
        // IC Markets: these alt-crypto pockets bounce every time. Skip them before order-send
        // so they don't spam rejects or pollute the demo forward-record; they resolve fine, so
        // the naive "symbol not found" path never catches them. Extend as more are confirmed.
        private static readonly HashSet<string> _brokerUnavailable = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
        {
            "taousd", "suiusd", "nearusd", "asterusd", "lighterusd"
        };
        private string _seenIdsPath;
        private string _executionsPath;
        private bool _busy;
        // Daily-loss circuit breaker state (persisted so a mid-day restart keeps the budget).
        private string _dailyLossPath;
        private string _todayKey = "";
        private double _todayRealizedR = 0;
        private double _todayStartEquity = 0;
        private bool   _dailyLimitHit = false;

        protected override void OnStart()
        {
            var dir = System.IO.Path.Combine(
                Environment.GetFolderPath(Environment.SpecialFolder.ApplicationData), "VikingSwing");
            try { System.IO.Directory.CreateDirectory(dir); } catch { }
            _seenIdsPath = System.IO.Path.Combine(dir, "swing_seen_ids.txt");
            _executionsPath = System.IO.Path.Combine(dir, "swing-executions.jsonl");
            _dailyLossPath = System.IO.Path.Combine(dir, "swing_daily_loss.txt");
            LoadSeenIds();
            LoadDailyLossState();
            Positions.Closed += OnPositionClosed;
            Positions.Opened += OnPositionOpened;   // captures LIMIT fills (market fills are recorded inline)
            try { RecoverTrailingOnStart(); } catch (Exception ex) { Print($"[VikingSwing] trailing-recovery error: {ex.Message}"); }
            Print($"[VikingSwing] started. acct={Account.Number} live={Account.IsLive} seen={_seenIds.Count} risk={RiskPct}% publish={AutoPublishToRepo}");
            if (Account.IsLive)
                Print("⚠️ [VikingSwing] LIVE account detected — this bot is intended for DEMO forward-testing.");
            Timer.Start(PollSeconds);
        }

        protected override void OnStop() { Positions.Closed -= OnPositionClosed; Positions.Opened -= OnPositionOpened; SaveSeenIds(); }

        // ───────────── Daily-loss circuit breaker (mirrors the intraday bot) ─────────────
        // Persists {today_key, today_R, start_equity, limit_hit} so a mid-day restart keeps the
        // budget. Resets at 00:00 UTC. Applies on demo and live alike; 0 disables it.
        private void LoadDailyLossState()
        {
            _todayKey = DateTime.UtcNow.ToString("yyyy-MM-dd");
            _todayStartEquity = Account.Equity;
            _todayRealizedR = 0;
            _dailyLimitHit = false;
            try
            {
                if (!IOFile.Exists(_dailyLossPath)) { SaveDailyLossState(); return; }
                var parts = IOFile.ReadAllText(_dailyLossPath).Split('|');
                if (parts.Length >= 4 && parts[0] == _todayKey)
                {
                    _todayRealizedR   = double.Parse(parts[1], System.Globalization.CultureInfo.InvariantCulture);
                    _todayStartEquity = double.Parse(parts[2], System.Globalization.CultureInfo.InvariantCulture);
                    _dailyLimitHit    = parts[3] == "1";
                }
            }
            catch (Exception ex) { Print($"⚠️ [VikingSwing] daily-loss load failed: {ex.Message}"); }
        }
        private void SaveDailyLossState()
        {
            try
            {
                IOFile.WriteAllText(_dailyLossPath,
                    $"{_todayKey}|{_todayRealizedR.ToString("R", System.Globalization.CultureInfo.InvariantCulture)}|" +
                    $"{_todayStartEquity.ToString("R", System.Globalization.CultureInfo.InvariantCulture)}|" +
                    $"{(_dailyLimitHit ? "1" : "0")}");
            }
            catch (Exception ex) { Print($"⚠️ [VikingSwing] daily-loss save failed: {ex.Message}"); }
        }
        private void RollDailyKeyIfNeeded()
        {
            var nowKey = DateTime.UtcNow.ToString("yyyy-MM-dd");
            if (nowKey == _todayKey) return;
            Print($"📅 [VikingSwing] UTC day rolled: closing {_todayKey} at {_todayRealizedR:+0.00;-0.00;0.00}R, starting {nowKey}");
            _todayKey = nowKey;
            _todayRealizedR = 0;
            _todayStartEquity = Account.Equity;
            _dailyLimitHit = false;
            SaveDailyLossState();
        }
        private void CheckDailyLimit()
        {
            if (DailyLossPctLimit <= 0 || _dailyLimitHit || _todayStartEquity <= 0) return;
            var lossR   = -_todayRealizedR;      // positive when in the red
            var lossPct = lossR * RiskPct;       // R -> % of equity via the per-trade risk size
            if (lossPct >= DailyLossPctLimit)
            {
                _dailyLimitHit = true;
                SaveDailyLossState();
                Print($"🛑 [VikingSwing] DAILY LOSS LIMIT HIT: -{lossR:F2}R ≈ -{lossPct:F2}% of equity (cap {DailyLossPctLimit}%). " +
                      "No new swing entries until 00:00 UTC; open positions keep running on their stops.");
            }
        }

        protected override void OnTimer()
        {
          try
          {
            // Connection hygiene: rebuild the HttpClient every ~40 min so a stale/zombie connection
            // pool can't silently starve the fetch + heartbeat (the auto-reconnect safety net).
            if ((DateTime.UtcNow - _httpBorn).TotalMinutes >= 40) RebuildHttp("periodic refresh");
            // Trailing runs on the bot thread every poll, independent of the (async) signal fetch.
            try { ManageTrailingStops(); } catch (Exception ex) { Print($"[VikingSwing] trail error: {ex.Message}"); }
            try { SweepNakedStops(); } catch (Exception ex) { Print($"[VikingSwing] naked-sweep error: {ex.Message}"); }
            try { EnforceCamRevMaxHold(); } catch (Exception ex) { Print($"[VikingSwing] time-exit error: {ex.Message}"); }
            // Liveness heartbeat: fire a repository_dispatch every ~10 min while the poll thread is alive.
            // When the bot zombies/stops, the heartbeat stops — the watchdog detects that regardless of
            // market activity or intraday. Best-effort; reuses the publish PAT, never disrupts trading.
            if (AutoPublishToRepo && !string.IsNullOrEmpty(GhPersonalAccessToken)
                && (DateTime.UtcNow - _lastBeat).TotalMinutes >= 10)
            {
                _lastBeat = DateTime.UtcNow;
                try { _ = HeartbeatAsync(); } catch { }
            }
            if (_busy) return;
            _busy = true;
            PollAsync().ContinueWith(_ => _busy = false);
          }
          catch (Exception ex) { try { Print($"[VikingSwing] OnTimer error (contained): {ex.Message}"); } catch { } }
        }

        // 1R trailing stop — once a position is +1R in profit, ratchet the stop to (best price − 1R),
        // so the first move lands at break-even and rising profit is progressively locked in. Only
        // moves the stop in the favourable direction; the take-profit is never touched.
        private void ManageTrailingStops()
        {
            if (!TrailingStop) return;
            foreach (var p in Positions)
            {
                if (p.Label != OrderLabel || p.Symbol == null) continue;
                string pair; _posPair.TryGetValue(p.Id, out pair);
                if (!ShouldTrail(pair)) continue;                       // scope: skip crypto & FX majors
                if (StrategyOf(p) == "cam_rev") continue;               // cam_rev is a fixed 1:1 fade —
                // no 1R trail / break-even lock, so live matches the fixed-stop/target backtest (and
                // repeated restarts stop scratching in-profit fades to break-even).
                double R;
                if (!_posR.TryGetValue(p.Id, out R) || R <= 0)
                {
                    // Restart fallback: derive R from the take-profit (scoped classes trade RR2).
                    if (p.TakeProfit.HasValue && p.TakeProfit.Value > 0)
                    { R = Math.Abs(p.EntryPrice - p.TakeProfit.Value) / 2.0; _posR[p.Id] = R; }
                    else continue;
                }
                if (R <= 0) continue;
                bool isBuy = p.TradeType == TradeType.Buy;
                double price = isBuy ? p.Symbol.Bid : p.Symbol.Ask;
                if (!(price > 0) || !(p.EntryPrice > 0)) continue;       // no live quote / unpopulated fill — never trail off a 0
                double peak;
                if (!_posPeak.TryGetValue(p.Id, out peak) || peak <= 0) peak = p.EntryPrice;
                peak = isBuy ? Math.Max(peak, price) : Math.Min(peak, price);
                _posPeak[p.Id] = peak;
                bool armed = isBuy ? (peak >= p.EntryPrice + R) : (peak <= p.EntryPrice - R);
                if (!armed) continue;                                   // not yet +1R in profit
                double desired = isBuy ? peak - R : peak + R;           // first arm => entry (break-even)
                RatchetStop(p, desired, isBuy);                          // tick-guarded; skips no-op modifies
            }
        }

        // Ratchet a position's stop toward `desired`, but ONLY when the normalised move
        // clears one full tick in the favourable direction. cTrader pops "Order execution
        // error / Nothing to change" whenever a modify resolves to the stop already set —
        // a sub-tick move that survived a raw-price comparison would do exactly that on
        // every timer tick. Normalising to the symbol's precision and requiring a >= 1-tick
        // move removes the no-op calls (and therefore the notifications) while still
        // ratcheting on real moves.
        private void RatchetStop(Position p, double desired, bool isBuy)
        {
            if (p == null || p.Symbol == null) return;
            if (!(desired > 0)) return;                                 // never a zero/negative stop price
            // Never submit a stop on the WRONG SIDE of the market — the broker rejects it
            // ("New SL for SELL position should be >= current ASK"). A corrupted peak/entry of 0
            // would otherwise compute desired = the 1R distance (~1.757) and try to set THAT as the
            // stop price. For a long the stop must sit below the bid; for a short, above the ask.
            double mkt = isBuy ? p.Symbol.Bid : p.Symbol.Ask;
            if (mkt > 0 && (isBuy ? desired >= mkt : desired <= mkt)) return;
            int digits = p.Symbol.Digits;
            double tick = p.Symbol.TickSize > 0 ? p.Symbol.TickSize : Math.Pow(10, -digits);
            desired = Math.Round(desired, digits);
            double? cur = p.StopLoss;
            bool ok = isBuy ? (!cur.HasValue || desired >= Math.Round(cur.Value, digits) + tick)
                            : (!cur.HasValue || desired <= Math.Round(cur.Value, digits) - tick);
            if (!ok) return;                                            // sub-tick / backward → skip
            try { p.ModifyStopLossPrice(desired); }
            catch (Exception ex) { Print($"[VikingSwing] trail modify pid={p.Id} failed: {ex.Message}"); }
        }

        // Restart recovery for the trailing stop. The peak/R state is in-memory only, so a redeploy
        // mid-trade would lose it and let an in-profit position ride back to its ORIGINAL stop
        // (observed: gold gbreak gave back ~+£9k to a -1R stop across a recompile). On start we:
        //   - rebuild R from the take-profit + the scaled-leg multiple in the id [t1/t2/t3 = 1/2/3R;
        //     default RR2] and the pair from the id, so trailing resumes sensibly; and
        //   - GUARANTEE break-even: any position already in profit has its stop moved to entry now,
        //     so a restart can never turn a winner into a loser. Normal trailing continues from here.
        private void RecoverTrailingOnStart()
        {
            foreach (var p in Positions)
            {
                if (p.Label != OrderLabel || p.Symbol == null || p.EntryPrice <= 0) continue;
                if (StrategyOf(p) == "cam_rev") continue;               // cam_rev: fixed stop/target, never BE-locked on restart
                bool isBuy = p.TradeType == TradeType.Buy;
                var sig = SignalIdOf(p);
                int legN = 2;
                if (!string.IsNullOrEmpty(sig))
                {
                    var m = System.Text.RegularExpressions.Regex.Match(sig, ":t([0-9]+)$");
                    if (m.Success) int.TryParse(m.Groups[1].Value, out legN);
                    var seg = sig.Split(':');
                    if (seg.Length >= 2) _posPair[p.Id] = seg[1];
                }
                if (legN < 1) legN = 1;
                if (p.TakeProfit.HasValue && p.TakeProfit.Value > 0)
                {
                    double R = Math.Abs(p.EntryPrice - p.TakeProfit.Value) / legN;
                    if (R > 0) _posR[p.Id] = R;
                }
                double price = isBuy ? p.Symbol.Bid : p.Symbol.Ask;
                if (price > 0) _posPeak[p.Id] = price;                    // best-effort high-water reset (never poison peak with a no-quote 0)
                if (price > 0 && (isBuy ? (price > p.EntryPrice) : (price < p.EntryPrice)))
                {
                    Print($"🔁 [VikingSwing] restart recovery: {p.SymbolName} pid={p.Id} in profit — locking break-even.");
                    RatchetStop(p, p.EntryPrice, isBuy);                  // only moves the stop favourably
                }
            }
        }

        // Ensure none of OUR positions ever sits without a stop. Runs every poll: for a naked
        // position, re-apply a protective SL at the ORIGINAL 1R when known (_posR), else derive
        // it from the take-profit (scoped classes trade RR2), else a % fallback off entry. If the
        // market is already beyond that stop, the position is past its risk budget — flatten it.
        // Only touches positions carrying OUR OrderLabel; manual / other-bot positions are left be.
        private void SweepNakedStops()
        {
            if (!ProtectNakedPositions) return;
            foreach (var p in Positions)
            {
                if (p.Label != OrderLabel || p.Symbol == null || p.StopLoss.HasValue || p.EntryPrice <= 0) continue;
                bool isBuy = p.TradeType == TradeType.Buy;
                double distPx, R;
                if (_posR.TryGetValue(p.Id, out R) && R > 0) distPx = R;                       // known original 1R
                else if (p.TakeProfit.HasValue && p.TakeProfit.Value > 0)                       // derive from TP (RR2)
                    distPx = Math.Abs(p.EntryPrice - p.TakeProfit.Value) / 2.0;
                else distPx = p.EntryPrice * (NakedStopPct / 100.0);                            // last-resort % fallback
                if (!(distPx > 0)) continue;

                double sl = isBuy ? p.EntryPrice - distPx : p.EntryPrice + distPx;
                double price = isBuy ? p.Symbol.Bid : p.Symbol.Ask;
                bool breached = isBuy ? (price <= sl) : (price >= sl);
                if (breached)
                {
                    Print($"🛑 [VikingSwing] naked position {p.SymbolName} pid={p.Id} already beyond protective stop {sl:F5} (price {price:F5}) — closing.");
                    try { ClosePosition(p); } catch (Exception ex) { Print($"   naked-sweep close pid={p.Id} failed: {ex.Message}"); }
                    continue;
                }
                double slN = Math.Round(sl, p.Symbol.Digits);
                Print($"🩹 [VikingSwing] naked position {p.SymbolName} pid={p.Id} — applying protective SL {slN}.");
                try { p.ModifyStopLossPrice(slN); if (!_posR.ContainsKey(p.Id)) _posR[p.Id] = distPx; }
                catch (Exception ex) { Print($"   naked-sweep SL pid={p.Id} failed: {ex.Message}"); }
            }
        }

        // 24h TIME-EXIT for cam_rev — force-close any cam_rev position still open past CamMaxHoldHours,
        // mirroring the backtest's 24h hold window (see the CamMaxHoldHours param note). Uses EntryTime
        // vs Server.Time (both server-side), so it survives restarts (no reliance on in-memory state).
        // Positions is snapshotted before closing because ClosePosition mutates the collection.
        private void EnforceCamRevMaxHold()
        {
            if (CamMaxHoldHours <= 0) return;
            var cutoff = Server.Time - TimeSpan.FromHours(CamMaxHoldHours);
            var stale = Positions.Where(p => p.Label == OrderLabel && StrategyOf(p) == "cam_rev"
                                             && p.EntryTime <= cutoff).ToList();   // snapshot first
            foreach (var p in stale)
            {
                double ageH = (Server.Time - p.EntryTime).TotalHours;
                Print($"⏱️ [VikingSwing] cam_rev {p.SymbolName} pid={p.Id} held {ageH:F1}h (cap {CamMaxHoldHours}h) — time-exit at market.");
                _timeExitIds.Add(p.Id);   // tag the close reason (checked in OnPositionClosed)
                try { ClosePosition(p); }
                catch (Exception ex) { _timeExitIds.Remove(p.Id); Print($"   time-exit close pid={p.Id} failed: {ex.Message}"); }
            }
        }

        private async Task PollAsync()
        {
            string body;
            try { body = await _http.GetStringAsync(CacheBust(SignalsUrl)); HttpOk(); }
            catch (Exception ex) { HttpFail(); Print($"[VikingSwing] fetch failed: {ex.Message}"); return; }

            List<Sig> sigs;
            try { sigs = ParseSignals(body); }
            catch (Exception ex) { Print($"[VikingSwing] parse failed: {ex.Message}"); return; }
            if (sigs == null) return;

            // BeginInvokeOnMainThread: cAlgo trading calls must run on the bot thread,
            // not the await continuation thread.
            BeginInvokeOnMainThread(() =>
            {
                foreach (var s in sigs)
                {
                    try { Consider(s); }
                    catch (Exception ex) { Print($"[VikingSwing] consider {s.Id} threw: {ex.Message}"); }
                }
                SaveSeenIds();
            });
        }

        private void Consider(Sig s)
        {
            if (string.IsNullOrEmpty(s.Id) || _seenIds.Contains(s.Id) || _inFlight.Contains(s.Id)) return;
            // Daily-loss circuit breaker — once the day is in the red past the cap, take no NEW
            // entries until the UTC day rolls. Not MarkSeen'd: the signal simply isn't acted on
            // (by the time the day rolls it's aged out of the entry window anyway).
            RollDailyKeyIfNeeded();
            if (_dailyLimitHit) return;
            if (s.State != "triggered") return;
            if (s.Dir != "bull" && s.Dir != "bear") return;

            // ── Atomic claim (anti-double-entry) ───────────────────────────────────────────
            // Claim the id NOW — the guard above and this Add are adjacent, with no trading call,
            // await, or Positions scan between them, so a second Consider for the same id (a
            // near-simultaneous poll, or a queued main-thread continuation running before the
            // first placement is visible in Positions) hits _inFlight at the guard and bails.
            // Previously the claim lived just before ExecuteMarketOrder — far below the open-
            // position dedup — leaving a wide window that produced same-second double fills (two
            // broker positions on one signal, doubled risk). Every path below either MarkSeen()s
            // (which frees the claim) or frees it explicitly (the transient retry returns).
            _inFlight.Add(s.Id);

            // Demo-first pilots (e.g. fma_gold): execute ONLY on a demo account. On a live
            // account they are skipped (and marked seen) so an unproven candidate can never
            // risk live capital until it's promoted (remove demo_only in swing_signals.py).
            if (s.DemoOnly && Account.IsLive)
            {
                Print($"[VikingSwing] demo-only signal {s.Id} skipped on LIVE account");
                MarkSeen(s.Id); return;
            }

            // Broker has this instrument disabled — the order would just bounce with "Trading is
            // disabled". Skip (and mark seen) so it never retries or clutters the log/record.
            if (_brokerUnavailable.Contains(s.Pair))
            {
                Print($"[VikingSwing] {s.Pair} unavailable on this broker (trading disabled) — skipping {s.Id}");
                MarkSeen(s.Id); return;
            }

            // expiry (feed timestamps are epoch SECONDS)
            if (s.ExpiryTs > 0)
            {
                var exp = DateTimeOffset.FromUnixTimeSeconds(s.ExpiryTs).UtcDateTime;
                if (Server.Time > exp) { MarkSeen(s.Id); return; }
            }

            // MAX SIGNAL AGE — the direct staleness gate. If the trigger bar is older than the cap,
            // the fill would be stale (the pinger/cron lagged); refuse it rather than chase a moved
            // market or reverse an open position on hours-old information. MarkSeen: it only gets
            // older, so never retry it. MARKET entries only — a LIMIT rests AT the level and only
            // fills if price returns there, so its staleness bound is its own ExpiryTs, not this cap
            // (fade signals are born hours old by design; this cap would reject every one of them).
            if (MaxSignalAgeMin > 0 && s.TriggerTs > 0 && s.EntryMode != "limit")
            {
                var ageMin = (Server.Time - DateTimeOffset.FromUnixTimeSeconds(s.TriggerTs).UtcDateTime).TotalMinutes;
                if (ageMin > MaxSignalAgeMin)
                {
                    Print($"[VikingSwing] signal too stale — {ageMin:F0}m old > {MaxSignalAgeMin:F0}m cap, skipping {s.Id}");
                    MarkSeen(s.Id); return;
                }
            }

            var symbol = ResolveSymbol(s.Pair);
            if (symbol == null) { Print($"[VikingSwing] symbol not found for {s.Pair} id={s.Id}"); MarkSeen(s.Id); return; }

            var isBuy = s.Dir == "bull";

            // Reversal handling: a same-strategy signal in the new direction flattens THIS
            // strategy's OPPOSITE-direction exposure on this pair, so a strategy can never hold
            // both a long and a short on the same pair at once (the self-hedging seen on ETHUSD).
            // Positions from OTHER strategies, and this strategy's same-direction scaled legs,
            // are deliberately left untouched. Done BEFORE the concurrency check so a reversal
            // frees its own slot rather than being blocked by MaxConcurrent.
            CloseOppositeSameStrategy(symbol, s.Strategy, isBuy);

            // ── Idempotency / anti-double-entry guard ──────────────────────────────────────
            // _seenIds is marked only AFTER the order fills (see end of this method), so a bot
            // restart — or a failed seen-file append — in that window can let the SAME signal
            // re-enter. Observed in the live log as two positions on one setup (doubled risk).
            // Open broker positions survive a restart and carry the signal id + strategy in their
            // Comment, so we re-derive them and refuse to stack:
            //   • exact same signal id already open      -> always a duplicate.
            //   • same (pair, strategy, direction) open  -> duplicate too, EXCEPT intentional
            //     scaled gold legs (ids "…:tN", 1/3 risk each) which are meant to stack.
            bool isScaledLeg = System.Text.RegularExpressions.Regex.IsMatch(s.Id ?? "", ":t[0-9]+$");
            foreach (var p in Positions)
            {
                if (p.Label != OrderLabel) continue;
                if (SignalIdOf(p) == s.Id) { MarkSeen(s.Id); return; }
                if (!isScaledLeg && p.Symbol != null && p.Symbol.Name == symbol.Name
                    && StrategyOf(p) == s.Strategy && ((p.TradeType == TradeType.Buy) == isBuy))
                {
                    Print($"[VikingSwing] duplicate {s.Strategy} {symbol.Name} {(isBuy ? "buy" : "sell")} already open — skipping {s.Id}");
                    MarkSeen(s.Id); return;
                }
            }

            var concurrent = Positions.Count(p => p.Label == OrderLabel);
            if (concurrent >= MaxConcurrent)
            {
                Print($"[VikingSwing] max concurrent ({MaxConcurrent}) reached — skipping {s.Id}");
                _inFlight.Remove(s.Id);                 // release the claim — retry next poll when a slot frees
                return; // do NOT MarkSeen: retry next poll when a slot frees
            }

            // LIMIT (fade) entries branch off here — they rest at the level rather than filling at
            // market, so they skip the market-price / entry-drift guards below (which exist to refuse
            // a late market chase). PlaceLimitEntry MarkSeen()s on every path.
            if (s.EntryMode == "limit") { PlaceLimitEntry(s, symbol, isBuy); return; }

            var entry = isBuy ? symbol.Ask : symbol.Bid;   // MARKET entry now
            if (entry <= 0) { _inFlight.Remove(s.Id); return; }   // transient bad price — release, retry next poll

            // stop must be on the correct side of the current market
            if ((isBuy && s.Stop >= entry) || (!isBuy && s.Stop <= entry))
            {
                Print($"[VikingSwing] stop on wrong side / market moved past it — skipping {s.Id} (entry={entry:F5} stop={s.Stop:F5})");
                MarkSeen(s.Id); return;
            }

            // STALE-FILL GUARD 1 — entry-drift / risk-inflation cap. A late market fill that lands
            // far from the feed's ref_entry silently inflates the stop distance (USDCAD obfvg:
            // 8.5-pip intended stop filled 33 pips away => 41-pip risk, ~5x). Refuse to open a
            // position whose actual risk exceeds (1+MaxEntryDriftR) x the intended |ref_entry-stop|.
            if (MaxEntryDriftR > 0 && s.RefEntry > 0)
            {
                var Rref = Math.Abs(s.RefEntry - s.Stop);
                var Ract = Math.Abs(entry - s.Stop);
                if (Rref > 0 && Ract > (1.0 + MaxEntryDriftR) * Rref)
                {
                    Print($"[VikingSwing] entry drifted — risk {Ract:F5} > {(1.0 + MaxEntryDriftR):F2}x intended {Rref:F5}; missed entry, not chasing — skipping {s.Id} (entry={entry:F5} ref={s.RefEntry:F5} stop={s.Stop:F5})");
                    MarkSeen(s.Id); return;
                }
            }

            // STALE-FILL GUARD 2 — stop-invalidation. If price has ALREADY traded through the stop
            // between the trigger bar and now, the setup is dead; filling it late just chases a
            // broken level (USDCHF hs: stop breached 3h after the trigger, filled 9h late, -1R).
            // Scan H1 bars since the trigger (a bar's high/low bounds any intrabar extreme). The
            // feed applies the same check up to publish time; this closes the publish->fill gap.
            if (s.TriggerTs > 0 && StopBreachedSinceTrigger(symbol, s.TriggerTs, s.Stop, isBuy))
            {
                Print($"[VikingSwing] stop {s.Stop:F5} already breached since trigger — setup invalidated, skipping {s.Id}");
                MarkSeen(s.Id); return;
            }

            var slPips = Math.Abs(entry - s.Stop) / symbol.PipSize;
            if (slPips < MinStopPips)
            {
                Print($"[VikingSwing] stop too tight {slPips:F1} < {MinStopPips} — skipping {s.Id}");
                MarkSeen(s.Id); return;
            }
            var rr = s.Rr > 0 ? s.Rr : 2.0;
            var tpPips = rr * slPips;

            // r_pct = per-signal risk fraction (1.0 normally; 1/3 for each scaled gbreak/gtrend leg).
            var rPct = s.RPct > 0 ? s.RPct : 1.0;
            var volume = ComputeVolume(symbol, entry, s.Stop, RiskPct * rPct);
            if (volume <= 0)
            {
                Print($"[VikingSwing] volume computed 0 for {symbol.Name} — skipping {s.Id}");
                MarkSeen(s.Id); return;
            }

            var direction = isBuy ? TradeType.Buy : TradeType.Sell;
            // Comment marks the position clearly as a SwingTrade + which edge fired,
            // shown in cTrader's Comment column (Label is already "VikingSwing").
            var comment = $"SwingTrade | {s.Strategy} | {s.Id}";
            // (the id was already claimed into _inFlight at the top of Consider)
            var result = ExecuteMarketOrder(direction, symbol.Name, volume, OrderLabel,
                                            slPips, tpPips, comment);
            if (result.IsSuccessful)
            {
                var pos = result.Position;
                // naked-position guard (mirrors intraday bot)
                if (!pos.StopLoss.HasValue)
                {
                    try { pos.ModifyStopLossPrice(s.Stop); } catch (Exception ex) { Print($"   ModifyStopLossPrice threw: {ex.Message}"); }
                    if (!pos.StopLoss.HasValue)
                    {
                        Print($"🛑 [VikingSwing] {symbol.Name} opened with NO stop — closing to avoid naked position. id={s.Id}");
                        try { ClosePosition(pos); } catch (Exception ex) { Print($"   Emergency ClosePosition threw: {ex.Message}"); }
                        MarkSeen(s.Id); return;
                    }
                }
                Print($"✅ [VikingSwing] {direction} {symbol.Name} {volume:F0}u @~{pos.EntryPrice:F5} " +
                      $"SL={pos.StopLoss:F5} TPpips={tpPips:F1} strat={s.Strategy} id={s.Id} pid={pos.Id}");
                _positionIdToSignalId[pos.Id] = s.Id;
                // Trailing-stop bookkeeping: capture the original risk unit + pair + starting peak.
                _posR[pos.Id] = Math.Abs(pos.EntryPrice - (pos.StopLoss ?? s.Stop));
                _posPair[pos.Id] = s.Pair;
                _posPeak[pos.Id] = pos.EntryPrice;
                if (_placedWritten.Add(pos.Id))
                    WriteExec("placed", s.Id, pos.Id, symbol.Name, s.Dir, pos.VolumeInUnits,
                              pos.EntryPrice, 0, pos.StopLoss ?? s.Stop, pos.TakeProfit ?? 0, 0, 0, 0, 0, "placed", s.Strategy, s.Regime);
            }
            else
            {
                Print($"❌ [VikingSwing] order rejected {direction} {symbol.Name}: {result.Error} id={s.Id}");
            }
            MarkSeen(s.Id);
        }

        // LIMIT (fade) entry — rest a pending order AT the level (ref_entry) instead of chasing at
        // market. This matches how a fade is modelled (fill at the pivot, not after the bounce), so
        // it sidesteps the entry-drift / stale-market guards that (correctly) refuse a late market
        // chase — the reason market-mode cam_rev never filled. Bounded by the signal's own ExpiryTs
        // (the order self-expires), not the market age cap. Idempotent: MarkSeen on every path, and
        // the fill (if any) is recorded by OnPositionOpened, keyed on _pendingLimitIds.
        private void PlaceLimitEntry(Sig s, Symbol symbol, bool isBuy)
        {
            var refPx = s.RefEntry;
            if (refPx <= 0) { Print($"[VikingSwing] limit: no ref_entry for {s.Id} — skipping"); MarkSeen(s.Id); return; }
            // Pending-order dedup: the open-position check above only sees FILLED positions, but a
            // resting limit is a PendingOrder. Refuse to stack a second resting fade of the same
            // (pair, strategy, direction), or the exact same id, so re-triggers can't double exposure.
            var wantDir = isBuy ? TradeType.Buy : TradeType.Sell;
            foreach (var po in PendingOrders)
            {
                if (po.Label != OrderLabel || po.SymbolName != symbol.Name) continue;
                var poStrat = (!string.IsNullOrEmpty(po.Comment) && po.Comment.Split('|').Length >= 2)
                              ? po.Comment.Split('|')[1].Trim() : null;
                if (po.TradeType == wantDir && string.Equals(poStrat, s.Strategy, StringComparison.Ordinal))
                {
                    Print($"[VikingSwing] limit: {s.Strategy} {symbol.Name} {(isBuy ? "buy" : "sell")} already resting — skipping {s.Id}");
                    MarkSeen(s.Id); return;
                }
            }
            // Stop must sit on the correct side of the level (a valid fade), else the signal is bad.
            if ((isBuy && s.Stop >= refPx) || (!isBuy && s.Stop <= refPx))
            {
                Print($"[VikingSwing] limit: stop wrong side of level — skipping {s.Id} (ref={refPx:F5} stop={s.Stop:F5})");
                MarkSeen(s.Id); return;
            }
            // Setup-invalidation: if price already traded through the stop since the trigger, the
            // level failed — don't rest a limit into an already-broken level.
            if (s.TriggerTs > 0 && StopBreachedSinceTrigger(symbol, s.TriggerTs, s.Stop, isBuy))
            {
                Print($"[VikingSwing] limit: stop {s.Stop:F5} already breached since trigger — skipping {s.Id}");
                MarkSeen(s.Id); return;
            }
            var slPips = Math.Abs(refPx - s.Stop) / symbol.PipSize;
            if (slPips < MinStopPips)
            {
                Print($"[VikingSwing] limit: stop too tight {slPips:F1} < {MinStopPips} — skipping {s.Id}");
                MarkSeen(s.Id); return;
            }
            var rr = s.Rr > 0 ? s.Rr : 2.0;
            var tpPips = rr * slPips;
            // Regime-tiered sizing: the feed emits risk_mult (cam_rev: 1.5 strong-trend / 0.75 rangey;
            // 1.0 otherwise). Scale the base RiskPct by it. The absolute size is still bounded by MaxLots.
            var riskMult = s.RiskMult > 0 ? s.RiskMult : 1.0;
            // r_pct = per-signal risk fraction (1.0 normally; 1/3 for each scaled gbreak/gtrend leg).
            var rPct = s.RPct > 0 ? s.RPct : 1.0;
            var volume = ComputeVolume(symbol, refPx, s.Stop, RiskPct * riskMult * rPct);
            if (volume <= 0)
            {
                Print($"[VikingSwing] limit: volume computed 0 for {symbol.Name} — skipping {s.Id}");
                MarkSeen(s.Id); return;
            }
            var direction = isBuy ? TradeType.Buy : TradeType.Sell;
            // Regime tag travels in the order comment so cTrader + Telegram show the zone, and so the
            // 'placed'/'closed' rows can recover it after a restart (RegimeOf parses this back).
            var regTag = s.Regime == "strong" ? " (R+)" : (s.Regime == "range" ? " (R-)" : "");
            var comment = $"SwingTrade | {s.Strategy}{regTag} | {s.Id}";
            // Self-expire the resting order with the signal, so a stale level never fills days later.
            DateTime? expiry = s.ExpiryTs > 0 ? DateTimeOffset.FromUnixTimeSeconds(s.ExpiryTs).UtcDateTime : (DateTime?)null;
            var targetPrice = Math.Round(refPx, symbol.Digits);
            TradeResult result;
            try
            {
                // CS0618: this pips-based PlaceLimitOrder overload is marked obsolete in newer cAlgo
                // (the replacement renames stopLossPips/takeProfitPips). It still works correctly and
                // places SL/TP in PIPS, which is what slPips/tpPips are — so we keep it and suppress
                // the deprecation warning rather than switch blind to params whose pips-vs-price
                // semantics we can't verify on live trade code. Migrate once the new API is confirmed.
#pragma warning disable CS0618
                result = PlaceLimitOrder(direction, symbol.Name, volume, targetPrice, OrderLabel,
                                         slPips, tpPips, expiry, comment);
#pragma warning restore CS0618
            }
            catch (Exception ex) { Print($"[VikingSwing] limit place threw {s.Id}: {ex.Message}"); MarkSeen(s.Id); return; }
            if (result != null && result.IsSuccessful)
            {
                _pendingLimitIds.Add(s.Id);   // OnPositionOpened writes 'placed' + bookkeeping when/if it fills
                Print($"⏳ [VikingSwing] LIMIT {direction} {symbol.Name} {volume:F0}u @ {targetPrice:F5} " +
                      $"SLp={slPips:F1} TPp={tpPips:F1} exp={(expiry.HasValue ? expiry.Value.ToString("u") : "none")} " +
                      $"strat={s.Strategy}{regTag} risk={RiskPct * riskMult * rPct:F3}% (x{riskMult:F2} frac{rPct:F2}) id={s.Id}");
            }
            else
            {
                Print($"❌ [VikingSwing] limit rejected {direction} {symbol.Name}: {result?.Error} id={s.Id}");
            }
            MarkSeen(s.Id);
        }

        // Records a LIMIT fill: sets up trailing bookkeeping and writes the 'placed' execution when a
        // resting fade order actually opens a position. Only acts on ids in _pendingLimitIds, so a
        // MARKET fill (recorded inline in Consider) is never double-written here.
        private void OnPositionOpened(PositionOpenedEventArgs args)
        {
            try
            {
                var p = args?.Position;
                if (p == null || p.Label != OrderLabel) return;
                var sid = SignalIdOf(p);
                if (string.IsNullOrEmpty(sid)) return;
                _pendingLimitIds.Remove(sid);            // cleanup if this was a tracked limit
                // Record 'placed' exactly once. The inline market path may have logged it already
                // (then _placedWritten has the id and we skip); if not — a limit fill, INCLUDING one
                // whose id was lost from _pendingLimitIds by a restart — we log it here so it always
                // reaches the repo + Telegram alert.
                if (!_placedWritten.Add(p.Id)) return;
                _positionIdToSignalId[p.Id] = sid;
                _posR[p.Id] = Math.Abs(p.EntryPrice - (p.StopLoss ?? p.EntryPrice));
                var seg = sid.Split(':');
                if (seg.Length >= 2) _posPair[p.Id] = seg[1];
                _posPeak[p.Id] = p.EntryPrice;
                var dir = p.TradeType == TradeType.Buy ? "bull" : "bear";
                Print($"✅ [VikingSwing] FILLED {p.TradeType} {p.SymbolName} {p.VolumeInUnits:F0}u " +
                      $"@{p.EntryPrice:F5} SL={p.StopLoss:F5} id={sid} pid={p.Id}");
                WriteExec("placed", sid, p.Id, p.SymbolName, dir, p.VolumeInUnits,
                          p.EntryPrice, 0, p.StopLoss ?? 0, p.TakeProfit ?? 0, 0, 0, 0, 0, "placed", null, RegimeOf(p));
            }
            catch (Exception ex) { Print($"[VikingSwing] OnPositionOpened threw: {ex.Message}"); }
        }

        // Close our own SAME-strategy, OPPOSITE-direction positions on this symbol, enforcing
        // "one net direction per (pair, strategy)". Cross-strategy positions and same-direction
        // scaled legs (e.g. gbreak :t1/:t2/:t3) are NOT touched — only a genuine reversal of the
        // same strategy flattens its stale opposite side.
        private void CloseOppositeSameStrategy(Symbol symbol, string strategy, bool newIsBuy)
        {
            if (symbol == null || string.IsNullOrEmpty(strategy)) return;
            var opposite = newIsBuy ? TradeType.Sell : TradeType.Buy;
            List<Position> toClose;
            try
            {
                toClose = Positions.Where(p => p.Label == OrderLabel
                                            && p.SymbolName == symbol.Name
                                            && p.TradeType == opposite
                                            && string.Equals(StrategyOf(p), strategy, StringComparison.Ordinal))
                                   .ToList();   // snapshot first — ClosePosition mutates Positions
            }
            catch (Exception ex) { Print($"[VikingSwing] scan opposite threw: {ex.Message}"); return; }

            foreach (var p in toClose)
            {
                try
                {
                    var net = p.NetProfit;
                    var res = ClosePosition(p);
                    if (res != null && res.IsSuccessful)
                        Print($"🔄 [VikingSwing] reversal: closed opposite {p.TradeType} {p.SymbolName} strat={strategy} pid={p.Id} net={net:F2}");
                    else
                        Print($"[VikingSwing] reversal close failed {p.SymbolName} pid={p.Id}: {res?.Error}");
                }
                catch (Exception ex) { Print($"[VikingSwing] reversal close threw pid={p.Id}: {ex.Message}"); }
            }
        }

        // Recover the strategy tag for one of our open positions. Prefer the in-memory
        // position->signal-id map (id = "strategy:pair:ts[:leg]"); fall back to the position
        // Comment ("SwingTrade | {strategy} | {id}") so it still works after a bot restart,
        // when the in-memory map is empty but existing positions still carry the comment.
        private string StrategyOf(Position p)
        {
            string sigId;
            if (_positionIdToSignalId.TryGetValue(p.Id, out sigId) && !string.IsNullOrEmpty(sigId))
            {
                var i = sigId.IndexOf(':');
                return i > 0 ? sigId.Substring(0, i) : sigId;
            }
            var c = p.Comment;
            if (!string.IsNullOrEmpty(c))
            {
                // Comment is "SwingTrade | <strategy>[ (R+/-)] | <id>". Prefer the id segment (no
                // regime tag), else strip the " (R+)"/" (R-)" tag off the strategy token.
                var seg = c.Split('|');
                if (seg.Length >= 3)
                {
                    var id = seg[2].Trim(); var ci = id.IndexOf(':');
                    if (ci > 0) return id.Substring(0, ci);
                }
                if (seg.Length >= 2)
                {
                    var s = seg[1].Trim(); var sp = s.IndexOf(' ');
                    return sp > 0 ? s.Substring(0, sp) : s;
                }
            }
            return null;
        }

        // Full signal id for one of our open positions — in-memory map first, else parse the
        // position Comment ("SwingTrade | {strategy} | {id}"), so it survives a bot restart when
        // the in-memory map is empty but the open position still carries the comment.
        private string SignalIdOf(Position p)
        {
            string sigId;
            if (_positionIdToSignalId.TryGetValue(p.Id, out sigId) && !string.IsNullOrEmpty(sigId))
                return sigId;
            var c = p.Comment;
            if (!string.IsNullOrEmpty(c))
            {
                var seg = c.Split('|');
                if (seg.Length >= 3) return seg[2].Trim();
            }
            return null;
        }

        // Broker symbol-name aliases. Commodities and indices are named wildly differently
        // across brokers (this demo is Raw Trading / IC Markets: WTI = XTIUSD, Nasdaq = USTEC,
        // DAX = DE40, …), so a signal's canonical pair (wtiusd, nas100) must be mapped to the
        // broker's symbol before GetSymbol can find it — otherwise the order is silently skipped
        // with "symbol not found". Ported from VikingInvestSignalBridge, which already resolves
        // these; the swing bot previously had ONLY the naive upper/lower sweep, which is why its
        // oil/index signals never filled on this broker. Crypto needs no alias (IC Markets uses
        // bare BTCUSD/ETHUSD, caught by the uppercase fallback); alt-cryptos the broker doesn't
        // list stay unresolved and are correctly skipped.
        private static readonly Dictionary<string, string[]> _symbolAliases = new Dictionary<string, string[]>
        {
            // Commodities
            { "usoil",  new[] { "XBRUSD", "BRENT",   "BRENTOIL", "UKOIL",   "USOIL" } },
            { "wtiusd", new[] { "XTIUSD", "WTI",     "USOIL",    "OIL",     "WTIUSD" } },
            { "natgas", new[] { "XNGUSD", "NATGAS",  "NGAS",     "NG" } },
            // Indices
            { "de40",   new[] { "DE30",   "GER40",   "GER30",    "DAX40",   "DAX30",   "DE40" } },
            { "dj30",   new[] { "US30",   "DJI",     "DJ30" } },
            { "nas100", new[] { "USTEC",  "NAS100",  "NASDAQ",   "NQ" } },
            { "spx500", new[] { "US500",  "SPX500",  "SP500",    "ES" } },
            { "ftse100",new[] { "UK100",  "FTSE100", "FTSE" } },
            { "jp225",  new[] { "JPN225", "JP225",   "NIKKEI",   "N225" } },
            { "fra40",  new[] { "F40",     "FRA40",   "FR40",     "CAC40",   "CAC" } },
            { "dxy",    new[] { "USDX",   "USDOLLAR","DXY",      "USDIDX" } },
        };

        private Symbol ResolveSymbol(string pair)
        {
            if (string.IsNullOrEmpty(pair)) return null;
            var upper = pair.ToUpperInvariant();
            var candidates = new List<string>();
            // Broker-specific aliases first (with the common Raw/Pro/ECN suffixes) ...
            if (_symbolAliases.ContainsKey(pair))
                foreach (var name in _symbolAliases[pair])
                {
                    candidates.Add(name); candidates.Add(name + ".r");
                    candidates.Add(name + ".pro"); candidates.Add(name + ".raw");
                }
            // ... then the canonical forms, always — covers every non-aliased pair (FX, XAUUSD,
            // XAGUSD, BTCUSD, …) and any aliased pair whose exact broker name we didn't list.
            foreach (var name in new[] { upper, upper + ".r", upper + ".pro", upper + ".raw",
                                         pair.ToLowerInvariant(), pair })
                candidates.Add(name);
            foreach (var name in candidates)
            {
                try { var sym = Symbols.GetSymbol(name); if (sym != null) return sym; } catch { }
            }
            return null;
        }

        // True if price traded through `stop` on any M15 bar strictly after the trigger bar, up to
        // now — i.e. the setup's invalidation level was already hit before this (possibly late)
        // fill. M15 (not H1) so the scan also covers the one m15 swing strategy (fma_gold): an H1
        // scan excludes the trigger's own partial hour and can miss a breach in the first sub-hour
        // after an m15 trigger. M15 is still ample for the H1/4H strategies (a bar's high/low bounds
        // any intrabar extreme), and the 120-min age cap keeps the window to ~8 bars. Fail-open: any
        // data hiccup returns false so a transient glitch never blocks a legitimate entry.
        private bool StopBreachedSinceTrigger(Symbol symbol, long triggerTs, double stop, bool isBuy)
        {
            try
            {
                var trig = DateTimeOffset.FromUnixTimeSeconds(triggerTs).UtcDateTime;
                var bars = MarketData.GetBars(TimeFrame.Minute15, symbol.Name);
                if (bars == null || bars.Count == 0) return false;
                for (int i = bars.Count - 1; i >= 0; i--)
                {
                    var ot = bars.OpenTimes[i];
                    if (ot <= trig) break;                       // reached the trigger bar — stop scanning
                    if (isBuy ? (bars.LowPrices[i] <= stop) : (bars.HighPrices[i] >= stop))
                        return true;
                }
            }
            catch { return false; }
            return false;
        }

        private long ComputeVolume(Symbol symbol, double entry, double stop, double riskPct)
        {
            if (entry <= 0 || stop <= 0 || Math.Abs(entry - stop) < double.Epsilon) return 0;
            var riskAmt = Account.Equity * riskPct / 100.0;
            var stopPips = Math.Abs(entry - stop) / symbol.PipSize;
            var spreadPips = symbol.PipSize > 0 ? symbol.Spread / symbol.PipSize : 0;
            var effStopPips = stopPips + Math.Max(0, spreadPips);
            if (symbol.PipValue <= 0 || effStopPips <= 0) return 0;
            var volume = riskAmt / (effStopPips * symbol.PipValue);
            volume = symbol.NormalizeVolumeInUnits(volume, RoundingMode.Down);
            if (volume > symbol.VolumeInUnitsMax) volume = symbol.VolumeInUnitsMax;
            // Hard lot cap so one tight-stop fade can't max out and starve later limits (see MaxLots).
            if (MaxLots > 0)
            {
                var maxUnits = symbol.QuantityToVolumeInUnits(MaxLots);
                if (volume > maxUnits) volume = symbol.NormalizeVolumeInUnits(maxUnits, RoundingMode.Down);
            }
            if (volume < symbol.VolumeInUnitsMin) return 0;
            return (long)volume;
        }

        // ---- execution logging (mirrors intraday bot: realizedR = NetProfit/riskAmt) ----
        private void OnPositionClosed(PositionClosedEventArgs args)
        {
            var p = args.Position;
            if (p == null || p.Label != OrderLabel) return;   // not one of ours
            if (!_closedIds.Add(p.Id)) return;   // dedup: Positions.Closed can fire twice for one close
            // Prefer the in-memory map; fall back to the position Comment so a position opened
            // before a bot restart still logs its real signal_id (not null) on close.
            string sigId = SignalIdOf(p);

            double realizedR = 0;
            try
            {
                // R must be measured against the ORIGINAL 1R risk (entry -> INITIAL stop),
                // captured in _posR at placement. Using the CURRENT stop is wrong once the trail
                // has ratcheted it toward break-even: the shrinking distance drives riskAmt -> ~0
                // and realizedR explodes (a break-even trailing scratch logged -60R). Fall back to
                // the current stop only when _posR is unknown (e.g. a pre-restart position).
                double stopDistPx;
                if (!_posR.TryGetValue(p.Id, out stopDistPx) || stopDistPx <= 0)
                {
                    // _posR is in-memory only, so a restart mid-trade loses it. Do NOT fall back to
                    // the CURRENT stop: the 1R trail may have ratcheted it to ~break-even, and
                    // dividing by that near-zero distance explodes realizedR (pre-2026-08-30 logs
                    // show scaled gold legs recorded at -20R / -60R for what were really break-even
                    // scratches). The take-profit is never moved by the trail, so |entry - TP| is a
                    // stable, conservative risk proxy (>= the true 1R, so it under- not over-states R).
                    stopDistPx = (p.TakeProfit.HasValue && p.EntryPrice > 0) ? Math.Abs(p.EntryPrice - p.TakeProfit.Value) : 0;
                }
                if (stopDistPx > 0 && p.Symbol.PipSize > 0 && p.Symbol.PipValue > 0)
                {
                    var stopPips = stopDistPx / p.Symbol.PipSize;
                    // A distance below MinStopPips is degenerate (a trailed/lost stop, not the real
                    // 1R) — refuse to derive R from it rather than log an absurd multiple.
                    if (stopPips >= MinStopPips)
                    {
                        var riskAmt = stopPips * p.Symbol.PipValue * p.VolumeInUnits;
                        if (riskAmt > 0) realizedR = p.NetProfit / riskAmt;
                    }
                }
                // Absolute backstop: a fixed-bracket trade realises within ~[-1R, +rr]; anything far
                // outside is an accounting artifact, never an outcome. Clamp so a stale/edge case can
                // never again poison a strategy's expectancy (gold gbreak read -13.7R off two such rows).
                realizedR = Math.Max(-2.0, Math.Min(6.0, realizedR));
            }
            catch { }

            // Daily-loss circuit breaker bookkeeping — accumulate the day's realized R (already
            // clamped to [-2, 6]) and trip the brake if the running loss crosses the cap.
            RollDailyKeyIfNeeded();
            _todayRealizedR += realizedR;
            CheckDailyLimit();

            string reason;
            // A 24h time-exit is our own market close, so it never hits stop/TP — tag it explicitly
            // before the price-based inference below (which would otherwise read it as manual-or-broker).
            if (_timeExitIds.Remove(p.Id))
            {
                reason = "cam-time-exit";
            }
            else
            try
            {
                var exit = p.Symbol?.Bid ?? p.EntryPrice; var tol = (p.Symbol?.PipSize ?? 0) * 2;
                bool buy = p.TradeType == TradeType.Buy;
                if (p.TakeProfit.HasValue && ((buy && exit >= p.TakeProfit.Value - tol) || (!buy && exit <= p.TakeProfit.Value + tol))) reason = "target-hit";
                // A hit on the STOP that closes IN PROFIT is the 1R trailing stop banking a gain
                // (the stop was ratcheted past break-even), not a loss — label it "trail-hit". A
                // stop sitting within MinStopPips of entry is a trail that reached break-even, so a
                // marginal loss there (costs/spread) is a "trail-scratch", not a real 1R stop-out —
                // distinguishing the two keeps break-even scratches out of the stop-out loss count.
                else if (p.StopLoss.HasValue && ((buy && exit <= p.StopLoss.Value + tol) || (!buy && exit >= p.StopLoss.Value - tol)))
                {
                    bool nearBE = p.EntryPrice > 0 && p.Symbol != null && p.Symbol.PipSize > 0
                                  && Math.Abs(p.StopLoss.Value - p.EntryPrice) / p.Symbol.PipSize < MinStopPips;
                    reason = p.NetProfit > 0 ? "trail-hit" : (nearBE ? "trail-scratch" : "stop-hit");
                }
                else reason = "manual-or-broker";
            }
            catch { reason = "manual-or-broker"; }

            WriteExec("closed", sigId, p.Id, p.SymbolName, p.TradeType == TradeType.Buy ? "bull" : "bear",
                      p.VolumeInUnits, p.EntryPrice, p.Symbol?.Bid ?? 0, p.StopLoss ?? 0, p.TakeProfit ?? 0,
                      p.NetProfit, p.Commissions, p.Swap, realizedR, reason, StrategyOf(p), RegimeOf(p));
            if (sigId != null) _positionIdToSignalId.Remove(p.Id);
            _posR.Remove(p.Id); _posPair.Remove(p.Id); _posPeak.Remove(p.Id);   // trailing-state cleanup
            Print($"📒 [VikingSwing] closed {p.SymbolName} {p.TradeType} net={p.NetProfit:F2} R={realizedR:F2} reason={reason} id={sigId ?? "(unlinked)"}");
        }

        // Recover the regime tag ("strong"/"range") from an order comment written at placement, so
        // 'placed'/'closed' rows carry it even across a bot restart (no in-memory state needed).
        private static string RegimeOf(Position p)
        {
            var c = p?.Comment;
            if (string.IsNullOrEmpty(c)) return null;
            if (c.Contains("(R+)")) return "strong";
            if (c.Contains("(R-)")) return "range";
            return null;
        }

        private void WriteExec(string ev, string sigId, long posId, string symbol, string dir, double vol,
                               double entry, double exit, double stop, double target,
                               double net, double comm, double swap, double realizedR, string reason,
                               string strategy = null, string regime = null)
        {
            long tsMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            // Strategy travels with every row even when the in-memory signal-id map was lost to a
            // bot restart — fall back to the signal_id prefix. Stops the dashboard showing "?".
            var strat = !string.IsNullOrEmpty(strategy) ? strategy
                      : (sigId != null && sigId.Contains(":") ? sigId.Split(':')[0] : null);
            try
            {
                var sb = new System.Text.StringBuilder(340);
                sb.Append('{');
                F(sb, "ts", tsMs); sb.Append(',');
                F(sb, "event", ev); sb.Append(',');
                F(sb, "strategy", strat); sb.Append(',');
                F(sb, "signal_id", sigId); sb.Append(',');
                F(sb, "position_id", posId); sb.Append(',');
                F(sb, "pair", sigId != null && sigId.Contains(":") ? sigId.Split(':')[1] : symbol.ToLowerInvariant()); sb.Append(',');
                F(sb, "symbol", symbol); sb.Append(',');
                F(sb, "dir", dir); sb.Append(',');
                F(sb, "volume_units", vol); sb.Append(',');
                F(sb, "entry_filled", entry); sb.Append(',');
                F(sb, "exit_price", exit); sb.Append(',');
                F(sb, "stop", stop); sb.Append(',');
                F(sb, "target", target); sb.Append(',');
                F(sb, "net_profit", net); sb.Append(',');
                F(sb, "commissions", comm); sb.Append(',');
                F(sb, "swap", swap); sb.Append(',');
                F(sb, "realized_r", realizedR); sb.Append(',');
                F(sb, "reason", reason); sb.Append(',');
                F(sb, "account_mode", Account.IsLive ? "live" : "demo"); sb.Append(',');
                F(sb, "account", (long)Account.Number);
                if (!string.IsNullOrEmpty(regime)) { sb.Append(','); F(sb, "regime", regime); }
                sb.Append('}');
                var line = sb.ToString();
                lock (_execFileLock)
                {
                    for (int attempt = 0; ; attempt++)
                    {
                        try { IOFile.AppendAllText(_executionsPath, line + Environment.NewLine); break; }
                        catch (System.IO.IOException) when (attempt < 4) { System.Threading.Thread.Sleep(50); }
                    }
                }
                if (AutoPublishToRepo && !string.IsNullOrEmpty(GhPersonalAccessToken))
                    _ = DispatchAsync(line);
            }
            catch (Exception ex) { Print($"[VikingSwing] write execution failed: {ex.Message}"); }
        }

        // Liveness ping — a repository_dispatch the heartbeat.yml workflow records. The watchdog reads
        // that workflow's last-run time; if it goes stale the bot has stopped. No git commits.
        private async Task HeartbeatAsync()
        {
            try
            {
                var url = $"https://api.github.com/repos/{GhRepoOwner}/{GhRepoName}/dispatches";
                var body = "{\"event_type\":\"swing-cbot-heartbeat\",\"client_payload\":{\"acct\":" + (long)Account.Number + "}}";
                using var req = new HttpRequestMessage(HttpMethod.Post, url);
                req.Headers.Add("Accept", "application/vnd.github+json");
                req.Headers.Add("User-Agent", "VikingSwing-cTrader-Bot/1.0");
                req.Headers.Add("Authorization", $"Bearer {GhPersonalAccessToken}");
                req.Content = new StringContent(body, System.Text.Encoding.UTF8, "application/json");
                await _http.SendAsync(req);
                HttpOk();   // heartbeat reached GitHub — connection is healthy
            }
            catch { HttpFail(); }   // best-effort; repeated heartbeat failures trigger a client rebuild
        }

        private async Task DispatchAsync(string jsonLine)
        {
            try
            {
                var url = $"https://api.github.com/repos/{GhRepoOwner}/{GhRepoName}/dispatches";
                var body = "{\"event_type\":\"swing-cbot-execution\",\"client_payload\":{\"row\":" + jsonLine + "}}";
                using var req = new HttpRequestMessage(HttpMethod.Post, url);
                req.Headers.Add("Accept", "application/vnd.github+json");
                req.Headers.Add("User-Agent", "VikingSwing-cTrader-Bot/1.0");
                req.Headers.Add("Authorization", $"Bearer {GhPersonalAccessToken}");
                req.Content = new StringContent(body, System.Text.Encoding.UTF8, "application/json");
                var resp = await _http.SendAsync(req);
                if ((int)resp.StatusCode != 204)
                    Print($"[VikingSwing] dispatch returned {(int)resp.StatusCode} (local JSONL still recorded)");
            }
            catch (Exception ex) { Print($"[VikingSwing] dispatch failed (non-fatal): {ex.Message}"); }
        }

        private static void F(System.Text.StringBuilder sb, string k, string v)
        {
            sb.Append('"').Append(k).Append("\":");
            if (v == null) sb.Append("null");
            else sb.Append('"').Append(v.Replace("\\", "\\\\").Replace("\"", "\\\"")).Append('"');
        }
        private static void F(System.Text.StringBuilder sb, string k, double v)
        {
            sb.Append('"').Append(k).Append("\":").Append(v.ToString("R", System.Globalization.CultureInfo.InvariantCulture));
        }
        private static void F(System.Text.StringBuilder sb, string k, long v)
        {
            sb.Append('"').Append(k).Append("\":").Append(v.ToString(System.Globalization.CultureInfo.InvariantCulture));
        }

        private static string CacheBust(string url)
        {
            var sep = url.Contains("?") ? "&" : "?";
            return url + sep + "t=" + DateTimeOffset.UtcNow.ToUnixTimeSeconds();
        }

        // ---- dedup persistence (mirrors intraday bot) ----
        private void LoadSeenIds()
        {
            try { if (IOFile.Exists(_seenIdsPath)) foreach (var l in IOFile.ReadAllLines(_seenIdsPath)) if (!string.IsNullOrWhiteSpace(l)) _seenIds.Add(l.Trim()); }
            catch (Exception ex) { Print($"[VikingSwing] load seen-ids: {ex.Message}"); }
        }
        private void MarkSeen(string id)
        {
            _inFlight.Remove(id);   // now permanently in _seenIds; free the transient in-flight slot
            if (_seenIds.Add(id))
                try { IOFile.AppendAllText(_seenIdsPath, id + Environment.NewLine); } catch { }
        }
        private void SaveSeenIds()
        {
            try
            {
                var toWrite = _seenIds.Count > 5000 ? _seenIds.Skip(_seenIds.Count - 5000) : _seenIds;
                IOFile.WriteAllLines(_seenIdsPath, toWrite);
            }
            catch { }
        }

        // ---- swing-signals.json parse (mirrors intraday bot's manual parser) ----
        private class Sig
        {
            public string Id, Pair, State, Dir, Strategy, EntryMode, Regime;
            public double Stop, Rr, RefEntry, RiskMult, RPct;
            public long ExpiryTs, TriggerTs;
            public bool DemoOnly;
        }

        private List<Sig> ParseSignals(string body)
        {
            if (string.IsNullOrEmpty(body)) return null;
            var a = body.IndexOf("\"signals\"", StringComparison.Ordinal);
            if (a < 0) return null;
            a = body.IndexOf('[', a); if (a < 0) return null;
            var e = FindMatchingBracket(body, a); if (e < 0) return null;
            var arr = body.Substring(a + 1, e - a - 1);
            var outp = new List<Sig>();
            int pos = 0;
            while (pos < arr.Length)
            {
                var os = arr.IndexOf('{', pos); if (os < 0) break;
                var oe = FindMatchingBracket(arr, os); if (oe < 0) break;
                var o = arr.Substring(os, oe - os + 1);
                outp.Add(new Sig
                {
                    Id = JsonStr(o, "id"), Pair = JsonStr(o, "pair"), State = JsonStr(o, "state"),
                    Dir = JsonStr(o, "dir"), Strategy = JsonStr(o, "strategy"),
                    Stop = JsonNum(o, "stop"), Rr = JsonNum(o, "rr"), RefEntry = JsonNum(o, "ref_entry"),
                    ExpiryTs = (long)JsonNum(o, "expiry_ts"), TriggerTs = (long)JsonNum(o, "trigger_ts"),
                    DemoOnly = JsonBool(o, "demo_only"), EntryMode = JsonStr(o, "entry_mode"),
                    Regime = NormRegime(JsonStr(o, "regime")), RiskMult = JsonNum(o, "risk_mult"),
                    // r_pct = per-signal risk FRACTION (1.0 normally; 0.333 for each of gbreak/gtrend's
                    // three scaled legs). Without honouring it the 3 legs each size at full risk = 3x the
                    // intended exposure on gold. Missing => 0 from JsonNum, treated as 1.0 at use sites.
                    RPct = JsonNum(o, "r_pct"),
                });
                pos = oe + 1;
            }
            return outp;
        }

        // The feed emits "regime":null for every non-cam_rev signal; the naive JsonStr parser then
        // returns the NEXT key ("risk_mult") instead of an empty string. Accept only the two real
        // values so a null never leaks a bogus regime onto an execution row.
        private static string NormRegime(string r) => (r == "strong" || r == "range") ? r : "";

        private static string JsonStr(string obj, string key)
        {
            var p = obj.IndexOf("\"" + key + "\"", StringComparison.Ordinal); if (p < 0) return "";
            var c = obj.IndexOf(':', p); if (c < 0) return "";
            var q1 = obj.IndexOf('"', c); if (q1 < 0) return "";
            var q2 = obj.IndexOf('"', q1 + 1); if (q2 < 0) return "";
            return obj.Substring(q1 + 1, q2 - q1 - 1);
        }
        private static bool JsonBool(string obj, string key)
        {
            var p = obj.IndexOf("\"" + key + "\"", StringComparison.Ordinal); if (p < 0) return false;
            var c = obj.IndexOf(':', p); if (c < 0) return false;
            return obj.Substring(c + 1).TrimStart().StartsWith("true", StringComparison.OrdinalIgnoreCase);
        }
        private static double JsonNum(string obj, string key)
        {
            var p = obj.IndexOf("\"" + key + "\"", StringComparison.Ordinal); if (p < 0) return 0;
            var c = obj.IndexOf(':', p); if (c < 0) return 0;
            var s = c + 1; while (s < obj.Length && char.IsWhiteSpace(obj[s])) s++;
            if (s >= obj.Length || obj[s] == '"') return 0;
            var en = s;
            while (en < obj.Length) { var ch = obj[en]; if (!(char.IsDigit(ch) || ch == '.' || ch == '-' || ch == 'e' || ch == 'E' || ch == '+')) break; en++; }
            if (en <= s) return 0;
            return double.TryParse(obj.Substring(s, en - s), System.Globalization.NumberStyles.Float,
                                   System.Globalization.CultureInfo.InvariantCulture, out var v) ? v : 0;
        }
        private static int FindMatchingBracket(string s, int openIdx)
        {
            var open = s[openIdx]; var close = open == '[' ? ']' : '}';
            int depth = 0; bool inStr = false;
            for (int i = openIdx; i < s.Length; i++)
            {
                var c = s[i];
                if (c == '"' && (i == 0 || s[i - 1] != '\\')) inStr = !inStr;
                if (inStr) continue;
                if (c == open) depth++;
                else if (c == close) { depth--; if (depth == 0) return i; }
            }
            return -1;
        }
    }
}
