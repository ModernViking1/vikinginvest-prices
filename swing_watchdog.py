"""Swing-bot liveness watchdog — Telegram alert when the swing cBot goes silent mid-session.

The swing cBot can zombie after a broker/data disconnect (shows "running" but stops polling — no
logs, no orders, no user-stop line), as happened 2026-09-23. This catches it fast: if, during
session hours (07-22 UTC), the swing feed has been silent for > SWING_STALE_MIN while the intraday
feed is still fresh (proving the market — and the account — is active, so it's not a lull), it fires
one Telegram alert; and one "recovered" message when swing publishes again. State-deduped so it
never spams. Fail-open. Interim measure until the cBot heartbeat lands (see VPS_SETUP.md).

Env: TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID
"""
import json
import os
import urllib.parse
import urllib.request
from datetime import datetime, timezone

SWING = "swing-executions.json"
INTRA = "executions.json"
STATE = "swing-watchdog-state.json"
SESS_OPEN, SESS_CLOSE = 7, 22          # UTC session (matches the swing feed)
SWING_STALE_MIN = 90                    # swing silent longer than this ...
INTRADAY_FRESH_MIN = 90                 # ... while intraday published within this = swing-specific outage
# Whole-terminal fallback: both bots run in the SAME cTrader terminal, so a disconnect/zombie kills
# BOTH — and the swing-specific rule above stays silent (intraday isn't "fresh"). During core weekday
# hours a dual silence this long is a near-certain terminal outage, not a market lull.
CORE_OPEN, CORE_CLOSE = 8, 20           # peak London+NY hours (UTC)
DUAL_STALE_MIN = 150                    # BOTH feeds silent longer than this in core hours = terminal down
HEARTBEAT_STALE_MIN = 25                # cBot pings every ~10 min; no ping this long = bot stopped (definitive)
# Escalation (not flapping): one STOPPED alert per outage, ONE "still down" reminder if it drags on,
# and an all-clear only once recovery has HELD — a single late-then-recovered heartbeat no longer
# toggles the state back and forth (the cause of the Telegram spam).
RECOVER_CONFIRM_MIN = 20                 # must stay healthy this long before the "back up" all-clear
ESCALATE_MIN = 60                        # still down this long after the first alert = one reminder ping
REMIND_EVERY_MIN = 180                    # after that, re-ping this often while still down IN SESSION, so a
                                         # STOPPED/escalation alert missed overnight re-surfaces — notably
                                         # one ping at session re-open if the bot is still down at 07:00Z.
# Equity MT5 bridge liveness (independent book). The bridge pings every ~15 min while it + MT5 are up.
EQ_STATE = "equity-watchdog-state.json"
EQUITY_HB_STALE_MIN = 40                 # no bridge heartbeat this long (in equity hours) = bridge/MT5 down
EQ_OPEN, EQ_CLOSE = 7, 21                # equity session window (UTC) — DE/UK/US cash hours; quiet overnight
# Placement-stall (heartbeat-BLIND) detector. The heartbeat above proves the ping thread is alive, but
# it has gone green through several stalls where the cBot's poll/placement loop read a STALE cached feed
# (jsdelivr) and placed nothing for hours. Catch it from the data: in session, if the feed holds live
# actionable signals that have been available > STALL_GRACE_MIN yet the cBot has PLACED nothing for
# STALL_MIN, the placement path is dead regardless of the heartbeat.
SWING_FEED = "swing-signals.json"
STALL_STATE = "swing-stall-state.json"
STALL_MIN = 25            # cBot has placed NOTHING for this long ...
STALL_GRACE_MIN = 20      # ... while >=1 actionable signal has been live at least this long (unplaced)


def _wf_last_run_age_min(wf):
    """Minutes since workflow `wf`'s last run (its heartbeat record). None when unavailable
    (no token, or no runs yet — e.g. before the emitter ships its first heartbeat)."""
    tok = os.environ.get("GITHUB_TOKEN"); repo = os.environ.get("GITHUB_REPOSITORY")
    if not tok or not repo:
        return None
    url = f"https://api.github.com/repos/{repo}/actions/workflows/{wf}/runs?per_page=1"
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {tok}",
                                "Accept": "application/vnd.github+json", "User-Agent": "viking-watchdog"})
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            runs = json.load(r).get("workflow_runs") or []
        if not runs:
            return None
        dt = datetime.fromisoformat(str(runs[0]["created_at"]).replace("Z", "+00:00"))
        return (datetime.now(timezone.utc) - dt).total_seconds() / 60.0
    except Exception:
        return None


def _heartbeat_age_min():
    return _wf_last_run_age_min("heartbeat.yml")


def _escalate(st, down, recov, nowt, msg_down, msg_still_fn, msg_up):
    """Shared de-flapped state machine: one down-alert, one 'still down' reminder after ESCALATE_MIN,
    one all-clear once recovery HELD for RECOVER_CONFIRM_MIN. Mutates and returns (st, msg_or_None)."""
    msg = None
    if down:
        if not st.get("alerted"):
            msg = msg_down
            st.update(alerted=True, down_since=nowt, escalated=False, recovering_since=None)
        else:
            st["recovering_since"] = None
            ds = st.get("down_since")
            if ds is None:
                ds = nowt
            if not st.get("escalated") and (nowt - ds) >= ESCALATE_MIN * 60:
                msg = msg_still_fn((nowt - ds) / 60.0); st["escalated"] = True
            st["down_since"] = ds
    elif st.get("alerted"):
        if recov:
            rs = st.get("recovering_since")
            if rs is None:
                rs = nowt
            if (nowt - rs) >= RECOVER_CONFIRM_MIN * 60:
                msg = msg_up
                st.update(alerted=False, down_since=None, escalated=False, recovering_since=None)
            else:
                st["recovering_since"] = rs
        else:
            st["recovering_since"] = None
    return st, msg


def _latest_ts(fn):
    try:
        d = json.load(open(fn))
        ex = d.get("executions") or d.get("rows") or (d if isinstance(d, list) else [])
        best = 0.0
        for e in ex:
            if not isinstance(e, dict):
                continue
            t = e.get("ts")
            if isinstance(t, (int, float)):
                t = t / 1000.0 if t > 1e11 else t
                best = max(best, t)
        return best
    except Exception:
        return 0.0


def _tg(text):
    tok = os.environ.get("TELEGRAM_BOT_TOKEN"); chat = os.environ.get("TELEGRAM_CHAT_ID")
    if not tok or not chat:
        print("no telegram creds; would send:\n" + text); return
    data = urllib.parse.urlencode({"chat_id": chat, "text": text, "parse_mode": "HTML",
                                   "disable_web_page_preview": "true"}).encode()
    try:
        urllib.request.urlopen(f"https://api.telegram.org/bot{tok}/sendMessage", data=data, timeout=10)
        print("watchdog alert sent")
    except Exception as e:
        print(f"::warning::telegram send failed: {e}")


def _placement_stall(nowt):
    """Heartbeat-blind stall check. Returns (stalled, n_unplaced, last_placed_age_min, sample).

    stalled == the published feed holds >=1 LIVE actionable signal (triggered, not demo_only, not
    expired) that has been available > STALL_GRACE_MIN and has NO 'placed' execution for its id,
    AND the cBot has placed nothing for > STALL_MIN. Feed `id` and execution `signal_id` share the
    exact `strategy:pair:trigger_ts` format, so matching is direct. Fail-open (no false alert on a
    read error). A signal the cBot correctly skips (dupe/max-concurrent) is a rare, bounded false
    positive — acceptable against missing a multi-hour silent stall."""
    try:
        feed = json.load(open(SWING_FEED)).get("signals", [])
    except Exception:
        return False, 0, None, ""
    try:
        ex = json.load(open(SWING)).get("executions", [])
    except Exception:
        ex = []
    def et(r):
        v = r.get("ts") or 0
        return v / 1000.0 if v > 1e11 else v
    placed_ids = {r.get("signal_id") for r in ex if r.get("event") == "placed"}
    placed_ts = [et(r) for r in ex if r.get("event") == "placed" and et(r)]
    last_placed_age = (nowt - max(placed_ts)) / 60.0 if placed_ts else 1e9
    unplaced = []
    for s in feed:
        if s.get("state") != "triggered" or s.get("demo_only"):
            continue
        if (s.get("expiry_ts") or 0) <= nowt:
            continue
        trig = s.get("trigger_ts") or 0
        if trig and (nowt - trig) / 60.0 < STALL_GRACE_MIN:
            continue                                  # too fresh — give the cBot time to place
        if s.get("id") in placed_ids:
            continue                                  # already placed (resting limit) — healthy
        unplaced.append(s)
    stalled = bool(unplaced) and last_placed_age > STALL_MIN
    sample = ", ".join("%s %s" % (s.get("strategy"), str(s.get("pair")).upper()) for s in unplaced[:4])
    return stalled, len(unplaced), last_placed_age, sample


def main():
    now = datetime.now(timezone.utc); nowt = now.timestamp()
    try:
        st = json.load(open(STATE))
    except Exception:
        st = {"alerted": False, "last_swing_ts": 0, "updated": None}

    swing = _latest_ts(SWING); intra = _latest_ts(INTRA)
    swing_min = (nowt - swing) / 60.0 if swing else 1e9
    intra_min = (nowt - intra) / 60.0 if intra else 1e9
    in_session = SESS_OPEN <= now.hour < SESS_CLOSE
    f = lambda t: datetime.fromtimestamp(t, timezone.utc).strftime("%H:%MZ") if t else "never"

    hb_min = _heartbeat_age_min()          # None if unavailable (no token / API error / no runs yet)
    hb_avail = hb_min is not None
    hb_fresh = hb_avail and hb_min <= HEARTBEAT_STALE_MIN
    hb_down = hb_avail and in_session and hb_min > HEARTBEAT_STALE_MIN
    # The heartbeat is DEFINITIVE liveness (the cBot pings every ~10 min while its poll thread is
    # alive). When it's available, trust ONLY it: the silence-based heuristics below are false-
    # positive-prone — a quiet session legitimately has no fills for >90 min while the bot is fine —
    # and exist only as a fallback for when the heartbeat can't be read (pre-heartbeat build / API
    # blip). This matters now the watchdog runs every ~5 min inline: without it, quiet spells would
    # spam a false "cBot DOWN".
    if hb_avail:
        swing_specific = both_down = False
        down = hb_down
    else:
        swing_specific = in_session and swing_min > SWING_STALE_MIN and intra_min < INTRADAY_FRESH_MIN
        both_down = (now.weekday() < 5 and CORE_OPEN <= now.hour < CORE_CLOSE
                    and swing_min > DUAL_STALE_MIN and intra_min > DUAL_STALE_MIN)
        down = swing_specific or both_down
    stamp = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    # Recovery signal this tick: a fresh heartbeat (preferred) or, without heartbeat, a NEW swing row.
    recov_signal = hb_fresh if hb_avail else bool(swing and swing > st.get("last_swing_ts", 0))

    if down:
        if not st.get("alerted"):
            # DOWN transition — the one and only STOPPED alert for this outage.
            if hb_down:
                msg = (f"🔴 <b>Swing cBot STOPPED</b>\nNo heartbeat for <b>{hb_min:.0f} min</b> — the poll thread "
                       f"is dead (zombie/disconnect). Restart cTrader + the VikingSwingBridge instance and "
                       f"re-enter the Publish params.")
            elif both_down:
                msg = (f"🔴 <b>Both cBots silent — cTrader likely DOWN</b>\nNo swing ({swing_min:.0f} min, last "
                       f"{f(swing)}) AND no intraday ({intra_min:.0f} min, last {f(intra)}) — a whole-terminal "
                       f"zombie/disconnect. Restart cTrader + both cBots and re-enter the Publish params.")
            else:
                msg = (f"🟠 <b>Swing cBot may be DOWN</b>\nNo swing execution for <b>{swing_min:.0f} min</b> "
                       f"(last {f(swing)}) while intraday is live (last {f(intra)}).\nLikely a zombie-after-disconnect "
                       f"— restart the VikingSwingBridge instance and re-enter the Publish params.")
            _tg(msg)
            st = {"alerted": True, "down_since": nowt, "escalated": False,
                  "recovering_since": None, "last_reminder_ts": nowt,
                  "last_swing_ts": swing, "updated": stamp}
        else:
            # Still down. One escalation reminder after ESCALATE_MIN, then a recurring re-ping every
            # REMIND_EVERY_MIN while the outage persists IN SESSION — so a STOPPED/escalation alert
            # missed overnight re-surfaces (notably one ping at session re-open if still down). The
            # `down` branch is only reached in session (hb_down requires in_session), so overnight is
            # silent by construction; the re-ping lands on the first in-session tick after the gap.
            st["recovering_since"] = None
            ds = st.get("down_since") or nowt
            lr = st.get("last_reminder_ts") or ds
            if not st.get("escalated") and (nowt - ds) >= ESCALATE_MIN * 60:
                _tg(f"🔴 <b>Swing cBot STILL DOWN</b>\n<b>{(nowt - ds) / 60:.0f} min</b> with no recovery. "
                    f"The restart hasn't taken — check cTrader is connected and the VikingSwingBridge instance "
                    f"is running (Publish params re-entered).")
                st["escalated"] = True; lr = nowt
            elif st.get("escalated") and in_session and (nowt - lr) >= REMIND_EVERY_MIN * 60:
                _tg(f"🔴 <b>Swing cBot STILL DOWN</b>\n<b>{(nowt - ds) / 3600:.1f}h</b> since it stopped "
                    f"(last activity {f(st.get('last_swing_ts') or swing)}). Restart cTrader + the "
                    f"VikingSwingBridge instance and re-enter the Publish params.")
                lr = nowt
            st["down_since"] = ds; st["last_reminder_ts"] = lr
            st["last_swing_ts"] = swing; st["updated"] = stamp
    else:
        if st.get("alerted"):
            # Healthy now, but confirm it HOLDS before the all-clear (kills the flap).
            if recov_signal:
                rs = st.get("recovering_since") or nowt
                if (nowt - rs) >= RECOVER_CONFIRM_MIN * 60:
                    _tg(f"🟢 <b>Swing cBot back up</b>\nPublishing resumed and held {RECOVER_CONFIRM_MIN} min "
                        f"(row at {f(swing)}).")
                    st = {"alerted": False, "down_since": None, "escalated": False,
                          "recovering_since": None, "last_swing_ts": swing, "updated": stamp}
                else:
                    st["recovering_since"] = rs
                    st["last_swing_ts"] = swing; st["updated"] = stamp
            else:
                st["recovering_since"] = None
                st["last_swing_ts"] = swing; st["updated"] = stamp
        else:
            st["recovering_since"] = None
            st["last_swing_ts"] = swing; st["updated"] = stamp
            print(f"ok — swing {swing_min:.0f}m (last {f(swing)}) intraday {intra_min:.0f}m "
                  f"session={in_session} alerted=False")

    with open(STATE, "w") as fh:
        json.dump(st, fh, indent=1)

    # ── Equity MT5 bridge liveness (independent of the cTrader books) ──────────────
    try:
        eq_hb = _wf_last_run_age_min("equity-heartbeat.yml")   # None until the bridge ships a heartbeat
        if eq_hb is not None:
            try:
                eqst = json.load(open(EQ_STATE))
            except Exception:
                eqst = {}
            eq_in_sess = now.weekday() < 5 and EQ_OPEN <= now.hour < EQ_CLOSE
            eq_down = eq_in_sess and eq_hb > EQUITY_HB_STALE_MIN
            eq_recov = eq_hb <= EQUITY_HB_STALE_MIN
            eqst, m = _escalate(
                eqst, eq_down, eq_recov, nowt,
                msg_down=(f"🔴 <b>MT5 equity bridge STOPPED</b>\nNo heartbeat for <b>{eq_hb:.0f} min</b> — "
                          f"equity_bridge.py has stalled or MT5 is down. Check the bridge console and that MT5 "
                          f"is open, logged in, and AutoTrading is on."),
                msg_still_fn=lambda mins: (f"🔴 <b>MT5 equity bridge STILL DOWN</b>\n<b>{mins:.0f} min</b> with no "
                          f"heartbeat. Restart equity_bridge.py and confirm MT5 is connected."),
                msg_up=(f"🟢 <b>MT5 equity bridge back up</b>\nHeartbeat resumed and held {RECOVER_CONFIRM_MIN} min."))
            if m:
                _tg(m)
            eqst["updated"] = now.strftime("%Y-%m-%dT%H:%M:%SZ")
            with open(EQ_STATE, "w") as fh:
                json.dump(eqst, fh, indent=1)
            print(f"equity bridge hb {eq_hb:.0f}m session={eq_in_sess} alerted={eqst.get('alerted')}")
    except Exception as e:
        print(f"equity watchdog skipped: {e}")

    # ── Swing cBot PLACEMENT stall (heartbeat-blind) — ALERTING DISABLED 2026-12-02 ──
    # The CI-side heuristic false-fired: it inferred a stall from "live unplaced signals + no
    # placement in STALL_MIN", but unplaced signals almost always exist (open positions, dedup
    # skips the cBot makes silently, dead/expired limits) and a healthy cBot routinely has 25-40m
    # placement gaps — so it alerted during normal operation (the 2026-12-02 12:36 false "STILL
    # NOT PLACING" while NZDUSD had just filled). A skip emits no event, and cam_rev trigger_ts is
    # always old vs publish time, so it can't be tuned reliably from the data alone. Superseded by
    # the cBot-reported feed-freshness check (the recompile adds the feed it last read to its
    # heartbeat; the watchdog alerts when that lags GitHub — unambiguous, no skip false positives).
    # Kept as a SILENT diagnostic (logged, never sent) until that lands.
    STALL_ALERT_ENABLED = False
    try:
        in_sess = SESS_OPEN <= now.hour < SESS_CLOSE
        stalled, n_unplaced, last_age, sample = _placement_stall(nowt)
        age_txt = "never" if (last_age is None or last_age > 1e6) else f"{last_age:.0f} min ago"
        if STALL_ALERT_ENABLED:
            try:
                sst = json.load(open(STALL_STATE))
            except Exception:
                sst = {}
            sst, m = _escalate(
                sst, in_sess and stalled, not stalled, nowt,
                msg_down=(f"🟠 <b>Swing cBot NOT PLACING</b> (heartbeat still green)\n<b>{n_unplaced}</b> live "
                          f"signal(s) unplaced — last order placed <b>{age_txt}</b>. Restart the VikingSwingBridge "
                          f"instance.\nWaiting: {sample}"),
                msg_still_fn=lambda mins: (f"🟠 <b>Swing cBot STILL NOT PLACING</b>\n<b>{mins:.0f} min</b> and still "
                          f"no placements. Restart cTrader + the VikingSwingBridge instance."),
                msg_up=(f"🟢 <b>Swing cBot placing again</b>\nThe placement stall cleared."))
            if m:
                _tg(m)
            sst["updated"] = now.strftime("%Y-%m-%dT%H:%M:%SZ")
            with open(STALL_STATE, "w") as fh:
                json.dump(sst, fh, indent=1)
        else:
            # Disabled: clear any lingering alert state so it doesn't re-fire if re-enabled, and log only.
            with open(STALL_STATE, "w") as fh:
                json.dump({"alerted": False, "disabled": True,
                           "updated": now.strftime("%Y-%m-%dT%H:%M:%SZ")}, fh, indent=1)
        print(f"placement-stall (alert={'on' if STALL_ALERT_ENABLED else 'OFF'}): stalled={stalled} "
              f"n_unplaced={n_unplaced} last_placed={age_txt} session={in_sess}")
    except Exception as e:
        print(f"placement-stall check skipped: {e}")
    return 0


if __name__ == "__main__":
    main()
