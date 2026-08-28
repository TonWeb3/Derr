"""DERIV Touch/No Touch bot — breakout-probability strategy on Deriv synthetic indices
(R_100 / R_75).

Ported from the "Breakout Probability (Expo)" Pine indicator (Zeiierman, CC BY-NC-SA
4.0) — the indicator's own math is unchanged (BREAKOUT_LEVELS distances spaced by
BREAKOUT_PCT_STEP, tracked exactly like the Pine script's per-level Score() calls). The
bot's TRADE PICK is level 0 only — the "currently running" level (the previous closed
candle's own high/low, zero distance offset). At level 0 the two sides are always
complementary; whichever has the HIGHER historical probability is the "touch zone" (an
ONETOUCH candidate at the previous candle's high or low); the other is the "no touch
zone" (a NOTOUCH candidate). Both are priced live on Deriv; by default the bot enters
whichever pays more, or both when ENTER_BOTH_SIGNALS is on.

The candle timeframe IS the trade window: a candle closes -> its colour + high/low seed
this window's zones -> the window's remaining time becomes the contract's expiry. Deriv's
Touch/No Touch minimum duration is 2 minutes (verified live) — a 1-minute timeframe will
seed the stats but can never actually place a trade, since its own window never has 2
minutes left in it.

demo/live only — both authorize with a Deriv token and use the ACCOUNT balance (demo =
virtual money = Deriv's own paper trading). Every trade is a real Deriv contract; there is
no local fake balance. Without a token the bot still streams prices and grows the
breakout stats, but can't place contracts.
"""
import asyncio
import json
import os
import time
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates

from bot.config import settings, SUPPORTED_SYMBOLS, SUPPORTED_TIMEFRAMES
import bot.breakout as breakout
import bot.utils as utils
from bot.deriv_ws import DerivClient, MIN_BARRIER_PIPS, MIN_TOUCH_DURATION_MIN

SEED_CANDLE_COUNT = 5000  # Deriv per-request candle cap; matches the Pine indicator's max_bars_back


@asynccontextmanager
async def lifespan(app: FastAPI):
    load_state()
    # start the Deriv connection first, wait for it, THEN seed candles (seed needs the WS)
    deriv_task = asyncio.create_task(deriv.start())
    for _ in range(50):
        if deriv.connected:
            break
        await asyncio.sleep(0.2)
    await seed_candles()
    tasks = [deriv_task, asyncio.create_task(update_loop())]
    yield
    deriv.close()
    for t in tasks:
        t.cancel()
    for t in tasks:
        try:
            await asyncio.wait_for(t, timeout=5)
        except BaseException:
            pass


app = FastAPI(title="Deriv Touch/No Touch (Breakout Probability)", lifespan=lifespan)
templates = Jinja2Templates(directory="templates")

deriv = DerivClient(settings.DERIV_APP_ID, settings.DERIV_TOKEN, settings.SYMBOL,
                    mode=settings.MODE)

# Candles at TIMEFRAME_MINUTES granularity — each candle IS a trade window.
candles: List[Dict[str, Any]] = []
stats = breakout.BreakoutStats(settings.BREAKOUT_LEVELS)

state = {
    "latest_data": {},
    "last_update_ts": 0,
    "balance": None,             # from the Deriv account (None until authorized)
    "active_trades": [],
    "trade_history": [],
    "logs": [],
    "running": False,            # trading off until Start is pressed
    "entered_markets": [],       # windows already attempted (one attempt per window)
    "backtest_wins": 0,          # Pine's Backtest(): would the touch-zone pick have hit?
    "backtest_losses": 0,
}


def log_message(msg: str):
    line = f"[{datetime.now().strftime('%H:%M:%S')}] {msg}"
    print(line)
    state["logs"].append(line)
    if len(state["logs"]) > 100:
        state["logs"].pop(0)


def save_state():
    try:
        with open("state_data.json", "w") as f:
            json.dump({"active_trades": state["active_trades"],
                       "trade_history": state["trade_history"],
                       "entered_markets": state["entered_markets"]}, f, indent=2)
    except Exception as e:
        print(f"save_state error: {e}")


def load_state():
    try:
        if os.path.exists("state_data.json"):
            with open("state_data.json") as f:
                d = json.load(f)
            state["active_trades"] = d.get("active_trades", [])
            state["trade_history"] = d.get("trade_history", [])
            state["entered_markets"] = d.get("entered_markets", [])
            log_message("State loaded")
    except Exception as e:
        print(f"load_state error: {e}")


def can_trade():
    """Trading is allowed only when connected to the account whose type matches MODE
    (demo->demo account, live->real). The client picks the account by MODE, so demo mode
    physically can't fire a real-money trade. Migration must be complete."""
    if not (settings.DERIV_APP_ID and settings.DERIV_TOKEN):
        return False, "no_token"
    if not deriv.authorized:
        return False, "not_authorized"
    if deriv.account_type is None:
        return False, "account_unknown"
    want = "demo" if settings.MODE == "demo" else "real"
    if deriv.account_type != want:
        return False, f"no_{want}_account"
    if deriv.migration_status and deriv.migration_status != "complete":
        return False, "migration_pending"
    return True, "ok"


def window_timing() -> Dict[str, float]:
    wms = settings.TIMEFRAME_MINUTES * 60_000
    now_ms = time.time() * 1000
    start = (now_ms // wms) * wms
    end = start + wms
    return {"startMs": start, "endMs": end,
            "elapsedMinutes": (now_ms - start) / 60_000,
            "remainingMinutes": (end - now_ms) / 60_000}


def update_candles(spot: float) -> bool:
    """Fold the latest spot into the forming candle; roll to a new one on each
    TIMEFRAME_MINUTES boundary (the candle boundary IS the window boundary). Returns True
    the instant a candle just closed, so the caller can grow the breakout stats."""
    if spot is None:
        return False
    wms = settings.TIMEFRAME_MINUTES * 60_000
    bucket = int(time.time() * 1000 // wms) * wms
    if candles and candles[-1]["openTime"] == bucket:
        c = candles[-1]
        c["close"] = spot
        c["high"] = max(c["high"], spot)
        c["low"] = min(c["low"], spot)
        return False
    rolled = bool(candles)
    candles.append({"openTime": bucket, "open": spot, "high": spot, "low": spot,
                    "close": spot, "closeTime": bucket + wms - 1})
    if len(candles) > 5000:
        candles.pop(0)
    return rolled


_seeded_symbol: Optional[str] = None
_seeded_timeframe: Optional[int] = None


async def seed_candles():
    """Backfill the candle buffer + rebuild the breakout stats from Deriv history. Records
    which symbol/timeframe were seeded so the update loop only retries until it works, and
    re-seeds after a symbol or timeframe change."""
    global candles, stats, _seeded_symbol, _seeded_timeframe
    granularity = settings.TIMEFRAME_MINUTES * 60
    seed = await deriv.fetch_seed_candles(SEED_CANDLE_COUNT, granularity)
    if seed:
        candles = seed
        stats, wins, losses = breakout.seed_from_candles(candles, settings.BREAKOUT_LEVELS, settings.BREAKOUT_PCT_STEP)
        state["backtest_wins"], state["backtest_losses"] = wins, losses
        _seeded_symbol = settings.SYMBOL
        _seeded_timeframe = settings.TIMEFRAME_MINUTES
        log_message(f"Seeded {len(seed)}x {settings.TIMEFRAME_MINUTES}m candles + breakout stats "
                    f"for {settings.SYMBOL} ({wins}W/{losses}L touch backtest)")
        return True
    log_message("Candle seed pending — retrying once connected")
    return False


def _mark_entered(window_id):
    wid = str(window_id)
    if wid not in state["entered_markets"]:
        state["entered_markets"].append(wid)
        if len(state["entered_markets"]) > 100:
            state["entered_markets"].pop(0)


def _backtest_summary():
    """Pine's WIN/LOSS/Profitability stat panel: touch-zone pick accuracy, seeded from
    history and grown live every window close."""
    w, l = state["backtest_wins"], state["backtest_losses"]
    total = w + l
    return {"wins": w, "losses": l,
            "profitability": round(w / total * 100, 2) if total else None}


def _stake_amount():
    bal = state["balance"]
    if bal is None or bal <= 0:
        return None
    amt = (settings.RISK_VALUE / 100.0 * bal) if settings.RISK_TYPE == "percent" else float(settings.RISK_VALUE)
    return max(0.35, round(amt, 2))  # Deriv min stake ~0.35


async def price_candidates(prev_bar: Dict[str, Any], spot: float, end_ts: int, stake: float):
    """Pick the touch zone (highest historical %) and no-touch zone (lowest %) for this
    window and try to price both on Deriv. Always returns BOTH zones (for display), each
    tagged `priced: bool` — a zone stays un-priced (no ask/payout) when its barrier falls
    inside Deriv's minimum distance from spot, or Deriv rejects it, but is never dropped
    from the result. Returns (zones, color)."""
    touch_zone, notouch_zone, color = breakout.pick_zones(prev_bar, spot, stats)
    zones = []
    if touch_zone is not None:
        zones.append({"type": "ONETOUCH", "priced": False, **touch_zone})
    if notouch_zone is not None:
        zones.append({"type": "NOTOUCH", "priced": False, **notouch_zone})
    if not zones:
        return [], color

    min_dist = MIN_BARRIER_PIPS * (10 ** -deriv.pip_size)
    priceable, tasks = [], []
    for cnd in zones:
        dist = cnd["target"] - spot
        cnd["distance"] = dist
        cnd["barrier"] = deriv.format_relative_barrier(dist)
        if abs(dist) < min_dist:
            continue
        priceable.append(cnd)
        tasks.append(deriv.get_proposal(cnd["type"], cnd["barrier"], end_ts, stake))
    if tasks:
        results = await asyncio.gather(*tasks)
        for cnd, r in zip(priceable, results):
            if r.get("ok") and r.get("ask_price") and r.get("payout"):
                cnd["ask_price"] = r["ask_price"]
                cnd["payout"] = r["payout"]
                cnd["implied"] = r["ask_price"] / r["payout"]
                cnd["priced"] = True
    return zones, color


async def _open_position(cnd: Dict[str, Any], window_id, end_ts: int, stake: float):
    """Re-price `cnd` fresh right before buying — recomputing the barrier from the
    CURRENT spot rather than reusing the display-tick barrier string. The barrier is a
    RELATIVE offset from spot; reusing a stale offset resolves against a LATER spot when
    Deriv processes the request, drifting the absolute barrier off `cnd["target"]` (the
    previous candle's own high/low) by however much price moved in between. Deriv's
    proposal response also reports the spot it actually quoted against — if that still
    drifted from ours enough to matter, correct once more before buying."""
    live_spot = deriv.get_last().get("price")
    if not live_spot:
        return "no_spot"
    barrier = deriv.format_relative_barrier(cnd["target"] - live_spot)
    prop = await deriv.get_proposal(cnd["type"], barrier, end_ts, stake)
    if not prop.get("ok") or not prop.get("ask_price") or not prop.get("payout"):
        return f"proposal_err:{prop.get('error')}"
    quote_spot = prop.get("spot")
    if quote_spot and abs(quote_spot - live_spot) >= (10 ** -deriv.pip_size):
        barrier = deriv.format_relative_barrier(cnd["target"] - quote_spot)
        prop = await deriv.get_proposal(cnd["type"], barrier, end_ts, stake)
        if not prop.get("ok") or not prop.get("ask_price") or not prop.get("payout"):
            return f"proposal_err:{prop.get('error')}"
    result = await deriv.buy(prop["id"], prop["ask_price"])
    if not result.get("ok"):
        log_message(f"BUY failed ({cnd['type']} L{cnd['level']}/{cnd['side']}): {result.get('error')}")
        return "buy_failed"
    contract_id = result.get("contract_id")

    # Deriv resolves the relative barrier against the contract's REAL entry spot — the
    # first tick at/after the contract's actual start, which lands a couple of seconds
    # (and a tick or two of price movement) after our own proposal quote above. Pull the
    # actual resolved barrier/entry_spot Deriv locked in rather than trusting our pre-buy
    # guess, so the recorded trade — and the drift it reveals — is honest.
    actual_barrier, actual_entry_spot, drift = None, None, None
    st = await deriv.contract_status(contract_id)
    if st.get("ok"):
        actual_barrier = st.get("barrier")
        actual_entry_spot = st.get("entry_spot")
        if actual_barrier is not None:
            drift = actual_barrier - cnd["target"]

    trade = {
        "market_id": str(window_id), "market_slug": f"{settings.SYMBOL}-{int(window_id)}",
        "contract_type": cnd["type"], "level": cnd["level"], "side": cnd["side"],
        "barrier": barrier, "target_price": cnd["target"],
        "entry_spot": actual_entry_spot if actual_entry_spot is not None else (quote_spot or live_spot),
        "actual_barrier": actual_barrier, "barrier_drift": drift,
        "hist_prob": cnd["hist_prob"], "implied": cnd.get("implied"),
        "stake": stake, "payout": result.get("payout"), "contract_id": contract_id,
        "entry_time": datetime.now().isoformat(), "end_ts": end_ts,
        "status": "OPEN", "profit_loss": None, "mode": settings.MODE,
    }
    state["active_trades"].append(trade)
    _mark_entered(window_id)
    save_state()
    drift_note = f" [drift {drift:+.3f} vs target {cnd['target']:.3f}]" if drift is not None else ""
    log_message(f"BUY {cnd['type']} L{cnd['level']}/{cnd['side']} ({barrier}) "
                f"stake ${stake:.2f} payout ${result.get('payout')} "
                f"(contract {contract_id}){drift_note}")
    return "entered"


async def settle_trades():
    """Poll each open contract; when Deriv marks it sold, book the profit to history.
    Balance updates itself via the Deriv balance subscription."""
    remaining = []
    changed = False
    for t in state["active_trades"]:
        cid = t.get("contract_id")
        if not cid:
            remaining.append(t)
            continue
        st = await deriv.contract_status(cid)
        if not st.get("ok"):
            remaining.append(t)
            continue
        if st.get("is_sold"):
            t["status"] = "WON" if (st.get("profit") or 0) > 0 else "LOST"
            t["profit_loss"] = st.get("profit")
            t["sell_price"] = st.get("sell_price")
            t["exit_time"] = datetime.now().isoformat()
            state["trade_history"].append(t)
            changed = True
            tag = "WIN" if t["status"] == "WON" else "LOSS"
            log_message(f"{tag}: {t['contract_type']} L{t['level']}/{t['side']} settled "
                        f"(P/L ${t['profit_loss']:.2f})")
        else:
            t["live_pl"] = st.get("profit")
            t["live_bid"] = st.get("bid_price")
            remaining.append(t)
    state["active_trades"] = remaining
    if changed:
        save_state()


async def update_loop():
    csv_header = ["timestamp", "window_id", "elapsed_min", "remaining_min", "color",
                  "touch_prob", "notouch_prob", "chosen_type", "chosen_level", "chosen_side",
                  "chosen_implied", "chosen_payout", "exec_result"]
    while True:
        try:
            # seed the candle buffer + stats as soon as the WS is up (retries until it
            # works); re-seeds after a symbol or timeframe change too.
            if deriv.connected and (_seeded_symbol != settings.SYMBOL
                                    or _seeded_timeframe != settings.TIMEFRAME_MINUTES):
                await seed_candles()

            spot = deriv.get_last().get("price")
            just_closed = update_candles(spot)
            state["balance"] = deriv.balance

            # On rollover, candles[-1] is the brand-new (single-tick, not-yet-closed) bar
            # that update_candles() just appended — testing IT would check "did this
            # window's first tick already break out" instead of "did the window that just
            # closed break out vs the one before it". The pair to test is the newly
            # CLOSED bar (candles[-2]) against the one before it (candles[-3]).
            if just_closed and len(candles) >= 3:
                # Grade the touch-zone pick BEFORE updating stats with this same pair
                # (Pine's WIN/LOSS/Profitability panel, ported causally — see grade_touch_pick).
                hit = breakout.grade_touch_pick(candles[-3], candles[-2], stats)
                if hit is True:
                    state["backtest_wins"] += 1
                elif hit is False:
                    state["backtest_losses"] += 1
                stats.update(candles[-3], candles[-2], settings.BREAKOUT_PCT_STEP)

            timing = window_timing()
            window_id = int(timing["startMs"])
            prev_bar = candles[-2] if len(candles) >= 2 else None
            end_ts = int(timing["endMs"] / 1000)

            # ── Always compute + try to price BOTH zones for display, at the REAL
            # risk-based stake (falls back to a nominal $1 if the balance isn't known yet,
            # e.g. before authorization) regardless of running/gating, so the dashboard
            # always shows the current touch/no-touch signal at the size that would
            # actually be traded. A zone whose barrier is too close to spot (or Deriv
            # rejects it) still shows up, just untraded. ──
            zones: List[Dict[str, Any]] = []
            color = None
            stake = _stake_amount()
            display_stake = stake if stake is not None else 1.0
            if prev_bar is not None and spot:
                try:
                    zones, color = await price_candidates(prev_bar, spot, end_ts, display_stake)
                except Exception as e:
                    print(f"display pricing error: {e}")

            touch = next((c for c in zones if c["type"] == "ONETOUCH"), None)
            notouch = next((c for c in zones if c["type"] == "NOTOUCH"), None)
            priceable = [c for c in zones if c.get("priced")]
            best = max(priceable, key=lambda c: c["payout"]) if priceable else None

            # ── Execution — separate gate, only fires while running ──
            reason = "stopped"
            if not state["running"]:
                reason = "stopped"
            elif not spot:
                reason = "no_spot"
            elif prev_bar is None:
                reason = "warming_up"
            elif str(window_id) in state["entered_markets"]:
                reason = "window_done"
            elif timing["remainingMinutes"] * 60 < MIN_TOUCH_DURATION_MIN * 60:
                reason = "too_late"
            elif color is None:
                reason = "flat_prev_bar"
            else:
                sample_n = stats.sample_count(color)
                if sample_n < settings.MIN_SAMPLES:
                    reason = f"insufficient_samples_{sample_n}_of_{settings.MIN_SAMPLES}"
                elif not priceable:
                    reason = "no_priced_candidates"
                elif stake is None:
                    reason = "no_balance"
                else:
                    ok, why = can_trade()
                    if not ok:
                        reason = why
                    else:
                        # Entry selection: ENTER_BOTH_SIGNALS wins if on (enter both zones);
                        # else ENTER_HIGHEST_PAYOUT_SIGNAL enters whichever pays more; else
                        # (the default) always enter the touch zone — the higher-probability
                        # pick — regardless of payout.
                        if settings.ENTER_BOTH_SIGNALS:
                            to_enter = priceable
                        elif settings.ENTER_HIGHEST_PAYOUT_SIGNAL:
                            to_enter = [best]
                        else:
                            touch_priceable = next((c for c in priceable if c["type"] == "ONETOUCH"), None)
                            to_enter = [touch_priceable] if touch_priceable else []

                        if not to_enter:
                            reason = "touch_not_priceable"
                        else:
                            results = [await _open_position(c, window_id, end_ts, stake) for c in to_enter]
                            reason = "+".join(results)

            await settle_trades()

            utils.append_csv_row("./logs/signals.csv", csv_header, [
                datetime.now().isoformat(), window_id, timing["elapsedMinutes"], timing["remainingMinutes"],
                color, touch.get("hist_prob") if touch else None, notouch.get("hist_prob") if notouch else None,
                best.get("type") if best else None, best.get("level") if best else None,
                best.get("side") if best else None, best.get("implied") if best else None,
                best.get("payout") if best else None, reason])

            state["latest_data"] = {
                "timestamp": datetime.now().isoformat(),
                "timing": timing,
                "trading_state": {
                    "mode": settings.MODE, "balance": state["balance"],
                    "running": state["running"], "symbol": settings.SYMBOL,
                    "currency": deriv.currency, "authorized": deriv.authorized,
                    "is_virtual": deriv.is_virtual, "can_trade": can_trade()[0],
                    "active_trades": state["active_trades"],
                    "history_count": len(state["trade_history"]),
                    "risk": {"type": settings.RISK_TYPE, "value": settings.RISK_VALUE},
                    "timeframe_minutes": settings.TIMEFRAME_MINUTES,
                },
                "prices": {"spot": spot},
                "breakout": {
                    "prev_bar": prev_bar, "color": color,
                    "touch": touch, "notouch": notouch, "best": best,
                    "levels": breakout.levels_table(prev_bar, spot, stats, 1,
                                                    settings.BREAKOUT_PCT_STEP) if prev_bar else [],
                    "enter_both": settings.ENTER_BOTH_SIGNALS,
                    "highest_payout": settings.ENTER_HIGHEST_PAYOUT_SIGNAL,
                    "reason": reason,
                    "sample_count": stats.sample_count(color) if color else None,
                    "min_samples": settings.MIN_SAMPLES,
                    "backtest": _backtest_summary(),
                },
            }
            state["last_update_ts"] = time.time()
        except Exception as e:
            print(f"update loop error: {e}")
        await asyncio.sleep(settings.POLL_INTERVAL_MS / 1000)


# ── API ──────────────────────────────────────────────────────────────────────
@app.get("/", response_class=HTMLResponse)
async def dashboard(request: Request):
    return templates.TemplateResponse("index.html", {"request": request})


@app.get("/settings", response_class=HTMLResponse)
async def settings_page(request: Request):
    return templates.TemplateResponse("settings.html", {"request": request})


@app.get("/api/latest")
async def latest():
    return state["latest_data"]


@app.get("/api/logs")
async def logs():
    return state["logs"]


@app.get("/history")
async def history():
    return state["trade_history"]


@app.get("/health")
async def health():
    return {"status": "ok", "last_update": state["last_update_ts"],
            "mode": settings.MODE, "running": state["running"],
            "connected": deriv.connected, "authorized": deriv.authorized}


@app.post("/api/start")
async def start():
    state["running"] = True
    _reflect_running()
    log_message("Trading STARTED by user")
    return {"ok": True, "running": True}


@app.post("/api/stop")
async def stop():
    state["running"] = False
    _reflect_running()
    log_message("Trading STOPPED by user")
    return {"ok": True, "running": False}


def _reflect_running():
    ts = state["latest_data"].get("trading_state")
    if isinstance(ts, dict):
        ts["running"] = state["running"]


@app.get("/api/settings")
async def get_settings():
    tok = settings.DERIV_TOKEN
    masked = (tok[:6] + "..." + tok[-4:]) if tok and len(tok) > 12 else tok
    return {
        "mode": settings.MODE,
        "deriv": {"app_id": settings.DERIV_APP_ID, "token": masked},
        "trading": {"symbol": settings.SYMBOL, "currency": settings.CURRENCY,
                    "timeframe_minutes": settings.TIMEFRAME_MINUTES,
                    "risk_type": settings.RISK_TYPE, "risk_value": settings.RISK_VALUE},
        "supported_symbols": SUPPORTED_SYMBOLS,
        "supported_timeframes": SUPPORTED_TIMEFRAMES,
        "breakout": {"pct_step": settings.BREAKOUT_PCT_STEP, "levels": settings.BREAKOUT_LEVELS,
                     "min_samples": settings.MIN_SAMPLES,
                     "highest_payout": settings.ENTER_HIGHEST_PAYOUT_SIGNAL,
                     "enter_both": settings.ENTER_BOTH_SIGNALS},
    }


@app.post("/api/settings")
async def post_settings(new: Dict[str, Any]):
    old_symbol, old_token, old_app, old_mode, old_tf, old_pct_step, old_levels = (
        settings.SYMBOL, settings.DERIV_TOKEN, settings.DERIV_APP_ID, settings.MODE,
        settings.TIMEFRAME_MINUTES, settings.BREAKOUT_PCT_STEP, settings.BREAKOUT_LEVELS)

    # A masked token ("pat_b7...2175") means "unchanged" — keep the current one.
    if isinstance(new.get("deriv"), dict):
        t = new["deriv"].get("token")
        if t is not None and "..." in t:
            new["deriv"].pop("token", None)

    # deep-merge into config.json
    cfg = {}
    if os.path.exists("config.json"):
        try:
            with open("config.json") as f:
                cfg = json.load(f)
        except Exception:
            cfg = {}

    def merge(b, o):
        for k, v in o.items():
            if isinstance(v, dict) and isinstance(b.get(k), dict):
                merge(b[k], v)
            else:
                b[k] = v
        return b
    with open("config.json", "w") as f:
        json.dump(merge(cfg, new), f, indent=2)

    settings.MODE = new.get("mode", settings.MODE)
    if "deriv" in new:
        d = new["deriv"]
        settings.DERIV_APP_ID = str(d.get("app_id", settings.DERIV_APP_ID))
        if d.get("token") is not None:
            settings.DERIV_TOKEN = d["token"]
    if "trading" in new:
        t = new["trading"]
        if t.get("symbol") in SUPPORTED_SYMBOLS:
            settings.SYMBOL = t["symbol"]
        if "timeframe_minutes" in t:
            settings.TIMEFRAME_MINUTES = max(1, int(t["timeframe_minutes"]))
        settings.RISK_TYPE = t.get("risk_type", settings.RISK_TYPE)
        settings.RISK_VALUE = float(t.get("risk_value", settings.RISK_VALUE))
    if "breakout" in new:
        bo = new["breakout"]
        if "pct_step" in bo: settings.BREAKOUT_PCT_STEP = float(bo["pct_step"])
        if "levels" in bo: settings.BREAKOUT_LEVELS = max(1, min(5, int(bo["levels"])))
        if "min_samples" in bo: settings.MIN_SAMPLES = int(bo["min_samples"])
        if "highest_payout" in bo: settings.ENTER_HIGHEST_PAYOUT_SIGNAL = bool(bo["highest_payout"])
        if "enter_both" in bo: settings.ENTER_BOTH_SIGNALS = bool(bo["enter_both"])

    # reconnect Deriv if app_id / token / MODE changed (MODE selects demo vs real account,
    # so it changes which account the WS binds to).
    if (settings.DERIV_TOKEN != old_token or settings.DERIV_APP_ID != old_app
            or settings.MODE != old_mode):
        _reconnect_deriv()
        log_message(f"Deriv reconnected (symbol={settings.SYMBOL}, mode={settings.MODE})")
    elif settings.SYMBOL != old_symbol:
        deriv.symbol = settings.SYMBOL
        await deriv._send({"forget_all": "ticks"}, wait=False) if deriv.ws else None
        await deriv._send({"ticks": settings.SYMBOL, "subscribe": 1}, wait=False) if deriv.ws else None

    # re-seed candles + stats on a symbol/timeframe change, or re-seed stats alone if the
    # breakout step/level count changed (counts written under a different step size or
    # level count would otherwise mix inconsistently within the same running totals).
    if settings.SYMBOL != old_symbol or settings.TIMEFRAME_MINUTES != old_tf:
        candles.clear()
        if settings.SYMBOL != old_symbol:
            await asyncio.sleep(1.5)
        await seed_candles()
    elif settings.BREAKOUT_PCT_STEP != old_pct_step or settings.BREAKOUT_LEVELS != old_levels:
        await seed_candles()

    return {"status": "ok"}


def _reconnect_deriv():
    """Rebuild the Deriv client (new platform: app_id + PAT + symbol + mode)."""
    global deriv
    deriv.close()
    deriv = DerivClient(settings.DERIV_APP_ID, settings.DERIV_TOKEN, settings.SYMBOL,
                        mode=settings.MODE)
    asyncio.create_task(deriv.start())


@app.get("/api/auth-status")
async def auth_status():
    """Connection + account status for the settings page. No secrets — only account ids,
    type, balance and migration state."""
    ok, why = can_trade()
    accts = [{"account_id": a.get("account_id"), "account_type": a.get("account_type"),
              "currency": a.get("currency"), "balance": a.get("balance")}
             for a in deriv.accounts]
    return {"connected": deriv.connected, "authorized": deriv.authorized,
            "account_id": deriv.account_id, "account_type": deriv.account_type,
            "is_virtual": deriv.is_virtual, "balance": deriv.balance, "currency": deriv.currency,
            "mode": settings.MODE, "migration": deriv.migration_status,
            "can_trade": ok, "guard": why, "accounts": accts,
            "has_token": bool(settings.DERIV_APP_ID and settings.DERIV_TOKEN),
            "error": deriv.last_error}


@app.post("/api/test-connection")
async def test_connection():
    """Fetch accounts + migration with the current app_id/PAT and report the account the
    active MODE will bind to, plus whether trading is allowed."""
    ok, why = can_trade()
    return {"ok": deriv.authorized, "connected": deriv.connected,
            "authorized": deriv.authorized, "account_id": deriv.account_id,
            "account_type": deriv.account_type, "is_virtual": deriv.is_virtual,
            "balance": deriv.balance, "currency": deriv.currency,
            "migration": deriv.migration_status, "can_trade": ok, "guard": why,
            "error": deriv.last_error}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8070)
