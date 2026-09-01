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

MARKET selects the contract the signal is traded through: "touch_no_touch"
(ONETOUCH/NOTOUCH at the previous candle's high/low) or "rise_fall" (CALL/PUT, no barrier,
settled against the contract's own entry spot, direction = the higher-probability side).

The candle timeframe IS the trade window: a candle closes -> its colour + high/low seed
this window's signal -> the window's remaining time becomes the contract's expiry. Every
Deriv-side limit that gates a trade (minimum duration per contract type, minimum stake,
maximum payout, pip size, minimum barrier distance) is FETCHED from the API at runtime
rather than hardcoded — see bot/deriv_ws.py.

demo/live only — both authorize with a Deriv token and use the ACCOUNT balance (demo =
virtual money = Deriv's own paper trading). Every trade is a real Deriv contract; there is
no local fake balance. Without a token the bot still streams prices and grows the
breakout stats, but can't place contracts.
"""
import asyncio
import json
import math
import os
import time
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates

from bot.config import (settings, SUPPORTED_SYMBOLS, SUPPORTED_TIMEFRAMES,
                        SUPPORTED_MARKETS)
import bot.breakout as breakout
import bot.utils as utils
from bot.deriv_ws import DerivClient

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

class TimeframeState:
    """Everything tracked for ONE timeframe: its own candle series (built from the shared
    tick stream at its own granularity) and its own BreakoutStats. The base timeframe's
    candles double as the trade windows; the others exist purely to confirm direction."""

    def __init__(self, minutes: int):
        self.minutes = minutes
        self.candles: List[Dict[str, Any]] = []
        self.stats = breakout.BreakoutStats(settings.BREAKOUT_LEVELS)
        self.seeded = False

    @property
    def prev_bar(self) -> Optional[Dict[str, Any]]:
        """Last CLOSED candle — the reference the level-0 pick is measured against."""
        return self.candles[-2] if len(self.candles) >= 2 else None

    def signal(self) -> Dict[str, Any]:
        """This timeframe's level-0 read: which side is likelier, and is it trustworthy."""
        prev = self.prev_bar
        color = breakout.bar_color(prev) if prev else None
        up_p, down_p = self.stats.probs_up_down(0, color) if color else (None, None)
        side = None if up_p is None else ("up" if up_p >= down_p else "down")
        n = self.stats.sample_count(color) if color else 0
        return {"minutes": self.minutes, "color": color, "side": side,
                "up_prob": up_p, "down_prob": down_p, "sample_count": n,
                "ready": side is not None and n >= settings.MIN_SAMPLES}


# One TimeframeState per selected timeframe, keyed by minutes. The shortest is the base.
tfs: Dict[int, TimeframeState] = {}


def base_tf() -> TimeframeState:
    """The execution timeframe: its candle is the window, its high/low the barrier, its
    remaining time the expiry."""
    base = settings.base_timeframe()
    if base not in tfs:
        tfs[base] = TimeframeState(base)
    return tfs[base]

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


def update_candles(spot: float) -> List[int]:
    """Fold the latest spot into every selected timeframe's forming candle, rolling each
    to a new one on its own boundary. Returns the timeframes (in minutes) whose candle
    JUST closed on this tick, so the caller can grow those timeframes' breakout stats."""
    if spot is None:
        return []
    rolled: List[int] = []
    now_ms = time.time() * 1000
    for minutes, tf in tfs.items():
        wms = minutes * 60_000
        bucket = int(now_ms // wms) * wms
        cs = tf.candles
        if cs and cs[-1]["openTime"] == bucket:
            c = cs[-1]
            c["close"] = spot
            c["high"] = max(c["high"], spot)
            c["low"] = min(c["low"], spot)
            continue
        if cs:
            rolled.append(minutes)
        cs.append({"openTime": bucket, "open": spot, "high": spot, "low": spot,
                   "close": spot, "closeTime": bucket + wms - 1})
        if len(cs) > 5000:
            cs.pop(0)
    return rolled


_seeded_symbol: Optional[str] = None
_seeded_signature: Optional[tuple] = None


def _timeframe_signature() -> tuple:
    """Identifies the current timeframe selection so the loop re-seeds when it changes
    (including a market switch, since each market has its own set)."""
    return (settings.MARKET, tuple(settings.active_timeframes()))


async def seed_candles():
    """(Re)build the per-timeframe candle buffers + breakout stats from Deriv history.

    Every selected timeframe for the ACTIVE market is seeded — the base one that drives
    trading plus each confirming one — so alignment can be judged from real history the
    moment the bot starts, not only after enough live candles have closed. Timeframes no
    longer selected are dropped."""
    global _seeded_symbol, _seeded_signature
    wanted = settings.active_timeframes()
    for stale in [m for m in tfs if m not in wanted]:
        tfs.pop(stale, None)

    ok_any = False
    for minutes in wanted:
        tf = tfs.get(minutes) or TimeframeState(minutes)
        tfs[minutes] = tf
        seed = await deriv.fetch_seed_candles(SEED_CANDLE_COUNT, minutes * 60)
        if not seed:
            tf.seeded = False
            continue
        tf.candles = seed
        tf.stats, wins, losses = breakout.seed_from_candles(
            seed, settings.BREAKOUT_LEVELS, settings.BREAKOUT_PCT_STEP)
        tf.seeded = True
        ok_any = True
        # The WIN/LOSS panel grades the BASE timeframe's touch pick (see _backtest_summary).
        if minutes == settings.base_timeframe():
            state["backtest_wins"], state["backtest_losses"] = wins, losses
        log_message(f"Seeded {len(seed)}x {minutes}m candles + breakout stats "
                    f"for {settings.SYMBOL} ({wins}W/{losses}L touch backtest)")

    if ok_any:
        _seeded_symbol = settings.SYMBOL
        _seeded_signature = _timeframe_signature()
        return True
    log_message("Candle seed pending — retrying once connected")
    return False


def timeframe_alignment():
    """Multi-timeframe confluence gate.

    Each selected timeframe votes with its own level-0 direction (whichever of new-high /
    new-low is likelier on that timeframe). Returns (side, reason, signals):
      side is "up"/"down" only when EVERY selected timeframe is ready AND agrees;
      otherwise None with a reason ("tf_not_ready" / "tf_misaligned").

    A single selected timeframe is trivially aligned — identical to the pre-MTF behaviour.
    This only decides WHETHER to trade; which contract(s) to buy is still the market's own
    logic (touch zone / highest payout / enter both)."""
    signals = [tfs[m].signal() for m in sorted(tfs) if m in tfs]
    if not signals:
        return None, "warming_up", []
    if not all(s["ready"] for s in signals):
        return None, "tf_not_ready", signals
    sides = {s["side"] for s in signals}
    if len(sides) != 1:
        return None, "tf_misaligned", signals
    return sides.pop(), "aligned", signals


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
    """Risk-based stake, clamped to the limits Deriv actually reports.

    Both bounds come from proposal.validation_params (min stake, max payout) rather than
    being hardcoded — the account's real minimum is fetched, and the payout ceiling is
    respected by capping the stake so the quoted payout can't exceed it. Without that cap
    a growing balance eventually produces a payout over the limit and Deriv rejects EVERY
    trade (measured: a $9,000 stake on Rise/Fall → payout $16,697 → PayoutLimits error)."""
    bal = state["balance"]
    if bal is None or bal <= 0:
        return None
    amt = (settings.RISK_VALUE / 100.0 * bal) if settings.RISK_TYPE == "percent" else float(settings.RISK_VALUE)

    if deriv.max_payout:
        # Payout scales ~linearly with stake at a given quote, so bound the stake by
        # max_payout / observed multiple. Use the most recent multiple we actually saw.
        # FLOOR rather than round: rounding a capped stake up by a cent pushes the payout
        # a cent over the limit and Deriv rejects the whole trade.
        mult = state.get("last_payout_multiple") or 2.0
        capped = deriv.max_payout / max(mult, 1.01)
        if capped < amt:
            return max(deriv.effective_min_stake(), math.floor(capped * 100) / 100)
    return max(deriv.effective_min_stake(), round(amt, 2))


async def price_candidates(prev_bar: Dict[str, Any], spot: float, end_ts: int, stake: float):
    """Build and price this window's candidate contract(s) for the active MARKET.
    Returns (zones, color); every candidate is tagged `priced: bool` and is never dropped
    from the result, so the dashboard can still show an un-priceable one.

    touch_no_touch: BOTH zones — touch (highest historical %) and no-touch (lowest) — at
        the previous candle's high/low. A zone stays un-priced when its barrier falls
        inside Deriv's minimum distance from spot, or Deriv rejects it.
    rise_fall: ONE candidate. The level-0 pick supplies only a direction (the indicator's
        own bullish/bearish bias) — up -> CALL, down -> PUT — and the contract carries no
        barrier, settling against its own entry spot."""
    touch_zone, notouch_zone, color = breakout.pick_zones(prev_bar, spot, base_tf().stats)

    if settings.MARKET == "rise_fall":
        if touch_zone is None:
            return [], color
        cnd = {"type": "CALL" if touch_zone["side"] == "up" else "PUT",
               "priced": False, "barrier": None, "distance": None, **touch_zone}
        r = await deriv.get_proposal(cnd["type"], None, end_ts, stake)
        if r.get("ok") and r.get("ask_price") and r.get("payout"):
            cnd["ask_price"] = r["ask_price"]
            cnd["payout"] = r["payout"]
            cnd["implied"] = r["ask_price"] / r["payout"]
            cnd["priced"] = True
        return [cnd], color

    zones = []
    if touch_zone is not None:
        zones.append({"type": "ONETOUCH", "priced": False, **touch_zone})
    if notouch_zone is not None:
        zones.append({"type": "NOTOUCH", "priced": False, **notouch_zone})
    if not zones:
        return [], color

    # No client-side minimum-distance guess. Deriv's real minimum is DYNAMIC — measured at
    # 14 pips for a 3m expiry, 5 at 5m, 2 at 15m on the same symbol — so a fixed constant
    # (this used to assume 16) silently refuses barriers Deriv would happily accept. Ask
    # Deriv instead and let it tell us: on rejection it returns the required distance in
    # code_args, which the client records and we surface on the candidate.
    tasks = []
    for cnd in zones:
        dist = cnd["target"] - spot
        cnd["distance"] = dist
        cnd["barrier"] = deriv.format_relative_barrier(dist)
        tasks.append(deriv.get_proposal(cnd["type"], cnd["barrier"], end_ts, stake))
    results = await asyncio.gather(*tasks)
    for cnd, r in zip(zones, results):
        if r.get("ok") and r.get("ask_price") and r.get("payout"):
            cnd["ask_price"] = r["ask_price"]
            cnd["payout"] = r["payout"]
            cnd["implied"] = r["ask_price"] / r["payout"]
            cnd["priced"] = True
        else:
            cnd["reject"] = r.get("subcode") or r.get("error")
            if r.get("required_barrier_pips") is not None:
                cnd["required_barrier_pips"] = r["required_barrier_pips"]
    return zones, color


async def _open_position(cnd: Dict[str, Any], window_id, end_ts: int, stake: float):
    """Re-price `cnd` fresh right before buying.

    Touch/No Touch: recompute the barrier from the CURRENT spot rather than reusing the
    display-tick barrier string. The barrier is a RELATIVE offset from spot; reusing a
    stale offset resolves against a LATER spot when Deriv processes the request, drifting
    the absolute barrier off `cnd["target"]` (the previous candle's own high/low) by
    however much price moved in between. Deriv's proposal response also reports the spot
    it actually quoted against — if that still drifted from ours enough to matter, correct
    once more before buying.

    Rise/Fall: no barrier at all — the contract settles against its own entry spot — so
    none of that applies; just re-quote and buy."""
    live_spot = deriv.get_last().get("price")
    if not live_spot:
        return "no_spot"
    is_risefall = cnd["type"] in ("CALL", "PUT")

    if is_risefall:
        barrier = None
        prop = await deriv.get_proposal(cnd["type"], None, end_ts, stake)
        if not prop.get("ok") or not prop.get("ask_price") or not prop.get("payout"):
            return f"proposal_err:{prop.get('error')}"
        quote_spot = prop.get("spot")
    else:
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
    # Rise/Fall has no barrier of its own (proposal_open_contract reports the entry spot
    # in that field), so barrier-vs-target drift is meaningless there and stays None.
    actual_barrier, actual_entry_spot, drift = None, None, None
    st = await deriv.contract_status(contract_id)
    if st.get("ok"):
        actual_entry_spot = st.get("entry_spot")
        if not is_risefall:
            actual_barrier = st.get("barrier")
            if actual_barrier is not None:
                drift = actual_barrier - cnd["target"]

    trade = {
        "market_id": str(window_id), "market_slug": f"{settings.SYMBOL}-{int(window_id)}",
        "market": settings.MARKET,
        "contract_type": cnd["type"], "level": cnd["level"], "side": cnd["side"],
        "barrier": barrier, "target_price": None if is_risefall else cnd["target"],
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
    where = f"@{actual_entry_spot or quote_spot or live_spot}" if is_risefall else f"({barrier})"
    log_message(f"BUY {cnd['type']} L{cnd['level']}/{cnd['side']} {where} "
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
                                    or _seeded_signature != _timeframe_signature()):
                await seed_candles()

            spot = deriv.get_last().get("price")
            just_closed = update_candles(spot)
            state["balance"] = deriv.balance

            # On rollover, candles[-1] is the brand-new (single-tick, not-yet-closed) bar
            # that update_candles() just appended — testing IT would check "did this
            # window's first tick already break out" instead of "did the window that just
            # closed break out vs the one before it". The pair to test is the newly
            # CLOSED bar (candles[-2]) against the one before it (candles[-3]).
            # Every timeframe that rolled grows its OWN stats, so each keeps voting from
            # its own history; only the BASE one feeds the WIN/LOSS panel.
            for minutes in just_closed:
                tf = tfs.get(minutes)
                if not tf or len(tf.candles) < 3:
                    continue
                prev2, closed = tf.candles[-3], tf.candles[-2]
                if minutes == settings.base_timeframe():
                    # Grade the touch-zone pick BEFORE updating stats with this same pair
                    # (Pine's WIN/LOSS/Profitability panel, ported causally — see grade_touch_pick).
                    hit = breakout.grade_touch_pick(prev2, closed, tf.stats)
                    if hit is True:
                        state["backtest_wins"] += 1
                    elif hit is False:
                        state["backtest_losses"] += 1
                tf.stats.update(prev2, closed, settings.BREAKOUT_PCT_STEP)

            timing = window_timing()
            window_id = int(timing["startMs"])
            prev_bar = base_tf().prev_bar
            end_ts = int(timing["endMs"] / 1000)

            # Multi-timeframe confluence: every selected timeframe must agree before any
            # trade is considered. Single timeframe = trivially aligned.
            aligned_side, align_reason, tf_signals = timeframe_alignment()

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

            is_risefall = settings.MARKET == "rise_fall"
            touch = next((c for c in zones if c["type"] == "ONETOUCH"), None)
            notouch = next((c for c in zones if c["type"] == "NOTOUCH"), None)
            direction = next((c for c in zones if c["type"] in ("CALL", "PUT")), None)
            priceable = [c for c in zones if c.get("priced")]
            best = max(priceable, key=lambda c: c["payout"]) if priceable else None
            # Remember the live payout multiple so _stake_amount can keep the stake under
            # Deriv's fetched max-payout ceiling on the next tick.
            if priceable:
                mults = [c["payout"] / c["ask_price"] for c in priceable if c.get("ask_price")]
                if mults:
                    state["last_payout_multiple"] = max(mults)
            # Minimum contract duration is FETCHED per contract type from contracts_for
            # (measured: callput 15s, touchnotouch 2m) rather than hardcoded per market.
            min_secs_left = deriv.min_duration_for("CALL" if is_risefall else "ONETOUCH")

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
            elif timing["remainingMinutes"] * 60 < min_secs_left:
                reason = "too_late"
            elif color is None:
                reason = "flat_prev_bar"
            elif aligned_side is None:
                # Multi-timeframe gate: some selected timeframe isn't ready, or they
                # disagree. Only decides WHETHER to trade — the market's own mode logic
                # below still decides which contract(s) to buy.
                reason = align_reason
            else:
                sample_n = base_tf().stats.sample_count(color)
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
                        # Entry selection. Rise/Fall has a single candidate (the direction),
                        # so the payout/both toggles have nothing to choose between and are
                        # ignored. Touch/No Touch: ENTER_BOTH_SIGNALS wins if on (enter both
                        # zones); else ENTER_HIGHEST_PAYOUT_SIGNAL enters whichever pays
                        # more; else (the default) always enter the touch zone — the
                        # higher-probability pick — regardless of payout.
                        if is_risefall:
                            to_enter = priceable[:1]
                        elif settings.ENTER_BOTH_SIGNALS:
                            to_enter = priceable
                        elif settings.ENTER_HIGHEST_PAYOUT_SIGNAL:
                            to_enter = [best]
                        else:
                            touch_priceable = next((c for c in priceable if c["type"] == "ONETOUCH"), None)
                            to_enter = [touch_priceable] if touch_priceable else []

                        if not to_enter:
                            reason = "direction_not_priceable" if is_risefall else "touch_not_priceable"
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
                    "market": settings.MARKET,
                },
                "prices": {"spot": spot},
                "breakout": {
                    "prev_bar": prev_bar, "color": color,
                    "touch": touch, "notouch": notouch, "best": best,
                    "direction": direction,
                    "market": settings.MARKET,
                    "levels": breakout.levels_table(prev_bar, spot, base_tf().stats, 1,
                                                    settings.BREAKOUT_PCT_STEP) if prev_bar else [],
                    "enter_both": settings.ENTER_BOTH_SIGNALS,
                    "highest_payout": settings.ENTER_HIGHEST_PAYOUT_SIGNAL,
                    # Multi-timeframe confluence: each selected timeframe's own vote, and
                    # whether they agree. base_minutes drives the window/barrier/expiry.
                    "timeframes": tf_signals,
                    "base_minutes": settings.base_timeframe(),
                    "aligned_side": aligned_side,
                    "align_reason": align_reason,
                    "reason": reason,
                    "sample_count": base_tf().stats.sample_count(color) if color else None,
                    "min_samples": settings.MIN_SAMPLES,
                    "backtest": _backtest_summary(),
                    # Live limits as reported by Deriv, not assumed by us.
                    "limits": {"min_stake": deriv.min_stake, "max_payout": deriv.max_payout,
                               "pip_size": deriv.pip_size,
                               "min_duration_sec": deriv.min_duration_sec or None,
                               "min_barrier_pips": deriv.min_barrier_pips},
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
                    "market": settings.MARKET,
                    # Per-market timeframe sets; the shortest selected one is the base
                    # that drives the window, barrier and expiry.
                    "timeframes": settings.TIMEFRAMES,
                    "timeframe_minutes": settings.TIMEFRAME_MINUTES,
                    "risk_type": settings.RISK_TYPE, "risk_value": settings.RISK_VALUE},
        "supported_symbols": SUPPORTED_SYMBOLS,
        "supported_timeframes": SUPPORTED_TIMEFRAMES,
        "supported_markets": SUPPORTED_MARKETS,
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
        if t.get("market") in SUPPORTED_MARKETS:
            settings.MARKET = t["market"]
        if isinstance(t.get("timeframes"), dict):
            merged = dict(settings.TIMEFRAMES)
            for market, tf_list in t["timeframes"].items():
                if market not in SUPPORTED_MARKETS or not isinstance(tf_list, list):
                    continue
                clean = sorted({int(x) for x in tf_list if int(x) in SUPPORTED_TIMEFRAMES})
                if clean:                      # refuse to leave a market with none selected
                    merged[market] = clean
            settings.TIMEFRAMES = merged
        elif "timeframe_minutes" in t:         # legacy single-timeframe payload
            legacy = max(1, int(t["timeframe_minutes"]))
            settings.TIMEFRAMES = {m: [legacy] for m in SUPPORTED_MARKETS}
        settings.sync_base_timeframe()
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
    if settings.SYMBOL != old_symbol or _timeframe_signature() != _seeded_signature:
        # A symbol change invalidates every timeframe's candles; a timeframe/market change
        # is handled inside seed_candles(), which rebuilds the selected set and drops the rest.
        if settings.SYMBOL != old_symbol:
            for tf in tfs.values():
                tf.candles.clear()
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
