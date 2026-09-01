"""Deriv NEW-platform client — data + execution for the ML strategy.

Deriv migrated off the legacy `ws.derivws.com/websockets/v3` + `authorize(token)` flow.
The new platform is REST → OTP → WebSocket:

  1. REST GET  /trading/v1/options/accounts                -> list accounts (demo/real)
  2. REST GET  /trading/v1/options/legacy/migration-status -> must be "complete"
  3. REST POST /trading/v1/options/accounts/{id}/otp        -> a ready ws url (OTP embedded)
  4. connect wss://.../options/ws/{demo,real}?otp=...       -> legacy JSON protocol

Auth headers on every REST call: `Deriv-App-ID: <app_id>` + `Authorization: Bearer <pat>`.
The WS is bound to ONE account (chosen by MODE: demo->account_type "demo", live->"real"),
so demo mode can never fire a real-money trade. OTP is one-time: a fresh one is fetched
on every (re)connect.

Over the OTP WS the message shapes are the SAME as legacy (req_id-correlated), with two
renames verified live: contract_type is HIGHER/LOWER (not CALL/PUT) and the proposal/tick
symbol field is `underlying_symbol` (not `symbol`). Barriers must be <= pip_size decimals.

Touch/No Touch (verified live, read-only `proposal` probes against R_100, 2026-08-14):
contract_type is ONETOUCH/NOTOUCH — NOT renamed on the new platform. `contracts_for`
rejects a `currency` param on the new platform (legacy examples that pass one will 400).
For the intraday variant (the one this bot uses) the barrier is RELATIVE to the entry
spot, e.g. "+12.34"/"-12.34" — see format_relative_barrier(). Deriv enforces a minimum
contract duration and a minimum barrier distance from spot below which `proposal` is
rejected. BOTH are fetched, never assumed: durations come from contracts_for, stake/payout
limits from proposal.validation_params, pip size from active_symbols + ticks, and the
minimum barrier distance is learned from Deriv's own InvalidBarrierForSpot error (it is
dynamic — 14 pips at a 3m expiry, 5 at 5m, 2 at 15m on the same symbol).
"""
import asyncio
import math
import json
import time
from typing import Any, Dict, List, Optional

import aiohttp

REST_BASE = "https://api.derivws.com/trading/v1"

# Fallbacks ONLY — every one of these is fetched from the API at runtime (contracts_for
# for durations, proposal.validation_params for stake/payout limits, active_symbols +
# ticks for pip size). They exist so the bot behaves sanely in the seconds before the
# first fetch lands, and are replaced as soon as it does. Do not treat them as truth:
# the real minimum barrier distance in particular is DYNAMIC — measured live at 14 pips
# for a 3m expiry, 5 pips at 5m and 2 pips at 15m on the same symbol — so it is only ever
# learned from Deriv's own InvalidBarrierForSpot error, never assumed.
FALLBACK_TOUCH_DURATION_SEC = 120
FALLBACK_RISEFALL_DURATION_SEC = 15
FALLBACK_MIN_STAKE = 0.35

# Contract types grouped by the market they belong to.
TOUCH_TYPES = ("ONETOUCH", "NOTOUCH")
RISEFALL_TYPES = ("CALL", "PUT")


def _duration_to_seconds(text: Optional[str]) -> Optional[int]:
    """Parse contracts_for's duration strings ('15s', '2m', '1d', '365d') to seconds."""
    if not text:
        return None
    unit = text[-1]
    try:
        n = int(text[:-1])
    except ValueError:
        return None
    return n * {"t": 2, "s": 1, "m": 60, "h": 3600, "d": 86400}.get(unit, 0) or None


class DerivClient:
    def __init__(self, app_id: str, token: str, symbol: str, mode: str = "demo",
                 rest_base: str = REST_BASE):
        self.app_id = str(app_id or "")
        self.token = token or ""
        self.symbol = symbol
        self.mode = (mode or "demo").lower()
        self.rest_base = rest_base

        self.ws = None
        self._session = None
        self.closed = False
        self.connected = False
        self.authorized = False          # True once bound to the account WS

        self.last_price: Optional[float] = None
        self.last_ts: Optional[float] = None
        # Decimal places for prices/barriers. NOTE the two API sources disagree in units:
        # the tick stream sends a decimal COUNT (2 for R_100, 4 for R_75) while
        # active_symbols sends a VALUE (0.01 / 0.0001). Both are normalised to a count
        # here. Seeded from active_symbols at connect so it is right before the first tick
        # (the old hardcoded 2 was simply wrong for R_75).
        self.pip_size: int = 2

        # Limits fetched from Deriv rather than assumed — see the module header.
        self.min_duration_sec: Dict[str, int] = {}   # contract_type -> min seconds (contracts_for)
        self.max_duration_sec: Dict[str, int] = {}   # contract_type -> max seconds (contracts_for)
        self.min_stake: Optional[float] = None       # proposal.validation_params.stake.min
        self.max_payout: Optional[float] = None      # proposal.validation_params.payout.max
        self.min_barrier_pips: Optional[int] = None  # learned from InvalidBarrierForSpot errors
        self.balance: Optional[float] = None
        self.currency: str = "USD"

        self.accounts: List[Dict[str, Any]] = []   # [{account_id, account_type, currency, balance}]
        self.account_id: Optional[str] = None
        self.account_type: Optional[str] = None     # "demo" | "real"
        self.migration_status: Optional[str] = None
        self.last_error: Optional[str] = None

        self._req_id = 0
        self._pending: Dict[int, asyncio.Future] = {}
        self._loop: Optional[asyncio.AbstractEventLoop] = None

    # ── account type helpers ──────────────────────────────────────────────────────
    @property
    def is_virtual(self) -> Optional[bool]:
        """Kept for the MODE safety guard: True when bound to the demo account."""
        if self.account_type is None:
            return None
        return self.account_type == "demo"

    @property
    def login_id(self) -> Optional[str]:
        return self.account_id

    def _want_type(self) -> str:
        return "demo" if self.mode == "demo" else "real"

    def _select_account(self) -> Optional[Dict[str, Any]]:
        want = self._want_type()
        for a in self.accounts:
            if (a.get("account_type") or "").lower() == want:
                return a
        return None

    # ── REST ──────────────────────────────────────────────────────────────────────
    def _headers(self) -> Dict[str, str]:
        return {"Deriv-App-ID": self.app_id, "Authorization": f"Bearer {self.token}",
                "Accept": "application/json", "Content-Type": "application/json"}

    async def _rest(self, method: str, path: str) -> Dict[str, Any]:
        url = self.rest_base + path
        async with aiohttp.ClientSession() as s:
            async with s.request(method, url, headers=self._headers(),
                                 timeout=aiohttp.ClientTimeout(total=20)) as r:
                text = await r.text()
                try:
                    data = json.loads(text)
                except Exception:
                    data = {"_raw": text}
                if r.status >= 400:
                    msg = (data.get("message") if isinstance(data, dict) else None) or text[:120]
                    raise DerivError(r.status, msg)
                return data

    async def fetch_accounts(self) -> List[Dict[str, Any]]:
        data = await self._rest("GET", "/options/accounts")
        self.accounts = data.get("data") or []
        return self.accounts

    async def fetch_migration_status(self) -> Optional[str]:
        try:
            data = await self._rest("GET", "/options/legacy/migration-status")
            self.migration_status = data.get("status")
        except DerivError as e:
            self.migration_status = f"error_{e.code}"
        return self.migration_status

    async def _get_otp_ws_url(self, account_id: str) -> str:
        data = await self._rest("POST", f"/options/accounts/{account_id}/otp")
        url = (data.get("data") or {}).get("url")
        if not url:
            raise DerivError(0, "no ws url in OTP response")
        return url

    # ── lifecycle ───────────────────────────────────────────────────────────────
    async def start(self):
        self._loop = asyncio.get_running_loop()
        while not self.closed:
            try:
                if not (self.app_id and self.token):
                    self.last_error = "no_token"
                    await asyncio.sleep(3)
                    continue
                # REST: discover accounts, pick the one matching MODE, get a fresh OTP url
                await self.fetch_accounts()
                acct = self._select_account()
                if acct is None:
                    self.last_error = f"no_{self._want_type()}_account"
                    await asyncio.sleep(5)
                    continue
                self.account_id = acct.get("account_id")
                self.account_type = (acct.get("account_type") or "").lower()
                if acct.get("balance") is not None:
                    try:
                        self.balance = float(acct["balance"])
                    except Exception:
                        pass
                self.currency = acct.get("currency", self.currency)
                await self.fetch_migration_status()
                ws_url = await self._get_otp_ws_url(self.account_id)

                self._session = aiohttp.ClientSession()
                async with self._session.ws_connect(ws_url, heartbeat=20) as ws:
                    self.ws = ws
                    self.connected = True
                    self.authorized = True
                    self.last_error = None
                    print(f"Deriv new-API connected: {self.account_id} ({self.account_type}) {self.symbol}")
                    await self._send({"ticks": self.symbol, "subscribe": 1}, wait=False)
                    await self._send({"balance": 1, "subscribe": 1}, wait=False)
                    # Pull the real per-symbol limits up front rather than assuming them.
                    asyncio.create_task(self._refresh_limits())
                    async for msg in ws:
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            self._dispatch(json.loads(msg.data))
                        elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                            break
            except DerivError as e:
                self.last_error = f"{e.code}: {e.message}"
                print(f"Deriv REST/WS error: {self.last_error}")
            except Exception as e:
                self.last_error = f"{type(e).__name__}: {e}"
                print(f"Deriv WS error: {e}")
            finally:
                self.connected = False
                self.authorized = False
                self.ws = None
                if self._session:
                    await self._session.close()
                    self._session = None
                for fut in list(self._pending.values()):
                    if not fut.done():
                        fut.set_exception(ConnectionError("Deriv WS dropped"))
                self._pending.clear()
            if not self.closed:
                await asyncio.sleep(2)

    def close(self):
        self.closed = True

    # ── request / response plumbing (legacy JSON over the OTP WS) ─────────────────
    async def _send(self, payload: Dict[str, Any], wait: bool = True,
                    timeout: float = 15.0) -> Dict[str, Any]:
        if self.ws is None:
            raise ConnectionError("Deriv WS not connected")
        self._req_id += 1
        rid = self._req_id
        payload = dict(payload, req_id=rid)
        if wait:
            fut = self._loop.create_future()
            self._pending[rid] = fut
        await self.ws.send_str(json.dumps(payload))
        if not wait:
            return {}
        try:
            return await asyncio.wait_for(fut, timeout=timeout)
        finally:
            self._pending.pop(rid, None)

    def _dispatch(self, data: Dict[str, Any]):
        rid = data.get("req_id")
        mtype = data.get("msg_type")

        if mtype == "tick" and "tick" in data:
            t = data["tick"]
            q = t.get("quote")
            if q is not None:
                self.last_price = float(q)
                self.last_ts = float(t.get("epoch") or time.time())
                if t.get("pip_size") is not None:
                    try:
                        self.pip_size = int(t["pip_size"])
                    except Exception:
                        pass
        elif mtype == "balance" and "balance" in data:
            b = data["balance"]
            if b.get("balance") is not None:
                self.balance = _f(b["balance"])
                self.currency = b.get("currency", self.currency)

        if "error" in data:
            err = data["error"] or {}
            self.last_error = f"{err.get('code')}: {err.get('message')}"

        fut = self._pending.get(rid) if rid is not None else None
        if fut is not None and not fut.done():
            if "error" in data:
                err = data["error"] or {}
                fut.set_exception(DerivError(err.get("code"), err.get("message"),
                                             err.get("subcode"), err.get("code_args")))
            else:
                fut.set_result(data)

    # ── accessors ────────────────────────────────────────────────────────────────
    def get_last(self) -> Dict[str, Optional[float]]:
        return {"price": self.last_price, "ts": self.last_ts}

    def format_relative_barrier(self, distance: float) -> str:
        """Signed offset from entry spot at the symbol's pip_size decimals, e.g. "+12.34"
        or "-12.34" (buy rejects extra decimals). Required format for intraday Touch/No
        Touch contracts."""
        return f"{distance:+.{self.pip_size}f}"

    async def _refresh_limits(self):
        """Fetch symbol info + contract durations once the socket is up. Runs detached so a
        slow/failed fetch can never block the price stream; the fallbacks cover the gap."""
        try:
            await self.fetch_symbol_info()
            await self.fetch_contract_limits()
            print(f"Deriv limits for {self.symbol}: pip_size={self.pip_size} "
                  f"min_duration={self.min_duration_sec}")
        except Exception as e:
            self.last_error = f"limits: {e}"

    async def fetch_contract_limits(self) -> Dict[str, Any]:
        """Fetch this symbol's real intraday min/max contract durations from Deriv's own
        contracts_for, instead of hardcoding them. Measured live: callput 15s..1d,
        touchnotouch 2m..1d — but they are per-symbol and can change, so we ask."""
        try:
            resp = await self._send({"contracts_for": self.symbol})
            for a in (resp.get("contracts_for", {}).get("available") or []):
                if a.get("expiry_type") != "intraday":
                    continue
                ct = a.get("contract_type")
                if ct not in TOUCH_TYPES + RISEFALL_TYPES:
                    continue
                lo = _duration_to_seconds(a.get("min_contract_duration"))
                hi = _duration_to_seconds(a.get("max_contract_duration"))
                if lo:
                    self.min_duration_sec[ct] = lo
                if hi:
                    self.max_duration_sec[ct] = hi
            return {"ok": True, "min": dict(self.min_duration_sec), "max": dict(self.max_duration_sec)}
        except Exception as e:
            self.last_error = f"contracts_for: {e}"
            return {"ok": False, "error": str(e)}

    async def fetch_symbol_info(self) -> Dict[str, Any]:
        """Seed pip_size from active_symbols so barriers are formatted correctly before the
        first tick arrives. active_symbols reports pip_size as a VALUE (0.01) whereas ticks
        report a decimal COUNT (2) — normalise to the count used everywhere else."""
        try:
            resp = await self._send({"active_symbols": "brief"})
            for x in (resp.get("active_symbols") or []):
                if x.get("underlying_symbol") != self.symbol:
                    continue
                pv = x.get("pip_size")
                if isinstance(pv, (int, float)) and 0 < pv < 1:
                    self.pip_size = max(0, round(-math.log10(pv)))
                elif pv is not None:
                    self.pip_size = int(pv)
                return {"ok": True, "pip_size": self.pip_size,
                        "open": x.get("exchange_is_open"),
                        "suspended": x.get("is_trading_suspended")}
            return {"ok": False, "error": "symbol not in active_symbols"}
        except Exception as e:
            self.last_error = f"active_symbols: {e}"
            return {"ok": False, "error": str(e)}

    def min_duration_for(self, contract_type: str) -> int:
        """Fetched minimum duration for a contract type, with a fallback only until the
        contracts_for fetch lands."""
        if contract_type in self.min_duration_sec:
            return self.min_duration_sec[contract_type]
        return (FALLBACK_RISEFALL_DURATION_SEC if contract_type in RISEFALL_TYPES
                else FALLBACK_TOUCH_DURATION_SEC)

    def effective_min_stake(self) -> float:
        return self.min_stake if self.min_stake is not None else FALLBACK_MIN_STAKE

    def _absorb_validation_params(self, p: Dict[str, Any]):
        """Deriv returns the account's real stake/payout limits on every proposal; keep
        them rather than hardcoding 0.35 / 10000."""
        vp = p.get("validation_params") or {}
        mn = (vp.get("stake") or {}).get("min")
        mx = (vp.get("payout") or {}).get("max")
        if mn is not None:
            v = _f(mn)
            if v:
                self.min_stake = v
        if mx is not None:
            v = _f(mx)
            if v:
                self.max_payout = v

    async def fetch_seed_candles(self, count: int = 240, granularity: int = 60):
        try:
            resp = await self._send({"ticks_history": self.symbol, "style": "candles",
                                     "granularity": granularity, "count": count, "end": "latest"})
            out = []
            span_ms = granularity * 1000
            for c in resp.get("candles", []):
                out.append({"openTime": int(c["epoch"]) * 1000, "open": float(c["open"]),
                            "high": float(c["high"]), "low": float(c["low"]),
                            "close": float(c["close"]), "closeTime": int(c["epoch"]) * 1000 + span_ms - 1})
            return out
        except Exception as e:
            self.last_error = f"seed: {e}"
            return []

    # ── trading ──────────────────────────────────────────────────────────────────
    async def get_proposal(self, contract_type: str, barrier: Optional[str], date_expiry: int,
                           amount: float, currency: Optional[str] = None) -> Dict[str, Any]:
        """Price a contract. Returns {ok, id, ask_price, payout, spot}.

        contract_type:
          'ONETOUCH'/'NOTOUCH' — Touch/No Touch. `barrier` is REQUIRED: a signed relative
              offset from entry spot (see format_relative_barrier). Min duration and min
              barrier distance are fetched — see min_duration_for()/min_barrier_pips.
          'CALL'/'PUT'         — Rise/Fall. `barrier` MUST be None: the contract settles
              against its own entry spot, and sending a barrier turns it into a
              Higher/Lower instead. Min duration fetched via min_duration_for().

        date_expiry = contract end (unix s)."""
        req = {
            "proposal": 1,
            "amount": round(float(amount), 2),
            "basis": "stake",
            "contract_type": contract_type,
            "currency": currency or self.currency or "USD",
            "underlying_symbol": self.symbol,
            "date_expiry": int(date_expiry),
        }
        if barrier is not None:
            req["barrier"] = barrier
        try:
            resp = await self._send(req)
            p = resp.get("proposal", {})
            self._absorb_validation_params(p)   # real stake/payout limits, straight from Deriv
            return {"ok": True, "id": p.get("id"),
                    "ask_price": _f(p.get("ask_price")), "payout": _f(p.get("payout")),
                    "spot": _f(p.get("spot")),
                    "max_payout": self.max_payout, "min_stake": self.min_stake}
        except DerivError as e:
            # "Barrier must be at least N pips away from the spot" — N is dynamic (varies
            # with time to expiry) and Deriv hands it to us in code_args. Learn it instead
            # of guessing a constant, and report it so the caller can show/act on it.
            required = None
            if e.subcode == "InvalidBarrierForSpot" and e.code_args:
                try:
                    required = int(e.code_args[0])
                    self.min_barrier_pips = required
                except (TypeError, ValueError, IndexError):
                    pass
            return {"ok": False, "error": f"{e.code}: {e.message}",
                    "subcode": e.subcode, "required_barrier_pips": required}
        except Exception as e:
            return {"ok": False, "error": f"{type(e).__name__}: {e}"}

    async def buy(self, proposal_id: str, price: float) -> Dict[str, Any]:
        try:
            resp = await self._send({"buy": proposal_id, "price": round(float(price), 2)})
            b = resp.get("buy", {})
            if b.get("balance_after") is not None:
                self.balance = _f(b["balance_after"])
            return {"ok": True, "contract_id": b.get("contract_id"),
                    "buy_price": _f(b.get("buy_price")), "payout": _f(b.get("payout")),
                    "response": b}
        except DerivError as e:
            return {"ok": False, "error": f"{e.code}: {e.message}"}
        except Exception as e:
            return {"ok": False, "error": f"{type(e).__name__}: {e}"}

    async def contract_status(self, contract_id) -> Dict[str, Any]:
        try:
            resp = await self._send({"proposal_open_contract": 1, "contract_id": contract_id})
            c = resp.get("proposal_open_contract", {})
            return {"ok": True, "is_sold": bool(c.get("is_sold")), "status": c.get("status"),
                    "profit": _f(c.get("profit")), "payout": _f(c.get("payout")),
                    "sell_price": _f(c.get("sell_price")), "bid_price": _f(c.get("bid_price")),
                    "is_valid_to_sell": bool(c.get("is_valid_to_sell")),
                    # the barrier/entry_spot Deriv ACTUALLY resolved the contract at — not
                    # what we predicted pre-buy. Entry spot is the first tick at/after the
                    # contract's real start time, which lands a couple of seconds (and a
                    # tick or two of price movement) after our own proposal quote, so this
                    # is the only trustworthy source for "where did the barrier really land".
                    "barrier": _f(c.get("barrier")), "entry_spot": _f(c.get("entry_spot"))}
        except DerivError as e:
            return {"ok": False, "error": f"{e.code}: {e.message}"}
        except Exception as e:
            return {"ok": False, "error": f"{type(e).__name__}: {e}"}

    async def sell(self, contract_id, price: float = 0) -> Dict[str, Any]:
        try:
            resp = await self._send({"sell": contract_id, "price": round(float(price), 2)})
            s = resp.get("sell", {})
            if s.get("balance_after") is not None:
                self.balance = _f(s["balance_after"])
            return {"ok": True, "sold_for": _f(s.get("sold_for")), "response": s}
        except DerivError as e:
            return {"ok": False, "error": f"{e.code}: {e.message}"}
        except Exception as e:
            return {"ok": False, "error": f"{type(e).__name__}: {e}"}


def _f(v) -> Optional[float]:
    """Coerce Deriv's mixed string/number fields to float (bid_price/payout are strings now)."""
    if v is None:
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


class DerivError(Exception):
    """Deriv's errors carry machine-readable detail beyond the message — `subcode`
    (e.g. "InvalidBarrierForSpot", "PayoutLimits") and `code_args` (e.g. [13] = the
    minimum barrier distance in pips). Both are kept so callers can react to the real
    limit Deriv enforces rather than parsing prose or hardcoding a guess."""

    def __init__(self, code, message, subcode=None, code_args=None):
        self.code = code
        self.message = message
        self.subcode = subcode
        self.code_args = code_args or []
        super().__init__(f"{code}: {message}")
