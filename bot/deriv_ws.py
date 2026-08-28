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
contract duration (MIN_TOUCH_DURATION_MIN) and a minimum barrier distance from spot
(MIN_BARRIER_PIPS, in pip_size units) below which `proposal` is rejected outright.
"""
import asyncio
import json
import time
from typing import Any, Dict, List, Optional

import aiohttp

REST_BASE = "https://api.derivws.com/trading/v1"

# Deriv-side constants for intraday Touch/No Touch, verified live (not documented):
MIN_TOUCH_DURATION_MIN = 2   # "Trading is not offered for this duration" below this
MIN_BARRIER_PIPS = 16        # "Barrier must be at least 16 pips away from the spot" below this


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
        self.pip_size: int = 2           # decimal places for prices/barriers (from ticks)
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
                fut.set_exception(DerivError(data["error"].get("code"),
                                             data["error"].get("message")))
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
    async def get_proposal(self, contract_type: str, barrier: str, date_expiry: int,
                           amount: float, currency: Optional[str] = None) -> Dict[str, Any]:
        """Price a contract. contract_type = 'ONETOUCH'/'NOTOUCH' (or legacy 'HIGHER'/'LOWER').
        `barrier` is a preformatted string — for Touch/No Touch, a signed relative offset
        from entry spot (see format_relative_barrier). date_expiry = contract end (unix s),
        must leave >= MIN_TOUCH_DURATION_MIN minutes. Returns {ok, id, ask_price, payout, spot}."""
        req = {
            "proposal": 1,
            "amount": round(float(amount), 2),
            "basis": "stake",
            "contract_type": contract_type,
            "currency": currency or self.currency or "USD",
            "underlying_symbol": self.symbol,
            "date_expiry": int(date_expiry),
            "barrier": barrier,
        }
        try:
            resp = await self._send(req)
            p = resp.get("proposal", {})
            return {"ok": True, "id": p.get("id"),
                    "ask_price": _f(p.get("ask_price")), "payout": _f(p.get("payout")),
                    "spot": _f(p.get("spot"))}
        except DerivError as e:
            return {"ok": False, "error": f"{e.code}: {e.message}"}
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
    def __init__(self, code, message):
        self.code = code
        self.message = message
        super().__init__(f"{code}: {message}")
