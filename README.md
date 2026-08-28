# Deriv Touch/No Touch — Breakout Probability bot (R_100 / R_75)

A FastAPI + Alpine.js bot that trades **Deriv synthetic indices** (Volatility 100 / 75)
using **Touch/No Touch** contracts, driven by a Python port of the
["Breakout Probability (Expo)"](https://creativecommons.org/licenses/by-nc-sa/4.0/) Pine
indicator (© Zeiierman, CC BY-NC-SA 4.0).

## The strategy

The indicator's own math is unchanged: for each of **Number of Levels** distances (0,
step, 2·step, … where `step = spot × Percentage Step / 100`) above and below the
**previous closed candle's** high/low, the bot keeps a running count — conditioned on
the previous candle's colour (green/red) — of how often price has historically gone on
to reach that distance. This is the exact logic of the Pine script (`green = c[1]>o[1]`,
`hh = h>=h[1]+x`, `ll = l<=l[1]-x`), just run in Python against live Deriv candles
instead of on a TradingView chart.

The bot's **trade pick is level 0 only** — the "currently running" level (the previous
candle's own high/low, zero distance offset). At level 0 the two sides are always
complementary (new-high % + new-low % ≈ 100%):

- Whichever has the **higher** historical % is the **touch zone** — traded as a Deriv
  **ONETOUCH** contract at the previous candle's high (or low).
- The other one — always the **lower** % — is the **no-touch zone** — traded as a Deriv
  **NOTOUCH** contract at the previous candle's low (or high).

Levels 1+ are still tracked internally (same as the indicator) but don't affect the
trade pick — Number of Levels/Percentage Step mainly matter if you extend the dashboard
or logic to use them later.

Both level-0 zones are priced live on Deriv each tick. By default the bot enters
whichever of the two **currently pays more** (`Enter both` off in Settings); with the
toggle on, it enters both whenever both are priced and valid.

## Timeframe = window = expiry

The candle timeframe (5m / 15m, selectable in Settings) **is** the trade window: a
candle close seeds this window's zones from the candle that just finished, and the
window's **remaining time becomes the contract's expiry** (`date_expiry` = the candle's
own close time). There's no separate "duration" setting. (1m is intentionally not
offered — Deriv's Touch/No Touch minimum contract duration is 2 minutes, verified live
against the API, so a 1-minute window could never have 2 minutes left in itself.)

## Modes — demo / live (no fake balance)

Deriv's **demo** account *is* the paper account (virtual money). Both demo and live
authorize with a Deriv API token and use the **account balance** — there is no local fake
balance. `MODE` is a safety guard: the bot refuses to trade if the mode disagrees with the
token's account type (demo token = virtual, live token = real), so you can't fire
real-money trades by accident. Without a token it still streams prices and grows the
breakout stats, it just can't place contracts.

## Deriv Touch/No Touch API notes (verified live, not from docs)

- `contract_type: "ONETOUCH" | "NOTOUCH"` — not renamed on the new platform.
- Intraday barrier is **relative** to entry spot, e.g. `"+12.34"` / `"-12.34"`.
- Minimum contract duration: **2 minutes**. Minimum barrier distance from spot: **16
  pips**. Both are enforced server-side (`proposal` rejects otherwise) and pre-filtered
  client-side in `main.py` before ever calling Deriv.
- `contracts_for` on the new platform rejects a `currency` query param.
- ONETOUCH payout is capped (~40× on $1 stake was observed for R_100 at wide barriers) —
  Deriv won't price the true tail probability past a certain distance.

## Run

```bash
pip install -r requirements.txt
uvicorn main:app --host 0.0.0.0 --port 8070      # or: python main.py
```

Open http://localhost:8070 . Set a Deriv **demo** API token in Settings → Save & Connect,
pick the symbol + timeframe, then press Start.

## Layout

- `main.py` — FastAPI app, 1s update loop, candle/window rollover, zone pricing + entry, settlement
- `bot/deriv_ws.py` — Deriv WebSocket: ticks, authorize, balance, proposal, buy, sell, contract status
- `bot/breakout.py` — `BreakoutStats` (running counts) + `pick_zones` (touch/no-touch selection), ported from the Pine indicator
- `bot/utils.py` — CSV append helper (`logs/signals.csv`)

## Safety

Not financial advice. Live mode trades real money. Validate in demo first — check
`logs/signals.csv` for the historical-probability vs. Deriv-implied-price gap before
trusting this with real money; a well-calibrated signal that only rediscovers what Deriv
already prices in will just lose the house vig.
