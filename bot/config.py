import os
import json
from pydantic_settings import BaseSettings, SettingsConfigDict


# Deriv synthetic indices this bot trades. Both are pure GBM synthetics that run 24/7 and
# support Touch/No Touch (ONETOUCH/NOTOUCH) intraday contracts with a relative barrier.
SUPPORTED_SYMBOLS = ["R_100", "R_75"]

# Selectable candle timeframes. The candle IS the trade window: on each close, its colour
# + high/low seed the next window's touch/no-touch zones, and the window's remaining time
# becomes the contract's expiry. 1m is deliberately excluded: Deriv's Touch/No Touch
# minimum contract duration is 2 minutes (verified live against the API), so a 1-minute
# window can never have >= 2 minutes left in itself and would never actually trade.
SUPPORTED_TIMEFRAMES = [5, 15]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file='.env', env_file_encoding='utf-8', extra='ignore')

    # "demo" = Deriv virtual-money account; "live" = real-money account. Both authorize
    # with a Deriv API token and use the ACCOUNT balance — no local fake balance. MODE is a
    # safety guard: refuses to trade if MODE disagrees with the token's account type.
    MODE: str = "demo"

    # ── Deriv connection (new platform: REST -> OTP -> WS) ─────────────────────────
    DERIV_APP_ID: str = os.getenv("DERIV_APP_ID", "")
    DERIV_TOKEN: str = os.getenv("DERIV_TOKEN", "")   # Personal Access Token (pat_...)

    SYMBOL: str = "R_100"          # R_100 | R_75 — selectable in Settings
    CURRENCY: str = "USD"

    POLL_INTERVAL_MS: int = 1000

    # Candle size AND the Touch/No Touch expiry window (see SUPPORTED_TIMEFRAMES above).
    TIMEFRAME_MINUTES: int = 15

    # Risk per trade: "percent" = RISK_VALUE% of balance; "fixed" = RISK_VALUE dollars.
    RISK_TYPE: str = "percent"
    RISK_VALUE: float = 10.0

    # ── Breakout-probability strategy ───────────────────────────────────────────────
    # Ported from the "Breakout Probability (Expo)" Pine indicator (Zeiierman) — the
    # indicator's own math is unchanged: it tracks BREAKOUT_LEVELS distances (0, step,
    # 2*step, ... where step = spot * BREAKOUT_PCT_STEP/100) above/below the PREVIOUS
    # closed candle's high/low, conditioned on the previous candle's colour, exactly like
    # the Pine script's `Score(0,0)`, `Score(step,1)`, ... calls. The bot's TRADE PICK is
    # restricted to LEVEL 0 only (the "currently running" level — zero distance offset):
    # whichever of "new high" / "new low" has the HIGHER probability there is the "touch
    # zone" (an ONETOUCH candidate); the other is the "no touch zone" (a NOTOUCH
    # candidate). Both are priced live on Deriv. Which one(s) actually get entered is
    # decided by two independent toggles (ENTER_BOTH_SIGNALS wins if both are on):
    #   default (both off): enter the TOUCH zone only (the higher-probability pick).
    #   ENTER_HIGHEST_PAYOUT_SIGNAL=True: enter whichever of the two currently pays more.
    #   ENTER_BOTH_SIGNALS=True: enter both, regardless of the other toggle.
    BREAKOUT_PCT_STEP: float = 1.0     # % of spot between levels (Pine default 1.0)
    BREAKOUT_LEVELS: int = 5           # number of levels the indicator tracks, 1-5 (only level 0 is traded)
    MIN_SAMPLES: int = 30              # min historical bars of the active colour regime
                                        # before its probabilities are trusted enough to trade
    ENTER_HIGHEST_PAYOUT_SIGNAL: bool = False   # False (default) = always enter touch; True = enter the higher-payout zone
    ENTER_BOTH_SIGNALS: bool = False            # True = enter both zones, overrides the above


def load_settings():
    base_settings = Settings()
    config_path = "config.json"
    if os.path.exists(config_path):
        try:
            with open(config_path, "r") as f:
                config_data = json.load(f)

            if "mode" in config_data: base_settings.MODE = config_data["mode"]

            if "deriv" in config_data:
                d = config_data["deriv"]
                if "app_id" in d: base_settings.DERIV_APP_ID = str(d["app_id"])
                if "token" in d: base_settings.DERIV_TOKEN = d["token"]   # Personal Access Token

            if "trading" in config_data:
                trading = config_data["trading"]
                if "symbol" in trading and trading["symbol"] in SUPPORTED_SYMBOLS:
                    base_settings.SYMBOL = trading["symbol"]
                if "currency" in trading: base_settings.CURRENCY = trading["currency"]
                if "timeframe_minutes" in trading: base_settings.TIMEFRAME_MINUTES = int(trading["timeframe_minutes"])
                if "poll_interval_ms" in trading: base_settings.POLL_INTERVAL_MS = trading["poll_interval_ms"]
                if "risk_type" in trading: base_settings.RISK_TYPE = trading["risk_type"]
                if "risk_value" in trading: base_settings.RISK_VALUE = trading["risk_value"]

            if "breakout" in config_data:
                bo = config_data["breakout"]
                if "pct_step" in bo: base_settings.BREAKOUT_PCT_STEP = float(bo["pct_step"])
                if "levels" in bo: base_settings.BREAKOUT_LEVELS = max(1, min(5, int(bo["levels"])))
                if "min_samples" in bo: base_settings.MIN_SAMPLES = int(bo["min_samples"])
                if "highest_payout" in bo: base_settings.ENTER_HIGHEST_PAYOUT_SIGNAL = bool(bo["highest_payout"])
                if "enter_both" in bo: base_settings.ENTER_BOTH_SIGNALS = bool(bo["enter_both"])

        except Exception as e:
            print(f"Warning: Failed to load config.json: {e}")

    return base_settings


settings = load_settings()
