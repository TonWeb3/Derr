"""Breakout-probability strategy — ported from the "Breakout Probability (Expo)" Pine
indicator (© Zeiierman, CC BY-NC-SA 4.0, https://creativecommons.org/licenses/by-nc-sa/4.0/).

For each of a few price-distance levels above and below the PREVIOUS closed candle's
high/low, tracks — conditioned on the previous candle's colour (green/red) — how often
price has historically gone on to reach that distance. This mirrors the Pine script's own
bar-relative logic exactly: `green = c[1]>o[1]`, `hh = h>=h[1]+x`, `ll = l<=l[1]-x`,
`step = c*(perc/100)`, run once per bar with running counts (`Score(0,0)`, `Score(step,1)`,
`Score(step*2,2)`, ... in the Pine script) — the indicator's own math is untouched here.

The bot's trade pick is restricted to LEVEL 0 (the "currently running" level — the
previous candle's own high/low, with no distance offset): whichever of "new high" /
"new low" has the HIGHER historical probability at level 0 is the "touch zone" (an
ONETOUCH candidate); the other is the "no touch zone" (a NOTOUCH candidate). Levels 1+
are still tracked (same as the indicator) for potential display/analysis, just not used
to pick the trade.
"""
from typing import Any, Dict, List, Optional, Tuple


class BreakoutStats:
    """Running counts of breakout hits per level, split by the conditioning (previous)
    candle's colour — the Python equivalent of the Pine script's `total`/`vals` matrices."""

    def __init__(self, levels: int = 5):
        self.levels = levels
        self.green_total = 0
        self.red_total = 0
        self.ghh = [0] * levels   # green-conditioned: high broke out by level i
        self.gll = [0] * levels   # green-conditioned: low broke out by level i
        self.rhh = [0] * levels   # red-conditioned: high broke out by level i
        self.rll = [0] * levels   # red-conditioned: low broke out by level i

    def update(self, prev_bar: Dict[str, Any], cur_bar: Dict[str, Any], pct_step: float):
        """prev_bar's colour is the condition (Pine's `[1]`); cur_bar is tested for
        breaking out beyond prev_bar's high/low by each level's distance. Call once per
        newly closed bar, with the bar before it as prev_bar."""
        is_green = prev_bar["close"] > prev_bar["open"]
        is_red = prev_bar["close"] < prev_bar["open"]
        if not is_green and not is_red:
            return  # flat previous bar — Pine contributes to neither counter either
        step = cur_bar["close"] * (pct_step / 100.0)
        if is_green:
            self.green_total += 1
        else:
            self.red_total += 1
        for i in range(self.levels):
            x = step * i
            hh = cur_bar["high"] >= prev_bar["high"] + x
            ll = cur_bar["low"] <= prev_bar["low"] - x
            if is_green:
                if hh: self.ghh[i] += 1
                if ll: self.gll[i] += 1
            else:
                if hh: self.rhh[i] += 1
                if ll: self.rll[i] += 1

    def probs_up_down(self, level: int, color: Optional[str]) -> Tuple[Optional[float], Optional[float]]:
        """(P(high broke out by this level), P(low broke out by this level)) conditioned
        on `color`, or (None, None) if there's no sample yet for that regime."""
        if color == "green":
            total = self.green_total
            if total <= 0:
                return None, None
            return self.ghh[level] / total, self.gll[level] / total
        if color == "red":
            total = self.red_total
            if total <= 0:
                return None, None
            return self.rhh[level] / total, self.rll[level] / total
        return None, None

    def sample_count(self, color: Optional[str]) -> int:
        if color == "green":
            return self.green_total
        if color == "red":
            return self.red_total
        return 0


def bar_color(bar: Dict[str, Any]) -> Optional[str]:
    if bar["close"] > bar["open"]:
        return "green"
    if bar["close"] < bar["open"]:
        return "red"
    return None


def grade_touch_pick(prev_bar: Dict[str, Any], cur_bar: Dict[str, Any], stats: BreakoutStats) -> Optional[bool]:
    """Port of the Pine script's `Backtest()`: using the level-0 stats AS THEY STOOD
    before this pair was seen, would the touch-zone pick (the higher-probability side,
    same rule as pick_zones) for `prev_bar` have been hit by `cur_bar`? Returns True/False,
    or None if there's no prior sample to predict from yet (nothing to grade).

    Deliberately causal — call this BEFORE `stats.update(prev_bar, cur_bar, ...)`, not
    after. Pine's own Backtest() actually grades using vals already updated with the same
    bar being graded (Score() runs first in the same execution); that's fine for a passive
    chart overlay but would be a lookahead bug in something that trades on it, so this
    version predicts with only-prior information, same as pick_zones/live trading does."""
    color = bar_color(prev_bar)
    if color is None:
        return None
    up_p, down_p = stats.probs_up_down(0, color)
    if up_p is None:
        return None
    if up_p >= down_p:
        return cur_bar["high"] >= prev_bar["high"]
    return cur_bar["low"] <= prev_bar["low"]


def seed_from_candles(candles: List[Dict[str, Any]], levels: int, pct_step: float):
    """Rebuild stats from scratch over a historical candle series (fresh each seed, same
    as Pine recomputing over all available chart bars — no cross-restart persistence), and
    walk the touch-zone pick forward through the same history to seed a win/loss tally
    (Pine's WIN/LOSS/Profitability stat panel). Returns (stats, wins, losses)."""
    stats = BreakoutStats(levels)
    wins = losses = 0
    for i in range(1, len(candles)):
        prev_bar, cur_bar = candles[i - 1], candles[i]
        hit = grade_touch_pick(prev_bar, cur_bar, stats)
        if hit is True:
            wins += 1
        elif hit is False:
            losses += 1
        stats.update(prev_bar, cur_bar, pct_step)
    return stats, wins, losses


def levels_table(prev_bar: Optional[Dict[str, Any]], spot: Optional[float], stats: BreakoutStats,
                 levels: int, pct_step: float) -> List[Dict[str, Any]]:
    """Every requested level's real up%/down% — the same numbers the Pine indicator would
    label on a chart. No Deriv calls; display only."""
    if prev_bar is None or spot is None:
        return []
    color = bar_color(prev_bar)
    if color is None:
        return []
    step = spot * (pct_step / 100.0)
    out = []
    for i in range(levels):
        up_p, down_p = stats.probs_up_down(i, color)
        out.append({"level": i, "up_target": prev_bar["high"] + step * i,
                    "down_target": prev_bar["low"] - step * i,
                    "up_prob": up_p, "down_prob": down_p})
    return out


def pick_zones(prev_bar: Optional[Dict[str, Any]], spot: Optional[float], stats: BreakoutStats):
    """Return (touch_zone, notouch_zone, color) using LEVEL 0 only — the "currently
    running" level (the previous candle's own high/low, zero distance offset), regardless
    of how many levels the indicator's stats track. touch_zone is whichever of "new high"
    / "new low" has the HIGHER historical probability at level 0; notouch_zone is the
    other (always the LOWER, since the two are complementary at level 0). Each zone is
    {level, side, hist_prob, target, other_side, other_prob, other_target} — `other_*`
    carries the opposite side's numbers too, so the UI can show both even though only one
    is picked. None/None/None if stats/prev_bar aren't ready yet."""
    if prev_bar is None or spot is None:
        return None, None, None
    color = bar_color(prev_bar)
    if color is None:
        return None, None, None
    up_p, down_p = stats.probs_up_down(0, color)
    if up_p is None:
        return None, None, None
    up_target = prev_bar["high"]
    down_target = prev_bar["low"]
    up_zone = {"level": 0, "side": "up", "hist_prob": up_p, "target": up_target,
              "other_side": "down", "other_prob": down_p, "other_target": down_target}
    down_zone = {"level": 0, "side": "down", "hist_prob": down_p, "target": down_target,
                "other_side": "up", "other_prob": up_p, "other_target": up_target}
    if up_p >= down_p:
        return up_zone, down_zone, color
    return down_zone, up_zone, color
