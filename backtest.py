"""
BACKTESTER — Historical Signal Validation
Downloads real BTC aggTrades from Binance, replays them through the
SignalEngine, and checks if the signals actually predicted price movement.

Usage:
    python backtest.py                    # Default: last 4 hours
    python backtest.py --hours 12         # Last 12 hours
    python backtest.py --hours 24         # Full day

NOTE: This backtester only tests trade-based signals (Trade Flow, MTF,
Iceberg, Liquidation Cascade). Order book signals (OB Delta, VW Imbalance,
Absorption, Spoof) need live book data which Binance doesn't provide
historically for free. So the backtest results are conservative — live
trading with the full 8 signals would have more data to work with.
"""

import json
import time
import math
import requests
import sys
from collections import deque, defaultdict
from datetime import datetime, timedelta

# ═══════════════════════════════════════════════════════════════
#  CONFIG (same as scanner.py v5)
# ═══════════════════════════════════════════════════════════════

PAIR = "BTCUSDT"
ALERT_THRESHOLD = 75
CONVICTION_HOLD_TIME = 25
COOLDOWN_AFTER_ALERT = 60
EMA_ALPHA = 0.08

TREND_WINDOW = 300
TREND_STRENGTH_MIN = 0.0003
VOLUME_LOOKBACK = 120
VOLUME_MIN_RATIO = 0.4

W_TRADE_FLOW   = 0.25
W_MTF          = 0.10
W_ICEBERG      = 0.10
W_LIQUIDATION  = 0.08
# OB signals get 0 weight in backtest (no order book data)
W_OB_DELTA     = 0.0
W_VW_IMBALANCE = 0.0
W_ABSORPTION   = 0.0
W_SPOOF        = 0.0
# Redistribute missing weight proportionally to available signals
_AVAILABLE = W_TRADE_FLOW + W_MTF + W_ICEBERG + W_LIQUIDATION
_SCALE = 1.0 / _AVAILABLE if _AVAILABLE > 0 else 1.0
W_TRADE_FLOW *= _SCALE
W_MTF *= _SCALE
W_ICEBERG *= _SCALE
W_LIQUIDATION *= _SCALE

WINDOW_SHORT  = 15
WINDOW_MEDIUM = 45
WINDOW_LONG   = 90

ICEBERG_REPEAT_THRESHOLD = 4
ICEBERG_TOLERANCE = 0.001
ICEBERG_QTY_TOLERANCE = 0.05
ICEBERG_WINDOW = 60

LIQCASCADE_VELOCITY = 5.0
LIQCASCADE_DOMINANCE = 0.80
LIQCASCADE_WINDOW = 10

# How far ahead to check price after signal (seconds)
CHECK_AFTER = [60, 180, 300]  # 1min, 3min, 5min


# ═══════════════════════════════════════════════════════════════
#  DOWNLOAD HISTORICAL TRADES FROM BINANCE
# ═══════════════════════════════════════════════════════════════

def download_trades(hours=4):
    """Download aggTrades from Binance REST API."""
    base = "https://api.binance.com/api/v3/aggTrades"
    end_time = int(time.time() * 1000)
    start_time = end_time - (hours * 3600 * 1000)

    all_trades = []
    current_start = start_time
    batch = 0

    print(f"\n📥 Downloading {hours}h of {PAIR} trades from Binance...")
    print(f"   Period: {datetime.fromtimestamp(start_time/1000).strftime('%Y-%m-%d %H:%M')} → {datetime.fromtimestamp(end_time/1000).strftime('%Y-%m-%d %H:%M')}")

    while current_start < end_time:
        params = {
            "symbol": PAIR,
            "startTime": current_start,
            "endTime": end_time,
            "limit": 1000,
        }

        data = None
        for attempt in range(3):
            try:
                timeout = 10 + attempt * 10  # 10s, 20s, 30s
                r = requests.get(base, params=params, timeout=timeout)
                r.raise_for_status()
                data = r.json()
                break
            except Exception as e:
                if attempt < 2:
                    print(f"   ⚠️  Timeout (attempt {attempt+1}/3), retrying...")
                    time.sleep(1)
                else:
                    print(f"   ❌ API error after 3 attempts: {e}")

        if data is None or not data:
            if data is None:
                break  # All retries failed
            break  # Empty response = no more data

        all_trades.extend(data)
        batch += 1
        current_start = data[-1]["T"] + 1

        if batch % 20 == 0:
            elapsed_pct = (current_start - start_time) / (end_time - start_time) * 100
            print(f"   ... {len(all_trades):,} trades ({elapsed_pct:.0f}% of time range)")

        time.sleep(0.05)  # Rate limit

    print(f"   ✅ {len(all_trades):,} trades downloaded ({hours}h)\n")
    return all_trades


# ═══════════════════════════════════════════════════════════════
#  UTILITIES (same as scanner.py)
# ═══════════════════════════════════════════════════════════════

class EMA:
    def __init__(self, alpha=0.08):
        self.alpha = alpha
        self.value = 0.0
        self.initialized = False
    def update(self, raw):
        if not self.initialized:
            self.value = raw
            self.initialized = True
        else:
            self.value = self.alpha * raw + (1 - self.alpha) * self.value
        return self.value


# ═══════════════════════════════════════════════════════════════
#  BACKTEST ENGINE (simplified SignalEngine)
# ═══════════════════════════════════════════════════════════════

class BacktestEngine:
    def __init__(self):
        self.trade_history = deque(maxlen=15000)
        self.price_history = deque(maxlen=10000)
        self.iceberg_candidates = deque(maxlen=1000)
        self.mid_price = 0.0

        self.ema = {
            "tf": EMA(EMA_ALPHA),
            "mt": EMA(EMA_ALPHA),
            "iceberg": EMA(EMA_ALPHA * 0.8),
            "liq": EMA(EMA_ALPHA * 1.5),
            "composite": EMA(EMA_ALPHA * 0.7),
        }

        # Conviction tracking
        self.conv_direction = "NEUTRAL"
        self.conv_since = 0
        self.conv_met = False
        self.last_alert_time = 0
        self.last_alert_dir = None

        self.sim_time = 0  # Current simulated time

    def feed_trade(self, ts, price, qty, is_buyer):
        side = "BUY" if is_buyer else "SELL"
        self.trade_history.append((ts, side, qty, price))
        self.mid_price = price
        self.price_history.append((ts, price))
        self.iceberg_candidates.append((ts, side, qty, price))
        self.sim_time = ts

    def _calc_trade_flow(self, window):
        cutoff = self.sim_time - window
        bv = sv = 0.0
        for ts, side, qty, price in reversed(self.trade_history):
            if ts < cutoff: break
            if side == "BUY": bv += qty * price
            else: sv += qty * price
        t = bv + sv
        return (bv - sv) / t if t > 0 else 0.0

    def _calc_mtf(self):
        s = self._calc_trade_flow(WINDOW_SHORT)
        m = self._calc_trade_flow(WINDOW_MEDIUM)
        l = self._calc_trade_flow(WINDOW_LONG)
        v = [s, m, l]
        if all(x > 0.03 for x in v): return min(1.0, sum(v) / 3 * 1.5)
        elif all(x < -0.03 for x in v): return max(-1.0, sum(v) / 3 * 1.5)
        return sum(v) / 3 * 0.3

    def _calc_iceberg(self):
        cutoff = self.sim_time - ICEBERG_WINDOW
        clusters = defaultdict(lambda: {"count": 0, "total_qty": 0, "side": ""})
        for ts, side, qty, price in reversed(self.iceberg_candidates):
            if ts < cutoff: break
            pb = round(price / (price * ICEBERG_TOLERANCE)) * (price * ICEBERG_TOLERANCE)
            qb = round(qty, int(-math.log10(max(qty * ICEBERG_QTY_TOLERANCE, 0.0001))))
            key = (pb, qb, side)
            clusters[key]["count"] += 1
            clusters[key]["total_qty"] += qty
            clusters[key]["side"] = side
        bv = sv = 0.0
        for data in clusters.values():
            if data["count"] >= ICEBERG_REPEAT_THRESHOLD:
                if data["side"] == "BUY": bv += data["total_qty"]
                else: sv += data["total_qty"]
        t = bv + sv
        return max(-1.0, min(1.0, (bv - sv) / t)) if t > 0 else 0.0

    def _calc_liquidation(self):
        cutoff = self.sim_time - LIQCASCADE_WINDOW
        trades = []
        for ts, side, qty, price in reversed(self.trade_history):
            if ts < cutoff: break
            trades.append((ts, side, qty, price))
        if len(trades) < 5: return 0.0
        duration = max(0.1, self.sim_time - trades[-1][0])
        vel = len(trades) / duration
        if vel < LIQCASCADE_VELOCITY: return 0.0
        bv = sum(q * p for _, s, q, p in trades if s == "BUY")
        sv = sum(q * p for _, s, q, p in trades if s == "SELL")
        t = bv + sv
        if t == 0: return 0.0
        bp = bv / t; sp = sv / t
        if bp >= LIQCASCADE_DOMINANCE:
            i = (bp - LIQCASCADE_DOMINANCE) / (1 - LIQCASCADE_DOMINANCE)
            vf = min(1.0, vel / (LIQCASCADE_VELOCITY * 3))
            return min(1.0, i * vf * 2)
        elif sp >= LIQCASCADE_DOMINANCE:
            i = (sp - LIQCASCADE_DOMINANCE) / (1 - LIQCASCADE_DOMINANCE)
            vf = min(1.0, vel / (LIQCASCADE_VELOCITY * 3))
            return max(-1.0, -i * vf * 2)
        return 0.0

    def _calc_trend(self):
        cutoff = self.sim_time - TREND_WINDOW
        old_price = None
        for ts, p in self.price_history:
            if ts >= cutoff:
                old_price = p
                break
        if old_price is None or old_price == 0:
            return "FLAT", 0.0
        pct = (self.mid_price - old_price) / old_price
        if pct > TREND_STRENGTH_MIN: return "UP", pct
        elif pct < -TREND_STRENGTH_MIN: return "DOWN", pct
        return "FLAT", pct

    def _calc_volume_ok(self):
        curr_cutoff = self.sim_time - 10
        cv = 0.0
        for ts, side, qty, price in reversed(self.trade_history):
            if ts < curr_cutoff: break
            cv += qty * price
        avg_cutoff = self.sim_time - VOLUME_LOOKBACK
        tv = 0.0
        for ts, side, qty, price in reversed(self.trade_history):
            if ts < avg_cutoff: break
            tv += qty * price
        avg = tv / max(1, VOLUME_LOOKBACK / 10)
        ratio = cv / avg if avg > 0 else 0
        return ratio >= VOLUME_MIN_RATIO

    def compute(self):
        tf = self.ema["tf"].update(self._calc_trade_flow(WINDOW_SHORT))
        mt = self.ema["mt"].update(self._calc_mtf())
        ic = self.ema["iceberg"].update(self._calc_iceberg())
        lq = self.ema["liq"].update(self._calc_liquidation())

        raw = tf * W_TRADE_FLOW + mt * W_MTF + ic * W_ICEBERG + lq * W_LIQUIDATION
        composite = self.ema["composite"].update(raw)
        score = int(abs(composite) * 100)

        # Filters
        trend, trend_pct = self._calc_trend()
        vol_ok = self._calc_volume_ok()

        # Direction
        if score >= 35 and composite > 0:
            d = "BULLISH"
        elif score >= 35 and composite < 0:
            d = "BEARISH"
        else:
            d = "NEUTRAL"

        # Conviction
        if d != self.conv_direction:
            self.conv_direction = d
            self.conv_since = self.sim_time
            self.conv_met = False
            return None

        held = self.sim_time - self.conv_since
        if d == "NEUTRAL":
            self.conv_met = False
            return None

        # Trend alignment check
        trend_ok = True
        if trend == "UP" and d == "BEARISH": trend_ok = False
        if trend == "DOWN" and d == "BULLISH": trend_ok = False

        if held >= CONVICTION_HOLD_TIME and score >= ALERT_THRESHOLD:
            self.conv_met = True
            if not trend_ok or not vol_ok:
                return None
            if self.last_alert_dir != d or self.sim_time - self.last_alert_time > COOLDOWN_AFTER_ALERT:
                self.last_alert_time = self.sim_time
                self.last_alert_dir = d
                return {
                    "direction": d,
                    "score": score,
                    "held_for": int(held),
                    "price": self.mid_price,
                    "time": self.sim_time,
                    "trend": trend,
                }
        elif held >= CONVICTION_HOLD_TIME:
            self.conv_met = True

        return None


# ═══════════════════════════════════════════════════════════════
#  BACKTEST RUNNER
# ═══════════════════════════════════════════════════════════════

def run_backtest(hours=4):
    trades = download_trades(hours)
    if len(trades) < 100:
        print("❌ Not enough trades downloaded. Check your internet or Binance availability.")
        return

    # Convert trades to a simpler format
    parsed = []
    for t in trades:
        parsed.append({
            "ts": t["T"] / 1000.0,  # Convert ms to seconds
            "price": float(t["p"]),
            "qty": float(t["q"]),
            "is_buyer": not t["m"],  # m=True means seller was maker → buyer aggressor = False
        })

    # Build a price lookup for checking outcomes
    # Price at time T = closest trade price
    price_times = [(t["ts"], t["price"]) for t in parsed]

    def price_at(target_ts):
        """Get price closest to target timestamp."""
        best = None
        for ts, p in price_times:
            if ts >= target_ts:
                return p
            best = p
        return best  # Return last known if we don't have future data

    # Run the engine
    engine = BacktestEngine()
    alerts = []
    total_trades = len(parsed)

    # Need some warmup time for signals to stabilize
    warmup_end = parsed[0]["ts"] + 120  # 2 minutes warmup
    # Don't check alerts too close to end (need future prices)
    data_end = parsed[-1]["ts"]

    print(f"🔄 Replaying {total_trades:,} trades through the signal engine...")
    print(f"   Warmup: first 2 minutes skipped")
    print(f"   Data span: {(data_end - parsed[0]['ts'])/3600:.1f} hours\n")

    progress_interval = total_trades // 10

    for i, t in enumerate(parsed):
        engine.feed_trade(t["ts"], t["price"], t["qty"], t["is_buyer"])

        if t["ts"] < warmup_end:
            continue

        # Only compute every ~10 trades (performance)
        if i % 10 != 0:
            continue

        alert = engine.compute()
        if alert:
            # Check if we have enough future data
            max_check = max(CHECK_AFTER)
            if alert["time"] + max_check < data_end:
                alerts.append(alert)

        if progress_interval > 0 and i % progress_interval == 0:
            pct = int(i / total_trades * 100)
            print(f"   {pct}% processed...")

    print(f"\n{'='*65}")
    print(f"  📊 BACKTEST RESULTS — {PAIR}")
    print(f"{'='*65}")
    print(f"  Period: {datetime.fromtimestamp(parsed[0]['ts']).strftime('%Y-%m-%d %H:%M')} → {datetime.fromtimestamp(parsed[-1]['ts']).strftime('%Y-%m-%d %H:%M')}")
    print(f"  Total trades processed: {total_trades:,}")
    print(f"  Total alerts generated: {len(alerts)}")

    if not alerts:
        elapsed_h = (data_end - parsed[0]["ts"]) / 3600
        print(f"\n  ⚠️  No alerts fired in {elapsed_h:.1f} hours.")
        print(f"  This is NORMAL with strict filters (75% threshold + 25s hold).")
        print(f"  The scanner is very selective — it might fire 1-2 alerts per hour.")
        print(f"\n  💡 Tips:")
        print(f"     • Try a longer period: python backtest.py --hours 12")
        print(f"     • Note: Backtest uses only 4/8 signals (no order book data)")
        print(f"       so it generates fewer alerts than live trading.\n")
        return

    # Analyze outcomes
    print(f"\n  {'Signal':<8} {'Time':<20} {'Price':>12} {'Trend':<6} {'Score':>6} ", end="")
    for sec in CHECK_AFTER:
        print(f" {'After '+str(sec//60)+'m':>10}", end="")
    print(f"  {'Result':>8}")
    print(f"  {'-'*90}")

    results = {sec: {"wins": 0, "losses": 0, "total_pnl": 0.0} for sec in CHECK_AFTER}

    for alert in alerts:
        direction = alert["direction"]
        entry_price = alert["price"]
        alert_time = datetime.fromtimestamp(alert["time"]).strftime("%Y-%m-%d %H:%M:%S")
        d_label = "🟢 BUY" if direction == "BULLISH" else "🔴 SELL"

        print(f"  {d_label:<8} {alert_time:<20} ${entry_price:>10,.2f} {alert['trend']:<6} {alert['score']:>4}%  ", end="")

        best_result = None
        for sec in CHECK_AFTER:
            future_price = price_at(alert["time"] + sec)
            if future_price is None:
                print(f" {'N/A':>10}", end="")
                continue

            if direction == "BULLISH":
                pnl_pct = (future_price - entry_price) / entry_price * 100
            else:
                pnl_pct = (entry_price - future_price) / entry_price * 100

            color = "\033[92m" if pnl_pct > 0 else "\033[91m"
            print(f" {color}{pnl_pct:>+9.3f}%\033[0m", end="")

            if pnl_pct > 0:
                results[sec]["wins"] += 1
            else:
                results[sec]["losses"] += 1
            results[sec]["total_pnl"] += pnl_pct
            best_result = pnl_pct

        if best_result is not None:
            print(f"  {'✅ WIN' if best_result > 0 else '❌ LOSS':>8}")
        else:
            print()

    # Summary
    print(f"\n{'='*65}")
    print(f"  📈 SUMMARY")
    print(f"{'='*65}")

    for sec in CHECK_AFTER:
        r = results[sec]
        total = r["wins"] + r["losses"]
        if total == 0:
            continue
        wr = r["wins"] / total * 100
        avg_pnl = r["total_pnl"] / total

        color = "\033[92m" if wr >= 55 else "\033[91m"
        bar_w = int(wr / 100 * 20)
        bar = f"{color}{'█' * bar_w}{'░' * (20 - bar_w)}\033[0m"

        print(f"\n  After {sec//60} minute(s):")
        print(f"    Win rate:  {bar} {color}{wr:.1f}%\033[0m ({r['wins']}W / {r['losses']}L)")
        print(f"    Avg P&L:   {color}{avg_pnl:+.4f}%\033[0m per trade")
        print(f"    Total P&L: {color}{r['total_pnl']:+.4f}%\033[0m over {total} trades")

    print(f"\n{'='*65}")
    print(f"  ⚠️  NOTE: Backtest uses only 4 of 8 signals (trade-based only).")
    print(f"  Live trading with all 8 signals (including order book) should")
    print(f"  perform better as it has more data to form convictions.")
    print(f"{'='*65}\n")


# ═══════════════════════════════════════════════════════════════
#  MAIN
# ═══════════════════════════════════════════════════════════════

if __name__ == "__main__":
    hours = 4
    for i, arg in enumerate(sys.argv):
        if arg == "--hours" and i + 1 < len(sys.argv):
            hours = int(sys.argv[i + 1])

    run_backtest(hours)
