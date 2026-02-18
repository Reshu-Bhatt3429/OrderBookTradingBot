"""
BACKTEST COMPARISON — 65% vs 75% Threshold
Runs both thresholds on 1 month of BTC/USDT data.
$50 initial capital, 10x leverage.

Usage:
    python backtest_compare.py
"""

import json
import time
import math
import requests
import sys
from collections import deque, defaultdict
from datetime import datetime, timedelta

# ═══════════════════════════════════════════════════════════════
#  CONFIG
# ═══════════════════════════════════════════════════════════════

PAIR = "BTCUSDT"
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
W_OB_DELTA     = 0.0
W_VW_IMBALANCE = 0.0
W_ABSORPTION   = 0.0
W_SPOOF        = 0.0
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

# --- TRADING SIM CONFIG ---
INITIAL_CAPITAL = 50.0
LEVERAGE = 10
STOP_LOSS_PCT = 0.003    # 0.3% stop loss
TAKE_PROFIT_PCT = 0.006  # 0.6% take profit (2:1 R:R)
TRADE_HOLD_MAX = 300     # 5 min max hold
FEE_PCT = 0.0004         # 0.04% taker fee (Binance futures)

# Exit signal thresholds (from scanner)
EXIT_SCORE_THRESHOLD = 40
EXIT_FLIP_SCORE = 50


# ═══════════════════════════════════════════════════════════════
#  DOWNLOAD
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
                timeout = 15 + attempt * 15
                r = requests.get(base, params=params, timeout=timeout)
                r.raise_for_status()
                data = r.json()
                break
            except Exception as e:
                if attempt < 2:
                    print(f"   ⚠️  Timeout (attempt {attempt+1}/3), retrying...")
                    time.sleep(2)
                else:
                    print(f"   ❌ API error after 3 attempts: {e}")

        if data is None or not data:
            if data is None:
                break
            break

        all_trades.extend(data)
        batch += 1
        current_start = data[-1]["T"] + 1

        if batch % 50 == 0:
            elapsed_pct = (current_start - start_time) / (end_time - start_time) * 100
            print(f"   ... {len(all_trades):,} trades ({elapsed_pct:.0f}% of time range)")

        time.sleep(0.05)

    print(f"   ✅ {len(all_trades):,} trades downloaded ({hours}h)\n")
    return all_trades


# ═══════════════════════════════════════════════════════════════
#  UTILITIES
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
#  BACKTEST ENGINE
# ═══════════════════════════════════════════════════════════════

class BacktestEngine:
    def __init__(self, alert_threshold=75):
        self.alert_threshold = alert_threshold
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

        self.conv_direction = "NEUTRAL"
        self.conv_since = 0
        self.conv_met = False
        self.last_alert_time = 0
        self.last_alert_dir = None
        self.sim_time = 0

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

        trend, trend_pct = self._calc_trend()
        vol_ok = self._calc_volume_ok()

        if score >= 35 and composite > 0:
            d = "BULLISH"
        elif score >= 35 and composite < 0:
            d = "BEARISH"
        else:
            d = "NEUTRAL"

        if d != self.conv_direction:
            self.conv_direction = d
            self.conv_since = self.sim_time
            self.conv_met = False
            return None, score, composite

        held = self.sim_time - self.conv_since
        if d == "NEUTRAL":
            self.conv_met = False
            return None, score, composite

        trend_ok = True
        if trend == "UP" and d == "BEARISH": trend_ok = False
        if trend == "DOWN" and d == "BULLISH": trend_ok = False

        if held >= CONVICTION_HOLD_TIME and score >= self.alert_threshold:
            self.conv_met = True
            if not trend_ok or not vol_ok:
                return None, score, composite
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
                }, score, composite
        elif held >= CONVICTION_HOLD_TIME:
            self.conv_met = True

        return None, score, composite


# ═══════════════════════════════════════════════════════════════
#  TRADING SIMULATOR
# ═══════════════════════════════════════════════════════════════

class TradingSimulator:
    """Simulates trading with capital, leverage, SL/TP, and fees."""

    def __init__(self, capital, leverage, label=""):
        self.initial_capital = capital
        self.capital = capital
        self.leverage = leverage
        self.label = label

        self.position = None  # {"direction", "entry_price", "entry_time", "size_usd"}
        self.trades = []
        self.equity_curve = []  # (time, equity)
        self.max_equity = capital
        self.max_drawdown = 0.0
        self.wins = 0
        self.losses = 0
        self.total_pnl = 0.0
        self.liquidated = False

    def open_position(self, direction, price, ts):
        if self.position is not None or self.liquidated:
            return
        # Use full capital with leverage
        size_usd = self.capital * self.leverage
        # Pay entry fee
        fee = size_usd * FEE_PCT
        self.capital -= fee

        self.position = {
            "direction": direction,
            "entry_price": price,
            "entry_time": ts,
            "size_usd": size_usd,
        }

    def check_exit(self, price, ts, score=0, composite=0.0):
        """Check SL/TP/time stop and return exit info if triggered."""
        if self.position is None or self.liquidated:
            return None

        pos = self.position
        entry = pos["entry_price"]
        direction = pos["direction"]
        hold_time = ts - pos["entry_time"]

        if direction == "BULLISH":
            pnl_pct = (price - entry) / entry
        else:
            pnl_pct = (entry - price) / entry

        # Leveraged PnL
        lev_pnl_pct = pnl_pct * self.leverage

        # Check liquidation (lose 100% of margin)
        if lev_pnl_pct <= -0.95:
            self._close_position(price, ts, "LIQUIDATED", pnl_pct)
            self.liquidated = True
            return "LIQUIDATED"

        # Stop loss
        if pnl_pct <= -STOP_LOSS_PCT:
            self._close_position(price, ts, "STOP_LOSS", pnl_pct)
            return "STOP_LOSS"

        # Take profit
        if pnl_pct >= TAKE_PROFIT_PCT:
            self._close_position(price, ts, "TAKE_PROFIT", pnl_pct)
            return "TAKE_PROFIT"

        # Time stop (5 min)
        if hold_time >= TRADE_HOLD_MAX:
            self._close_position(price, ts, "TIME_STOP", pnl_pct)
            return "TIME_STOP"

        # Score-based exit: score drops below threshold
        if score > 0 and score < EXIT_SCORE_THRESHOLD:
            self._close_position(price, ts, "SCORE_EXIT", pnl_pct)
            return "SCORE_EXIT"

        # Flip exit: opposite direction gaining strength
        if composite != 0:
            if direction == "BULLISH" and composite < 0 and abs(int(composite * 100)) >= EXIT_FLIP_SCORE:
                self._close_position(price, ts, "FLIP_EXIT", pnl_pct)
                return "FLIP_EXIT"
            if direction == "BEARISH" and composite > 0 and abs(int(composite * 100)) >= EXIT_FLIP_SCORE:
                self._close_position(price, ts, "FLIP_EXIT", pnl_pct)
                return "FLIP_EXIT"

        return None

    def _close_position(self, price, ts, reason, pnl_pct):
        pos = self.position
        size_usd = pos["size_usd"]

        # Dollar PnL (leveraged already implicit in size_usd)
        dollar_pnl = size_usd * pnl_pct
        # Exit fee
        fee = size_usd * FEE_PCT
        self.capital += dollar_pnl - fee

        if dollar_pnl > 0:
            self.wins += 1
        else:
            self.losses += 1

        self.total_pnl += dollar_pnl
        self.equity_curve.append((ts, self.capital))

        # Track max drawdown
        if self.capital > self.max_equity:
            self.max_equity = self.capital
        dd = (self.max_equity - self.capital) / self.max_equity * 100
        if dd > self.max_drawdown:
            self.max_drawdown = dd

        self.trades.append({
            "direction": pos["direction"],
            "entry_price": pos["entry_price"],
            "exit_price": price,
            "entry_time": pos["entry_time"],
            "exit_time": ts,
            "pnl_pct": pnl_pct * 100,
            "pnl_dollar": dollar_pnl,
            "reason": reason,
            "capital_after": self.capital,
        })

        self.position = None

    def get_summary(self):
        total = self.wins + self.losses
        wr = (self.wins / total * 100) if total > 0 else 0
        roi = ((self.capital - self.initial_capital) / self.initial_capital) * 100
        return {
            "total_trades": total,
            "wins": self.wins,
            "losses": self.losses,
            "win_rate": wr,
            "initial_capital": self.initial_capital,
            "final_capital": self.capital,
            "total_pnl": self.total_pnl,
            "roi": roi,
            "max_drawdown": self.max_drawdown,
            "liquidated": self.liquidated,
        }


# ═══════════════════════════════════════════════════════════════
#  BACKTEST RUNNER (COMPARISON)
# ═══════════════════════════════════════════════════════════════

def run_comparison(hours=720):
    trades = download_trades(hours)
    if len(trades) < 100:
        print("❌ Not enough trades downloaded.")
        return

    parsed = []
    for t in trades:
        parsed.append({
            "ts": t["T"] / 1000.0,
            "price": float(t["p"]),
            "qty": float(t["q"]),
            "is_buyer": not t["m"],
        })

    data_end = parsed[-1]["ts"]
    warmup_end = parsed[0]["ts"] + 120

    thresholds = [65, 75]
    engines = {}
    sims = {}

    for th in thresholds:
        engines[th] = BacktestEngine(alert_threshold=th)
        sims[th] = TradingSimulator(INITIAL_CAPITAL, LEVERAGE, label=f"{th}%")

    total = len(parsed)
    print(f"🔄 Replaying {total:,} trades through BOTH engines (65% and 75%)...")
    print(f"   Data span: {(data_end - parsed[0]['ts'])/3600:.1f} hours")
    print(f"   Capital: ${INITIAL_CAPITAL}, Leverage: {LEVERAGE}x")
    print(f"   SL: {STOP_LOSS_PCT*100:.1f}% | TP: {TAKE_PROFIT_PCT*100:.1f}% | Max hold: {TRADE_HOLD_MAX//60}min\n")

    progress_interval = max(1, total // 10)

    for i, t in enumerate(parsed):
        for th in thresholds:
            engines[th].feed_trade(t["ts"], t["price"], t["qty"], t["is_buyer"])

        if t["ts"] < warmup_end:
            continue

        if i % 10 != 0:
            # Still check exits every trade for accuracy
            for th in thresholds:
                if sims[th].position:
                    sims[th].check_exit(t["price"], t["ts"])
            continue

        for th in thresholds:
            alert, score, composite = engines[th].compute()

            # Check exits with current score/composite
            if sims[th].position:
                sims[th].check_exit(t["price"], t["ts"], score, composite)

            # Open new position on alert
            if alert and not sims[th].position and not sims[th].liquidated:
                sims[th].open_position(alert["direction"], alert["price"], alert["time"])

        if progress_interval > 0 and i % progress_interval == 0:
            pct = int(i / total * 100)
            print(f"   {pct}% processed...")

    # Force close any open positions at end
    for th in thresholds:
        if sims[th].position:
            sims[th]._close_position(parsed[-1]["price"], parsed[-1]["ts"], "END_OF_DATA",
                (parsed[-1]["price"] - sims[th].position["entry_price"]) / sims[th].position["entry_price"]
                if sims[th].position["direction"] == "BULLISH" else
                (sims[th].position["entry_price"] - parsed[-1]["price"]) / sims[th].position["entry_price"])

    # ═══════════════════════════════════════════════════════════════
    #  RESULTS
    # ═══════════════════════════════════════════════════════════════

    print(f"\n{'='*70}")
    print(f"  📊 BACKTEST COMPARISON — {PAIR} — ${INITIAL_CAPITAL} × {LEVERAGE}x")
    print(f"{'='*70}")
    period_start = datetime.fromtimestamp(parsed[0]["ts"]).strftime('%Y-%m-%d %H:%M')
    period_end = datetime.fromtimestamp(parsed[-1]["ts"]).strftime('%Y-%m-%d %H:%M')
    print(f"  Period: {period_start} → {period_end}")
    print(f"  Total raw trades: {total:,}")
    print(f"  SL: {STOP_LOSS_PCT*100:.1f}% | TP: {TAKE_PROFIT_PCT*100:.1f}% | Fee: {FEE_PCT*100:.3f}%\n")

    for th in thresholds:
        s = sims[th].get_summary()
        print(f"  {'─'*60}")
        print(f"  🎯 THRESHOLD: {th}%")
        print(f"  {'─'*60}")
        print(f"  Trades taken:    {s['total_trades']}")
        print(f"  Wins / Losses:   {s['wins']}W / {s['losses']}L")

        if s['total_trades'] > 0:
            wr_color = "\033[92m" if s['win_rate'] >= 55 else "\033[91m"
            bar_w = int(s['win_rate'] / 100 * 20)
            bar = f"{wr_color}{'█' * bar_w}{'░' * (20 - bar_w)}\033[0m"
            print(f"  Win rate:        {bar} {wr_color}{s['win_rate']:.1f}%\033[0m")

        roi_color = "\033[92m" if s['roi'] >= 0 else "\033[91m"
        print(f"  Initial capital: ${s['initial_capital']:.2f}")
        print(f"  Final capital:   {roi_color}${s['final_capital']:.2f}\033[0m")
        print(f"  ROI:             {roi_color}{s['roi']:+.1f}%\033[0m")
        print(f"  Total P&L:       {roi_color}${s['total_pnl']:+.2f}\033[0m")
        print(f"  Max drawdown:    \033[91m{s['max_drawdown']:.1f}%\033[0m")

        if s['liquidated']:
            print(f"  ⚠️  LIQUIDATED!")
        print()

        # Show individual trades
        if sims[th].trades:
            print(f"  Trade Log ({th}% threshold):")
            print(f"  {'#':<4} {'Dir':<6} {'Entry':>12} {'Exit':>12} {'P&L%':>8} {'P&L$':>8} {'Exit Reason':<14} {'Capital':>10}")
            print(f"  {'─'*80}")
            for j, trade in enumerate(sims[th].trades):
                d = "🟢BUY" if trade["direction"] == "BULLISH" else "🔴SELL"
                pnl_c = "\033[92m" if trade["pnl_dollar"] > 0 else "\033[91m"
                print(f"  {j+1:<4} {d:<6} ${trade['entry_price']:>10,.2f} ${trade['exit_price']:>10,.2f} "
                      f"{pnl_c}{trade['pnl_pct']:>+7.3f}%\033[0m {pnl_c}${trade['pnl_dollar']:>+7.2f}\033[0m "
                      f"{trade['reason']:<14} ${trade['capital_after']:>9.2f}")
            print()

    # Exit reason breakdown
    for th in thresholds:
        if sims[th].trades:
            reasons = defaultdict(int)
            for trade in sims[th].trades:
                reasons[trade["reason"]] += 1
            print(f"  Exit reasons ({th}%): ", end="")
            print(" | ".join(f"{r}: {c}" for r, c in sorted(reasons.items(), key=lambda x: -x[1])))

    print(f"\n{'='*70}")
    print(f"  ⚠️  NOTE: Backtest uses only 4 of 8 signals (trade-based only).")
    print(f"  Live trading with order book data would have more signal accuracy.")
    print(f"{'='*70}\n")


# ═══════════════════════════════════════════════════════════════
#  MAIN
# ═══════════════════════════════════════════════════════════════

if __name__ == "__main__":
    hours = 720  # 30 days default
    for i, arg in enumerate(sys.argv):
        if arg == "--hours" and i + 1 < len(sys.argv):
            hours = int(sys.argv[i + 1])

    run_comparison(hours)
