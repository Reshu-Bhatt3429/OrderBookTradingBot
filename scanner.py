
import websocket
import json
import time
import logging
import os
import math
import threading
import gzip
from datetime import datetime
from collections import deque, defaultdict

# ╔══════════════════════════════════════════════════════════════════════╗
# ║            ADVANCED ORDER FLOW SCANNER v7 — BTC/USDT               ║
# ║  Core+Edge Scoring · 3 Filters · Data Recording · Alerts           ║
# ╚══════════════════════════════════════════════════════════════════════╝

# --- CONFIGURATION ---
PAIR = "btcusdt"
DEPTH = 20
SPEED = "100ms"

# --- CONVICTION ---
ALERT_THRESHOLD = 60          # Final score must be 60%+ to fire
CONVICTION_HOLD_TIME = 120    # Must hold 2 minutes (position system)
COOLDOWN_AFTER_ALERT = 180    # 3 min between same alerts
DISPLAY_INTERVAL = 5.0
EMA_ALPHA = 0.03              # Slow EMA for smoother signals

# --- EXIT SIGNALS ---
EXIT_SCORE_THRESHOLD = 30     # Exit when score drops below this (lenient)
EXIT_SCORE_HOLD = 30          # Score must stay below threshold for 30s
EXIT_FLIP_SCORE = 60          # Exit if opposite direction hits this score
EXIT_TIME_STOP = 1800         # 30 minutes max hold time

# --- TREND FILTER ---
TREND_WINDOW = 900            # 15-minute price trend window
TREND_STRENGTH_MIN = 0.0005   # Minimum 0.05% move to count as a trend
# If trend is UP:   only BUY signals pass
# If trend is DOWN:  only SELL signals pass
# If trend is FLAT:  both pass (range-bound scalping)

# --- VOLUME FILTER ---
VOLUME_LOOKBACK = 120         # 2-minute volume baseline
VOLUME_MIN_RATIO = 0.4        # Current volume must be 40%+ of average
# Below this = dead market, signals are unreliable

# --- CORE SIGNAL WEIGHTS (sum to 1.0) ---
# These are correlated, always-active signals that form the primary score.
CORE_W_TRADE_FLOW   = 0.25
CORE_W_OB_DELTA     = 0.15
CORE_W_VW_IMBALANCE = 0.20
CORE_W_MTF          = 0.15
CORE_W_VWAP         = 0.15
CORE_W_STRUCTURE    = 0.10

# --- EDGE SIGNAL BONUSES (added when agreeing with core direction) ---
# Each edge signal adds a flat bonus ONLY if it agrees. Never drags score down.
EDGE_BONUS_ABSORPTION   = 8   # +8% if absorption agrees
EDGE_BONUS_SPOOF        = 8   # +8% if spoof detection agrees
EDGE_BONUS_ICEBERG      = 8   # +8% if iceberg hunt agrees
EDGE_BONUS_LIQUIDATION  = 6   # +6% if liquidation cascade agrees
EDGE_AGREE_THRESHOLD    = 0.05  # Signal must exceed ±0.05 to count as "agreeing"

# --- WINDOWS ---
WINDOW_SHORT  = 60
WINDOW_MEDIUM = 180
WINDOW_LONG   = 300

# --- VWAP ---
VWAP_DISTANCE_THRESHOLD = 0.001  # 0.1% from VWAP is meaningful

# --- PRICE STRUCTURE ---
STRUCTURE_WINDOW = 900           # 15-minute window for HH/HL/LL/LH detection
STRUCTURE_SWING_PCT = 0.0003     # 0.03% minimum swing to count as a peak/trough

# --- ABSORPTION ---
ABSORPTION_WALL_THRESHOLD = 2.0
ABSORPTION_HIT_COUNT = 3

# --- SPOOF DETECTION ---
SPOOF_LIFETIME_MAX = 2.0
SPOOF_SIZE_MULTIPLE = 3.0
SPOOF_WINDOW = 30

# --- ICEBERG ---
ICEBERG_REPEAT_THRESHOLD = 4
ICEBERG_TOLERANCE = 0.001
ICEBERG_QTY_TOLERANCE = 0.05
ICEBERG_WINDOW = 60

# --- LIQUIDATION CASCADE ---
LIQCASCADE_VELOCITY = 5.0
LIQCASCADE_DOMINANCE = 0.80
LIQCASCADE_WINDOW = 10

# --- BINANCE ---
BINANCE_WS_HOST = "wss://stream.binance.com:9443"
RECONNECT_DELAY = 5
BINANCE_API_KEY = os.environ.get("BINANCE_API_KEY", "")

# --- DATA RECORDING ---
RECORD_DATA = True             # Set False to disable recording
RECORD_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "recorded_data")
RECORD_OB_INTERVAL = 1.0       # Save order book snapshot every 1 second (not every 100ms)
RECORD_SIGNAL_INTERVAL = 5.0   # Save signal snapshot every 5 seconds

# --- BEEP ALERT ---
BEEP_ENABLED = True            # Set False to disable beeping
BEEP_DURATION = 60             # Beep for 60 seconds after alert
BEEP_INTERVAL = 2.0            # Beep every 2 seconds

# --- LOGGING ---
LOG_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs")
os.makedirs(LOG_DIR, exist_ok=True)
log_filename = os.path.join(LOG_DIR, f"scanner_{datetime.now().strftime('%Y-%m-%d_%H-%M-%S')}.log")
file_logger = logging.getLogger("file_logger")
file_logger.setLevel(logging.INFO)
fh = logging.FileHandler(log_filename)
fh.setFormatter(logging.Formatter("%(asctime)s | %(message)s", datefmt="%Y-%m-%d %H:%M:%S"))
file_logger.addHandler(fh)
file_logger.propagate = False


# ═══════════════════════════════════════════════════════════════
#  DATA RECORDER — saves everything for future backtesting
# ═══════════════════════════════════════════════════════════════

class DataRecorder:
    """
    Records all raw data to compressed JSONL files:
      - trades.jsonl.gz     — every single aggTrade
      - orderbook.jsonl.gz  — order book snapshots (1/sec)
      - signals.jsonl.gz    — computed signals + filters (every 5s)
      - alerts.jsonl.gz     — every alert that fired
      - metadata.json       — session config for reproducibility

    Use this data to backtest ANY strategy in the future.
    """
    def __init__(self):
        ts = datetime.now().strftime('%Y-%m-%d_%H-%M-%S')
        self.session_dir = os.path.join(RECORD_DIR, f"session_{ts}")
        os.makedirs(self.session_dir, exist_ok=True)

        self.trade_file = gzip.open(os.path.join(self.session_dir, "trades.jsonl.gz"), "wt")
        self.ob_file = gzip.open(os.path.join(self.session_dir, "orderbook.jsonl.gz"), "wt")
        self.signal_file = gzip.open(os.path.join(self.session_dir, "signals.jsonl.gz"), "wt")
        self.alert_file = gzip.open(os.path.join(self.session_dir, "alerts.jsonl.gz"), "wt")

        self.last_ob_save = 0
        self.last_signal_save = 0
        self.trade_count = 0
        self.ob_count = 0
        self.signal_count = 0
        self.alert_count = 0

        # Save session metadata
        meta = {
            "pair": PAIR, "depth": DEPTH, "speed": SPEED,
            "start_time": ts,
            "config": {
                "alert_threshold": ALERT_THRESHOLD,
                "conviction_hold": CONVICTION_HOLD_TIME,
                "cooldown": COOLDOWN_AFTER_ALERT,
                "ema_alpha": EMA_ALPHA,
                "trend_window": TREND_WINDOW,
                "volume_lookback": VOLUME_LOOKBACK,
                "volume_min_ratio": VOLUME_MIN_RATIO,
                "core_weights": {
                    "trade_flow": CORE_W_TRADE_FLOW, "ob_delta": CORE_W_OB_DELTA,
                    "vw_imbalance": CORE_W_VW_IMBALANCE, "mtf": CORE_W_MTF,
                },
                "edge_bonuses": {
                    "absorption": EDGE_BONUS_ABSORPTION, "spoof": EDGE_BONUS_SPOOF,
                    "iceberg": EDGE_BONUS_ICEBERG, "liquidation": EDGE_BONUS_LIQUIDATION,
                },
                "edge_agree_threshold": EDGE_AGREE_THRESHOLD,
                "windows": [WINDOW_SHORT, WINDOW_MEDIUM, WINDOW_LONG],
            }
        }
        with open(os.path.join(self.session_dir, "metadata.json"), "w") as f:
            json.dump(meta, f, indent=2)

    def record_trade(self, data):
        """Save every single aggTrade with timestamp."""
        record = {
            "ts": time.time(),
            "p": data["p"],
            "q": data["q"],
            "m": data["m"],  # True = seller maker (buyer aggressor = NOT m)
            "T": data.get("T", int(time.time() * 1000)),
        }
        self.trade_file.write(json.dumps(record) + "\n")
        self.trade_count += 1
        # Flush periodically
        if self.trade_count % 500 == 0:
            self.trade_file.flush()

    def record_orderbook(self, data):
        """Save order book snapshot (throttled to 1/sec to save space)."""
        now = time.time()
        if now - self.last_ob_save < RECORD_OB_INTERVAL:
            return
        self.last_ob_save = now

        bids = data.get("bids", data.get("b", []))
        asks = data.get("asks", data.get("a", []))
        record = {
            "ts": now,
            "bids": bids,   # [[price, qty], ...]
            "asks": asks,
        }
        self.ob_file.write(json.dumps(record) + "\n")
        self.ob_count += 1
        if self.ob_count % 100 == 0:
            self.ob_file.flush()

    def record_signals(self, signals, conv_status):
        """Save computed signal values + filter states."""
        now = time.time()
        if now - self.last_signal_save < RECORD_SIGNAL_INTERVAL:
            return
        self.last_signal_save = now

        record = {
            "ts": now,
            "signals": {
                "trade_flow": round(signals["trade_flow"], 5),
                "ob_delta": round(signals["ob_delta"], 5),
                "vw_imbalance": round(signals["vw_imbalance"], 5),
                "absorption": round(signals["absorption"], 5),
                "mtf": round(signals["mtf"], 5),
                "spoof": round(signals["spoof"], 5),
                "iceberg": round(signals["iceberg"], 5),
                "liquidation": round(signals["liquidation"], 5),
                "composite": round(signals["composite"], 5),
                "score_pct": signals["score_pct"],
            },
            "filters": {
                "trend": signals["trend"],
                "trend_pct": round(signals["trend_pct"], 6),
                "vol_ratio": round(signals["vol_ratio"], 3),
                "vol_ok": signals["vol_ok"],
                "trend_ok": signals["trend_ok"],
            },
            "conviction": conv_status,
        }
        self.signal_file.write(json.dumps(record) + "\n")
        self.signal_count += 1
        if self.signal_count % 20 == 0:
            self.signal_file.flush()

    def record_alert(self, alert, signals):
        """Save every alert with full context."""
        record = {
            "ts": time.time(),
            "alert": alert,
            "signals_at_alert": {
                "trade_flow": round(signals["trade_flow"], 5),
                "ob_delta": round(signals["ob_delta"], 5),
                "vw_imbalance": round(signals["vw_imbalance"], 5),
                "absorption": round(signals["absorption"], 5),
                "mtf": round(signals["mtf"], 5),
                "spoof": round(signals["spoof"], 5),
                "iceberg": round(signals["iceberg"], 5),
                "liquidation": round(signals["liquidation"], 5),
                "composite": round(signals["composite"], 5),
            },
            "trend": signals["trend"],
            "vol_ratio": round(signals["vol_ratio"], 3),
        }
        self.alert_file.write(json.dumps(record) + "\n")
        self.alert_file.flush()
        self.alert_count += 1

    def get_stats(self):
        return {
            "trades": self.trade_count,
            "orderbooks": self.ob_count,
            "signals": self.signal_count,
            "alerts": self.alert_count,
            "dir": os.path.basename(self.session_dir),
        }

    def close(self):
        for f in [self.trade_file, self.ob_file, self.signal_file, self.alert_file]:
            try: f.close()
            except: pass


# ═══════════════════════════════════════════════════════════════
#  BEEP ALERT — audible alarm on signal fire
# ═══════════════════════════════════════════════════════════════

class BeepAlert:
    """
    Plays an audible beep every 2 seconds for 1 minute when an alert fires.
    Runs in a background thread so it doesn't block the scanner.
    Can be stopped early by calling stop().
    """
    def __init__(self):
        self._thread = None
        self._stop_event = threading.Event()

    def fire(self, direction, score):
        """Start beeping. If already beeping, restart the timer."""
        if not BEEP_ENABLED:
            return
        self.stop()  # Stop any existing beep
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._beep_loop,
            args=(direction, score),
            daemon=True
        )
        self._thread.start()

    def _beep_loop(self, direction, score):
        import subprocess
        start = time.time()
        label = f"{'BUY' if direction == 'BULLISH' else 'SELL'} [{score}%]"
        freq = 1000 if direction == "BULLISH" else 600  # Higher pitch for BUY, lower for SELL
        while time.time() - start < BEEP_DURATION:
            if self._stop_event.is_set():
                break
            try:
                # Short 0.3s beep using speaker-test
                proc = subprocess.Popen(
                    ["speaker-test", "-t", "sine", "-f", str(freq), "-l", "1"],
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
                )
                time.sleep(0.3)
                proc.kill()
                proc.wait()
            except:
                pass
            remaining = int(BEEP_DURATION - (time.time() - start))
            file_logger.info(f"🔔 BEEP: {label} — {remaining}s remaining")
            time.sleep(BEEP_INTERVAL)

    def stop(self):
        self._stop_event.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=1)

    def fire_exit(self, exit_type):
        """Fast triple-beep for exit signal — different pattern from entry."""
        if not BEEP_ENABLED:
            return
        self.stop()
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._exit_beep_loop,
            args=(exit_type,),
            daemon=True
        )
        self._thread.start()

    def _exit_beep_loop(self, exit_type):
        import subprocess
        start = time.time()
        # 30 seconds of fast triple beeps (distinct from entry)
        while time.time() - start < 30:
            if self._stop_event.is_set():
                break
            try:
                # Triple beep pattern: beep-beep-beep, pause, repeat
                for _ in range(3):
                    proc = subprocess.Popen(
                        ["speaker-test", "-t", "sine", "-f", "1200", "-l", "1"],
                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
                    )
                    time.sleep(0.15)
                    proc.kill()
                    proc.wait()
                    time.sleep(0.1)
            except:
                pass
            remaining = int(30 - (time.time() - start))
            file_logger.info(f"🔔 EXIT BEEP: {exit_type} — {remaining}s remaining")
            time.sleep(BEEP_INTERVAL)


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


class ConvictionTracker:
    def __init__(self, hold_time, cooldown):
        self.hold_time = hold_time
        self.cooldown = cooldown
        self.current_direction = "NEUTRAL"
        self.direction_since = time.time()
        self.last_alert_time = 0
        self.last_alert_dir = None
        self.conviction_met = False

    def update(self, composite, score, trend_ok):
        now = time.time()
        if score >= 35 and composite > 0:
            d = "BULLISH"
        elif score >= 35 and composite < 0:
            d = "BEARISH"
        else:
            d = "NEUTRAL"

        if d != self.current_direction:
            self.current_direction = d
            self.direction_since = now
            self.conviction_met = False
            return None

        held = now - self.direction_since
        if d == "NEUTRAL":
            self.conviction_met = False
            return None

        if held >= self.hold_time and score >= ALERT_THRESHOLD:
            self.conviction_met = True
            if not trend_ok:
                return None  # Conviction met but trend disagrees — block alert
            if self.last_alert_dir != d or now - self.last_alert_time > self.cooldown:
                self.last_alert_time = now
                self.last_alert_dir = d
                return {"direction": d, "score": score, "held_for": int(held)}
        elif held >= self.hold_time:
            self.conviction_met = True
        return None

    def get_status(self):
        held = time.time() - self.direction_since
        return {
            "direction": self.current_direction,
            "held_for": int(held),
            "needed": self.hold_time,
            "conviction": self.conviction_met,
        }


# ═══════════════════════════════════════════════════════════════
#  SIGNAL ENGINE — 8 SIGNALS + FILTERS
# ═══════════════════════════════════════════════════════════════

class SignalEngine:
    def __init__(self):
        self.trade_history = deque(maxlen=50000)  # Larger for longer windows
        self.delta_history = deque(maxlen=3000)
        self.prev_bids = {}
        self.prev_asks = {}
        self.current_bids = []
        self.current_asks = []
        self.mid_price = 0.0

        # Price history for trend filter (15-min window needs more data)
        self.price_history = deque(maxlen=30000)  # (ts, price)

        # Wall tracking
        self.wall_tracker = {}

        # Spoof detection
        self.ob_snapshot_history = deque(maxlen=50)
        self.spoof_events = deque(maxlen=500)

        # Iceberg detection
        self.iceberg_candidates = deque(maxlen=1000)

        # VWAP tracking (cumulative from session start)
        self.vwap_cum_vol = 0.0       # Cumulative volume
        self.vwap_cum_pv = 0.0        # Cumulative (price × volume)
        self.vwap_value = 0.0         # Current VWAP

        # Price structure tracking (swing highs/lows)
        self.swing_highs = deque(maxlen=100)  # (ts, price)
        self.swing_lows = deque(maxlen=100)   # (ts, price)
        self.structure_last_check = 0
        self.structure_check_interval = 10  # Check every 10 seconds

        # EMA smoothers
        self.ema = {
            "tf": EMA(EMA_ALPHA), "od": EMA(EMA_ALPHA),
            "vw": EMA(EMA_ALPHA), "ab": EMA(EMA_ALPHA),
            "mt": EMA(EMA_ALPHA),
            "spoof": EMA(EMA_ALPHA * 1.2),
            "iceberg": EMA(EMA_ALPHA * 0.8),
            "liq": EMA(EMA_ALPHA * 1.5),
            "vwap": EMA(EMA_ALPHA),
            "structure": EMA(EMA_ALPHA * 0.5),  # Very slow for structure
            "composite": EMA(EMA_ALPHA * 0.7),
        }

        self.conviction = ConvictionTracker(CONVICTION_HOLD_TIME, COOLDOWN_AFTER_ALERT)

        # Stats
        self.trade_count = 0
        self.book_updates = 0
        self.last_display_time = 0
        self.start_time = time.time()
        self.alerts_fired = 0
        self.alerts_blocked_trend = 0
        self.alerts_blocked_volume = 0
        self.latest_signals = {}
        self.edge_stats = {"spoofs": 0, "icebergs": 0, "cascades": 0}

        # Position tracking for exit signals
        self.position = None           # None = flat, dict = in position
        self.exit_score_since = 0      # When score first dropped below threshold
        self.exits_fired = 0

    # ── DATA INGESTION ───────────────────────────────────────────
    def process_trade(self, data):
        ts = time.time()
        price = float(data["p"])
        qty = float(data["q"])
        is_buyer = not data["m"]
        side = "BUY" if is_buyer else "SELL"
        self.trade_history.append((ts, side, qty, price))
        self.trade_count += 1
        if price > 0:
            self.mid_price = price
            self.price_history.append((ts, price))
            # Update VWAP
            self.vwap_cum_vol += qty
            self.vwap_cum_pv += price * qty
            if self.vwap_cum_vol > 0:
                self.vwap_value = self.vwap_cum_pv / self.vwap_cum_vol
        self.iceberg_candidates.append((ts, side, qty, price))

    def process_orderbook(self, data):
        bids = data.get("bids", data.get("b", []))
        asks = data.get("asks", data.get("a", []))
        if not bids or not asks:
            return
        self.current_bids = bids
        self.current_asks = asks
        self.book_updates += 1

        curr_bid = {float(b[0]): float(b[1]) for b in bids}
        curr_ask = {float(a[0]): float(a[1]) for a in asks}

        if self.prev_bids:
            bd = sum(curr_bid.values()) - sum(self.prev_bids.values())
            ad = sum(curr_ask.values()) - sum(self.prev_asks.values())
            self.delta_history.append((time.time(), bd, ad))

        best_bid = max(curr_bid.keys()) if curr_bid else 0
        best_ask = min(curr_ask.keys()) if curr_ask else 0
        if best_bid > 0 and best_ask > 0:
            self.mid_price = (best_bid + best_ask) / 2

        self._track_walls(curr_bid, curr_ask)
        self._detect_spoofs(curr_bid, curr_ask)
        self.ob_snapshot_history.append((time.time(), curr_bid.copy(), curr_ask.copy()))
        self.prev_bids = curr_bid
        self.prev_asks = curr_ask

    # ══════════════════════════════════════════════════════════════
    #  FILTERS — Gate signals before they become alerts
    # ══════════════════════════════════════════════════════════════

    def _calc_trend(self):
        """
        5-minute price trend. Returns:
          "UP"   — only allow BUY signals
          "DOWN" — only allow SELL signals
          "FLAT" — allow both (range-bound)
        Also returns the % change for display.
        """
        now = time.time()
        cutoff = now - TREND_WINDOW

        # Get oldest price in window
        old_price = None
        for ts, price in self.price_history:
            if ts >= cutoff:
                old_price = price
                break

        if old_price is None or old_price == 0 or self.mid_price == 0:
            return "FLAT", 0.0

        pct_change = (self.mid_price - old_price) / old_price

        if pct_change > TREND_STRENGTH_MIN:
            return "UP", pct_change
        elif pct_change < -TREND_STRENGTH_MIN:
            return "DOWN", pct_change
        else:
            return "FLAT", pct_change

    def _check_trend_alignment(self, direction, trend):
        """
        Returns True if the signal direction aligns with the trend.
        BUY + UP/FLAT = OK. BUY + DOWN = BLOCKED.
        SELL + DOWN/FLAT = OK. SELL + UP = BLOCKED.
        """
        if trend == "FLAT":
            return True
        if direction == "BULLISH" and trend == "UP":
            return True
        if direction == "BEARISH" and trend == "DOWN":
            return True
        return False

    def _calc_volume_regime(self):
        """
        Returns (current_volume, average_volume, ratio, is_sufficient).
        Blocks signals when volume is too low (dead market = unreliable signals).
        """
        now = time.time()

        # Current volume (last 10 seconds)
        curr_cutoff = now - 10
        curr_vol = 0.0
        for ts, side, qty, price in reversed(self.trade_history):
            if ts < curr_cutoff:
                break
            curr_vol += qty * price

        # Average volume per 10s over the lookback period
        avg_cutoff = now - VOLUME_LOOKBACK
        total_vol = 0.0
        for ts, side, qty, price in reversed(self.trade_history):
            if ts < avg_cutoff:
                break
            total_vol += qty * price

        periods = max(1, VOLUME_LOOKBACK / 10)
        avg_vol = total_vol / periods

        ratio = curr_vol / avg_vol if avg_vol > 0 else 0.0
        is_sufficient = ratio >= VOLUME_MIN_RATIO

        return curr_vol, avg_vol, ratio, is_sufficient

    # ══════════════════════════════════════════════════════════════
    #  CORE SIGNALS (1-5)
    # ══════════════════════════════════════════════════════════════

    def _calc_trade_flow(self, window):
        now = time.time()
        cutoff = now - window
        bv = sv = 0.0
        for ts, side, qty, price in reversed(self.trade_history):
            if ts < cutoff: break
            if side == "BUY": bv += qty * price
            else: sv += qty * price
        t = bv + sv
        return (bv - sv) / t if t > 0 else 0.0

    def _calc_ob_delta(self, window):
        now = time.time()
        cutoff = now - window
        bd = ad = 0.0
        for ts, b, a in reversed(self.delta_history):
            if ts < cutoff: break
            bd += b; ad += a
        net = bd - ad
        mag = abs(bd) + abs(ad)
        return max(-1.0, min(1.0, net / mag)) if mag > 0 else 0.0

    def _calc_vw_imbalance(self):
        if not self.current_bids or not self.current_asks or self.mid_price == 0:
            return 0.0
        wb = wa = 0.0
        for bid in self.current_bids:
            p, q = float(bid[0]), float(bid[1])
            w = max(0.01, 1.0 / (1.0 + abs(p - self.mid_price) / self.mid_price * 500))
            wb += q * w
        for ask in self.current_asks:
            p, q = float(ask[0]), float(ask[1])
            w = max(0.01, 1.0 / (1.0 + abs(p - self.mid_price) / self.mid_price * 500))
            wa += q * w
        t = wb + wa
        return (wb - wa) / t if t > 0 else 0.0

    def _track_walls(self, bid_dict, ask_dict):
        if not self.prev_bids: return
        ab = sum(bid_dict.values()) / max(len(bid_dict), 1)
        aa = sum(ask_dict.values()) / max(len(ask_dict), 1)
        for p, q in bid_dict.items():
            if q > ab * ABSORPTION_WALL_THRESHOLD:
                k = f"B_{p}"
                if k in self.wall_tracker:
                    pq = self.prev_bids.get(p, 0)
                    if pq > 0 and q >= pq * 0.8:
                        self.wall_tracker[k]["hits"] += 1
                        self.wall_tracker[k]["ts"] = time.time()
                else:
                    self.wall_tracker[k] = {"q": q, "hits": 0, "side": "B", "ts": time.time()}
        for p, q in ask_dict.items():
            if q > aa * ABSORPTION_WALL_THRESHOLD:
                k = f"A_{p}"
                if k in self.wall_tracker:
                    pq = self.prev_asks.get(p, 0)
                    if pq > 0 and q >= pq * 0.8:
                        self.wall_tracker[k]["hits"] += 1
                        self.wall_tracker[k]["ts"] = time.time()
                else:
                    self.wall_tracker[k] = {"q": q, "hits": 0, "side": "A", "ts": time.time()}
        now = time.time()
        self.wall_tracker = {k: v for k, v in self.wall_tracker.items() if now - v["ts"] < 60}

    def _calc_absorption(self):
        ba = aa = 0
        for w in self.wall_tracker.values():
            if w["hits"] >= ABSORPTION_HIT_COUNT:
                if w["side"] == "B": ba += w["hits"]
                else: aa += w["hits"]
        t = ba + aa
        return max(-1.0, min(1.0, (ba - aa) / t)) if t > 0 else 0.0

    def _calc_mtf(self):
        s = self._calc_trade_flow(WINDOW_SHORT)
        m = self._calc_trade_flow(WINDOW_MEDIUM)
        l = self._calc_trade_flow(WINDOW_LONG)
        v = [s, m, l]
        if all(x > 0.03 for x in v): return min(1.0, sum(v) / len(v) * 1.5)
        elif all(x < -0.03 for x in v): return max(-1.0, sum(v) / len(v) * 1.5)
        return sum(v) / len(v) * 0.3

    def _calc_vwap(self):
        """VWAP signal: price position relative to session VWAP.
        Above VWAP = bullish, below = bearish. Strength based on distance."""
        if self.vwap_value <= 0 or self.mid_price <= 0:
            return 0.0

        distance_pct = (self.mid_price - self.vwap_value) / self.vwap_value

        # Normalize: ±0.5% from VWAP maps to ±1.0
        signal = distance_pct / 0.005
        return max(-1.0, min(1.0, signal))

    def _calc_price_structure(self):
        """Price structure: detects HH/HL (bullish) or LH/LL (bearish) patterns.
        Uses rolling window of price data to find swing highs and lows."""
        now = time.time()

        # Only recalculate every few seconds (expensive)
        if now - self.structure_last_check < self.structure_check_interval:
            # Return last known value from EMA
            return self.ema["structure"].value

        self.structure_last_check = now
        cutoff = now - STRUCTURE_WINDOW

        # Get prices in window, sampled every 5 seconds
        prices = []
        last_bucket = 0
        for ts, price in self.price_history:
            if ts < cutoff:
                continue
            bucket = int(ts / 5)
            if bucket != last_bucket:
                prices.append((ts, price))
                last_bucket = bucket

        if len(prices) < 20:
            return 0.0

        # Find swing highs and lows using a simple 5-point pivot
        pivot_len = 5
        highs = []
        lows = []
        for i in range(pivot_len, len(prices) - pivot_len):
            ts_i, p_i = prices[i]
            window_prices = [prices[j][1] for j in range(i - pivot_len, i + pivot_len + 1)]
            if p_i == max(window_prices):
                highs.append((ts_i, p_i))
            if p_i == min(window_prices):
                lows.append((ts_i, p_i))

        if len(highs) < 2 or len(lows) < 2:
            return 0.0

        # Check last 2 swing highs and lows
        h1, h2 = highs[-2][1], highs[-1][1]
        l1, l2 = lows[-2][1], lows[-1][1]

        hh = h2 > h1 * (1 + STRUCTURE_SWING_PCT)  # Higher high
        hl = l2 > l1 * (1 + STRUCTURE_SWING_PCT)   # Higher low
        lh = h2 < h1 * (1 - STRUCTURE_SWING_PCT)   # Lower high
        ll = l2 < l1 * (1 - STRUCTURE_SWING_PCT)   # Lower low

        if hh and hl:
            return 1.0    # Strong bullish structure
        elif hh or hl:
            return 0.5    # Moderate bullish
        elif lh and ll:
            return -1.0   # Strong bearish structure
        elif lh or ll:
            return -0.5   # Moderate bearish
        return 0.0

    # ══════════════════════════════════════════════════════════════
    #  EDGE SIGNALS (6-8)
    # ══════════════════════════════════════════════════════════════

    def _detect_spoofs(self, curr_bid, curr_ask):
        now = time.time()
        if len(self.ob_snapshot_history) < 2: return
        avg_b = sum(curr_bid.values()) / max(len(curr_bid), 1)
        avg_a = sum(curr_ask.values()) / max(len(curr_ask), 1)
        min_sb = avg_b * SPOOF_SIZE_MULTIPLE
        min_sa = avg_a * SPOOF_SIZE_MULTIPLE
        for snap_ts, snap_b, snap_a in reversed(self.ob_snapshot_history):
            age = now - snap_ts
            if age > SPOOF_LIFETIME_MAX: break
            if age < 0.05: continue
            for p, q in snap_b.items():
                if q >= min_sb and curr_bid.get(p, 0) < q * 0.3:
                    self.spoof_events.append((now, "BID_SPOOF", q))
                    self.edge_stats["spoofs"] += 1
            for p, q in snap_a.items():
                if q >= min_sa and curr_ask.get(p, 0) < q * 0.3:
                    self.spoof_events.append((now, "ASK_SPOOF", q))
                    self.edge_stats["spoofs"] += 1

    def _calc_spoof_signal(self):
        now = time.time()
        cutoff = now - SPOOF_WINDOW
        ask_s = bid_s = 0.0
        for ts, side, size in reversed(self.spoof_events):
            if ts < cutoff: break
            r = 1.0 - (now - ts) / SPOOF_WINDOW
            if side == "ASK_SPOOF": ask_s += size * r
            else: bid_s += size * r
        t = ask_s + bid_s
        return max(-1.0, min(1.0, (ask_s - bid_s) / t)) if t > 0 else 0.0

    def _calc_iceberg_signal(self):
        now = time.time()
        cutoff = now - ICEBERG_WINDOW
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

    def _calc_liquidation_signal(self):
        now = time.time()
        cutoff = now - LIQCASCADE_WINDOW
        trades = []
        for ts, side, qty, price in reversed(self.trade_history):
            if ts < cutoff: break
            trades.append((ts, side, qty, price))
        if len(trades) < 5: return 0.0
        duration = max(0.1, now - trades[-1][0])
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
            self.edge_stats["cascades"] += 1
            return min(1.0, i * vf * 2)
        elif sp >= LIQCASCADE_DOMINANCE:
            i = (sp - LIQCASCADE_DOMINANCE) / (1 - LIQCASCADE_DOMINANCE)
            vf = min(1.0, vel / (LIQCASCADE_VELOCITY * 3))
            self.edge_stats["cascades"] += 1
            return max(-1.0, -i * vf * 2)
        return 0.0

    # ══════════════════════════════════════════════════════════════
    #  COMPOSITE + FILTERS
    # ══════════════════════════════════════════════════════════════

    def compute(self):
        # 10 signals → EMA smoothed
        tf = self.ema["tf"].update(self._calc_trade_flow(WINDOW_SHORT))
        od = self.ema["od"].update(self._calc_ob_delta(WINDOW_MEDIUM))
        vw = self.ema["vw"].update(self._calc_vw_imbalance())
        ab = self.ema["ab"].update(self._calc_absorption())
        mt = self.ema["mt"].update(self._calc_mtf())
        sp = self.ema["spoof"].update(self._calc_spoof_signal())
        ic = self.ema["iceberg"].update(self._calc_iceberg_signal())
        lq = self.ema["liq"].update(self._calc_liquidation_signal())
        vp = self.ema["vwap"].update(self._calc_vwap())
        st = self.ema["structure"].update(self._calc_price_structure())

        # ── CORE SCORE: weighted average of 6 correlated signals ──
        core_raw = (tf * CORE_W_TRADE_FLOW + od * CORE_W_OB_DELTA +
                    vw * CORE_W_VW_IMBALANCE + mt * CORE_W_MTF +
                    vp * CORE_W_VWAP + st * CORE_W_STRUCTURE)
        composite = self.ema["composite"].update(core_raw)
        core_score = int(abs(composite) * 100)

        # Determine core direction
        is_bullish = composite > 0

        # ── EDGE BONUSES: flat bonus for each agreeing edge signal ──
        edge_bonus = 0
        edge_count = 0
        edge_details = {}

        # Check each edge signal: agrees if it points same direction as core
        for name, value, bonus in [
            ("absorption", ab, EDGE_BONUS_ABSORPTION),
            ("spoof", sp, EDGE_BONUS_SPOOF),
            ("iceberg", ic, EDGE_BONUS_ICEBERG),
            ("liquidation", lq, EDGE_BONUS_LIQUIDATION),
        ]:
            if is_bullish and value > EDGE_AGREE_THRESHOLD:
                edge_bonus += bonus
                edge_count += 1
                edge_details[name] = True
            elif not is_bullish and value < -EDGE_AGREE_THRESHOLD:
                edge_bonus += bonus
                edge_count += 1
                edge_details[name] = True
            else:
                edge_details[name] = False

        # Final score = core + edge bonuses (capped at 100)
        score = min(100, core_score + edge_bonus)

        # Filters
        trend, trend_pct = self._calc_trend()
        curr_vol, avg_vol, vol_ratio, vol_ok = self._calc_volume_regime()

        # Determine if trend aligns with signal direction
        conv_status = self.conviction.get_status()
        trend_ok = self._check_trend_alignment(conv_status["direction"], trend)

        # Volume gate — if volume is too low, block all alerts
        if not vol_ok:
            trend_ok = False
            self.alerts_blocked_volume += 1

        self.latest_signals = {
            "trade_flow": tf, "ob_delta": od, "vw_imbalance": vw,
            "absorption": ab, "mtf": mt,
            "vwap": vp, "structure": st,
            "spoof": sp, "iceberg": ic, "liquidation": lq,
            "composite": composite, "score_pct": score,
            "core_score": core_score, "edge_bonus": edge_bonus,
            "edge_count": edge_count, "edge_details": edge_details,
            "trend": trend, "trend_pct": trend_pct,
            "vol_ratio": vol_ratio, "vol_ok": vol_ok,
            "trend_ok": trend_ok,
        }

        alert = self.conviction.update(composite, score, trend_ok)
        if alert:
            # Double-check: did trend block it?
            if not trend_ok:
                self.alerts_blocked_trend += 1
                alert = None

        return self.latest_signals, alert

    # ── DISPLAY ──────────────────────────────────────────────────
    def maybe_display(self):
        now = time.time()
        if now - self.last_display_time < DISPLAY_INTERVAL:
            return
        self.last_display_time = now

        signals, alert = self.compute()

        # Record signals snapshot periodically
        if recorder:
            conv = self.conviction.get_status()
            recorder.record_signals(signals, conv)

        composite = signals["composite"]
        score = signals["score_pct"]
        conv = self.conviction.get_status()
        uptime = int(now - self.start_time)
        ct = datetime.now().strftime("%H:%M:%S")
        ps = f"${self.mid_price:,.2f}" if self.mid_price > 0 else "..."

        def bar(v, w=12):
            f = int(abs(v) * w)
            c = "\033[92m" if v > 0 else "\033[91m" if v < 0 else "\033[90m"
            return f"{c}{'█' * f}{'░' * (w - f)}\033[0m"

        def arrow(v):
            return "\033[92m▲\033[0m" if v > 0.05 else "\033[91m▼\033[0m" if v < -0.05 else "\033[90m●\033[0m"

        walls = sum(1 for w in self.wall_tracker.values() if w["hits"] >= ABSORPTION_HIT_COUNT)

        # Trend display
        trend = signals["trend"]
        tpct = signals["trend_pct"] * 100
        if trend == "UP":
            trend_disp = f"\033[92m↑ UP ({tpct:+.2f}%) — BUY only\033[0m"
        elif trend == "DOWN":
            trend_disp = f"\033[91m↓ DN ({tpct:+.2f}%) — SELL only\033[0m"
        else:
            trend_disp = f"\033[90m→ FLAT ({tpct:+.2f}%) — Both OK\033[0m"

        # Volume display
        vr = signals["vol_ratio"]
        if signals["vol_ok"]:
            vol_disp = f"\033[92m✓ Active ({vr:.1f}x avg)\033[0m"
        else:
            vol_disp = f"\033[91m✗ Dead market ({vr:.1f}x avg) — BLOCKED\033[0m"

        # Conviction display (scale bar for 120s: each block = 10s, max 12 blocks)
        if conv["direction"] != "NEUTRAL":
            cc = "\033[92m" if conv["direction"] == "BULLISH" else "\033[91m"
            if conv["conviction"]:
                cd = f"{cc}✓ HELD {conv['held_for']}s\033[0m"
            else:
                total_blocks = 12
                fill = min(total_blocks, conv["held_for"] // 10)
                cb = "█" * fill + "░" * (total_blocks - fill)
                cd = f"\033[93m[{cb}] {conv['held_for']}s/{conv['needed']}s\033[0m"
        else:
            cd = f"\033[90mWaiting...\033[0m"

        blocked = self.alerts_blocked_trend + self.alerts_blocked_volume

        # Dashboard
        print(f"\033[2J\033[H", end="")
        # Edge status markers
        ed = signals.get("edge_details", {})
        def edge_mark(name):
            return "\033[92m✓\033[0m" if ed.get(name) else "\033[90m·\033[0m"

        # Score display
        cs = signals["core_score"]
        eb = signals["edge_bonus"]
        ec = signals["edge_count"]
        if score >= ALERT_THRESHOLD:
            sc_color = "\033[92;1m"
        elif score >= 40:
            sc_color = "\033[93m"
        else:
            sc_color = "\033[90m"
        score_disp = f"{sc_color}Core {cs}% + {eb}% edge ({ec}/4) = {score}%\033[0m"

        # VWAP display
        vwap_disp = f"${self.vwap_value:,.2f}" if self.vwap_value > 0 else "..."

        print("╔══════════════════════════════════════════════════════════════════════════╗")
        print(f"║  📊 ORDER FLOW SCANNER v7 — BTC/USDT                       [{ct}]  ║")
        print(f"║  Price: {ps:<16}  VWAP: {vwap_disp:<16}  Uptime: {uptime}s    ║")
        print(f"║  🎯 {score_disp}                  ║")
        print("╠══════════════════════════════════════════════════════════════════════════╣")
        print(f"║  \033[36m── CORE (6 signals, primary score) ──\033[0m                                ║")
        print(f"║  {arrow(signals['trade_flow'])} Trade Flow    {bar(signals['trade_flow'])}  {signals['trade_flow']:+.3f}  (25%)             ║")
        print(f"║  {arrow(signals['ob_delta'])} OB Delta      {bar(signals['ob_delta'])}  {signals['ob_delta']:+.3f}  (15%)             ║")
        print(f"║  {arrow(signals['vw_imbalance'])} VW Imbalance  {bar(signals['vw_imbalance'])}  {signals['vw_imbalance']:+.3f}  (20%)             ║")
        print(f"║  {arrow(signals['mtf'])} MTF Conflu.   {bar(signals['mtf'])}  {signals['mtf']:+.3f}  (15%)             ║")
        print(f"║  {arrow(signals['vwap'])} VWAP          {bar(signals['vwap'])}  {signals['vwap']:+.3f}  (15%)             ║")
        print(f"║  {arrow(signals['structure'])} Structure     {bar(signals['structure'])}  {signals['structure']:+.3f}  (10%)             ║")
        print(f"║  \033[35m── EDGE (bonus when agreeing) ──\033[0m                                       ║")
        print(f"║  {edge_mark('absorption')} Absorption    {bar(signals['absorption'])}  {signals['absorption']:+.3f}  +{EDGE_BONUS_ABSORPTION}%  ({walls} walls)  ║")
        print(f"║  {edge_mark('spoof')} Spoof Detect  {bar(signals['spoof'])}  {signals['spoof']:+.3f}  +{EDGE_BONUS_SPOOF}%  ({self.edge_stats['spoofs']} found) ║")
        print(f"║  {edge_mark('iceberg')} Iceberg Hunt  {bar(signals['iceberg'])}  {signals['iceberg']:+.3f}  +{EDGE_BONUS_ICEBERG}%               ║")
        print(f"║  {edge_mark('liquidation')} Liq. Cascade  {bar(signals['liquidation'])}  {signals['liquidation']:+.3f}  +{EDGE_BONUS_LIQUIDATION}%  ({self.edge_stats['cascades']} events) ║")
        print("╠══════════════════════════════════════════════════════════════════════════╣")
        print(f"║  \033[33m── FILTERS ──\033[0m                                                          ║")
        print(f"║  📈 Trend (15m): {trend_disp}                                ║")
        print(f"║  📊 Volume:      {vol_disp}                             ║")
        print(f"║  ⏱  Conviction:  {cd}                                    ║")
        print("╠══════════════════════════════════════════════════════════════════════════╣")

        if alert:
            self.alerts_fired += 1
            d = "BUY" if alert["direction"] == "BULLISH" else "SELL"
            reasons = self._reasons(signals, d)
            em = "🟢" if d == "BUY" else "🔴"
            ac = "\033[92;1m" if d == "BUY" else "\033[91;1m"
            print(f"║  {ac}{em} ═══ STRONG {d} [{alert['score']}%] held {alert['held_for']}s ═══\033[0m")
            print(f"║  {ac}    {reasons}\033[0m")
            print(f"║  {ac}    Trend: {trend} ✓  Volume: OK ✓  Conviction: {alert['held_for']}s ✓\033[0m")
            file_logger.info(f"🚨 ALERT: {d} [{alert['score']}%] held {alert['held_for']}s | {reasons} | Trend={trend} Vol={vr:.1f}x")
            # Record alert and trigger beep
            if recorder: recorder.record_alert(alert, signals)
            beeper.fire(alert["direction"], alert["score"])
            # Start tracking position for exit signals
            self.position = {
                "direction": alert["direction"],
                "entry_price": self.mid_price,
                "entry_time": now,
                "entry_score": alert["score"],
            }
            self.exit_score_since = 0
            file_logger.info(f"📍 POSITION OPENED: {d} at ${self.mid_price:,.2f}")
        elif self.position is not None:
            # ── EXIT SIGNAL LOGIC ──
            pos = self.position
            pos_dir = pos["direction"]
            pos_age = now - pos["entry_time"]
            entry_p = pos["entry_price"]
            curr_p = self.mid_price
            if pos_dir == "BULLISH":
                pnl_pct = (curr_p - entry_p) / entry_p * 100 if entry_p > 0 else 0
            else:
                pnl_pct = (entry_p - curr_p) / entry_p * 100 if entry_p > 0 else 0

            exit_reason = None

            # Exit 1: Signal flipped to opposite with 50%+ score
            if pos_dir == "BULLISH" and composite < 0 and score >= EXIT_FLIP_SCORE:
                exit_reason = f"SIGNAL FLIPPED BEARISH [{score}%]"
            elif pos_dir == "BEARISH" and composite > 0 and score >= EXIT_FLIP_SCORE:
                exit_reason = f"SIGNAL FLIPPED BULLISH [{score}%]"

            # Exit 2: Score dropped below threshold for EXIT_SCORE_HOLD seconds
            if score < EXIT_SCORE_THRESHOLD and exit_reason is None:
                if self.exit_score_since == 0:
                    self.exit_score_since = now
                elif now - self.exit_score_since >= EXIT_SCORE_HOLD:
                    exit_reason = f"SCORE FADED to {score}% for {EXIT_SCORE_HOLD}s"
            else:
                if score >= EXIT_SCORE_THRESHOLD:
                    self.exit_score_since = 0

            # Exit 3: Time stop
            if pos_age >= EXIT_TIME_STOP and exit_reason is None:
                exit_reason = f"TIME STOP — {int(pos_age)}s in position"

            if exit_reason:
                # Fire exit alert
                self.exits_fired += 1
                pnl_color = "\033[92m" if pnl_pct >= 0 else "\033[91m"
                d = "BUY" if pos_dir == "BULLISH" else "SELL"
                print(f"║  \033[93;1m  ⚠️  EXIT {d} — {exit_reason}\033[0m")
                print(f"║  \033[93;1m     Entry: ${entry_p:,.2f}  Now: ${curr_p:,.2f}  P&L: {pnl_color}{pnl_pct:+.3f}%\033[0m")
                file_logger.info(f"🚪 EXIT: {d} | {exit_reason} | Entry=${entry_p:,.2f} Exit=${curr_p:,.2f} PnL={pnl_pct:+.3f}%")
                if recorder: recorder.record_alert({"type": "EXIT", "reason": exit_reason, "pnl_pct": round(pnl_pct, 4), "direction": pos_dir}, signals)
                beeper.fire_exit(exit_reason)
                self.position = None
                self.exit_score_since = 0
            else:
                # Show position status
                d_label = "LONG" if pos_dir == "BULLISH" else "SHORT"
                pnl_color = "\033[92m" if pnl_pct >= 0 else "\033[91m"
                time_left = max(0, EXIT_TIME_STOP - int(pos_age))
                print(f"║  \033[96;1m  📍 IN {d_label} — Entry: ${entry_p:,.2f}  P&L: {pnl_color}{pnl_pct:+.3f}%\033[0m  \033[90m({int(pos_age)}s / {time_left}s left)\033[0m")
        elif conv["conviction"] and score >= ALERT_THRESHOLD and not signals["trend_ok"]:
            d = "BUY" if composite > 0 else "SELL"
            print(f"║  \033[91m  🚫 {d} signal BLOCKED — against {trend} trend\033[0m")
        elif conv["conviction"] and score >= ALERT_THRESHOLD and not signals["vol_ok"]:
            print(f"║  \033[91m  🚫 Signal BLOCKED — volume too low ({vr:.1f}x avg)\033[0m")
        elif conv["conviction"] and score >= ALERT_THRESHOLD:
            d = "BUY ↗" if composite > 0 else "SELL ↘"
            print(f"║  \033[93;1m  ⚡ READY: {d} [{score}%]\033[0m")
        elif conv["direction"] != "NEUTRAL":
            d = "Bullish" if conv["direction"] == "BULLISH" else "Bearish"
            remain = max(0, conv["needed"] - conv["held_for"])
            print(f"║  \033[93m  ⏳ {d} [{score}%] — {remain}s to conviction\033[0m")
        else:
            print(f"║  \033[90m  ⚪ NO SIGNAL — Stay flat [{score}%]\033[0m")

        print("╠══════════════════════════════════════════════════════════════════════════╣")
        rec_status = ""
        if recorder:
            rs = recorder.get_stats()
            rec_status = f" · 📹 {rs['trades']}T/{rs['orderbooks']}OB"
        print(f"║  Alerts: {self.alerts_fired}↑ {self.exits_fired}↓ · {blocked} blocked{rec_status} · Log: {os.path.basename(log_filename)[:20]}  ║")
        print("╚══════════════════════════════════════════════════════════════════════════╝")

        # File log
        log = (f"P={ps} TF={signals['trade_flow']:+.3f} D={signals['ob_delta']:+.3f} "
               f"VW={signals['vw_imbalance']:+.3f} Ab={signals['absorption']:+.3f} "
               f"MTF={signals['mtf']:+.3f} VP={signals['vwap']:+.3f} ST={signals['structure']:+.3f} "
               f"SP={signals['spoof']:+.3f} IC={signals['iceberg']:+.3f} LQ={signals['liquidation']:+.3f} "
               f"Core={cs}%+E{eb}%={score}% Trend={trend}({tpct:+.2f}%) "
               f"Vol={vr:.1f}x Conv={conv['direction']}({conv['held_for']}s)")
        file_logger.info(log)

    def _reasons(self, s, d):
        r = []
        if d == "BUY":
            if s["trade_flow"] > 0.1: r.append("Buyers aggressive")
            if s["ob_delta"] > 0.08: r.append("Bids growing")
            if s["vw_imbalance"] > 0.1: r.append("Book bid-heavy")
            if s["absorption"] > 0.08: r.append("Bid wall absorbing")
            if s["mtf"] > 0.08: r.append("All TFs agree")
            if s["vwap"] > 0.1: r.append("Above VWAP")
            if s["structure"] > 0.3: r.append("HH/HL structure")
            if s["spoof"] > 0.1: r.append("Ask spoofs (fake sellers)")
            if s["iceberg"] > 0.1: r.append("Hidden buy icebergs")
            if s["liquidation"] > 0.1: r.append("Short squeeze")
        else:
            if s["trade_flow"] < -0.1: r.append("Sellers aggressive")
            if s["ob_delta"] < -0.08: r.append("Asks growing")
            if s["vw_imbalance"] < -0.1: r.append("Book ask-heavy")
            if s["absorption"] < -0.08: r.append("Ask wall absorbing")
            if s["mtf"] < -0.08: r.append("All TFs agree")
            if s["vwap"] < -0.1: r.append("Below VWAP")
            if s["structure"] < -0.3: r.append("LH/LL structure")
            if s["spoof"] < -0.1: r.append("Bid spoofs (fake buyers)")
            if s["iceberg"] < -0.1: r.append("Hidden sell icebergs")
            if s["liquidation"] < -0.1: r.append("Long liquidation")
        return " + ".join(r) if r else "Confluence"


# ═══════════════════════════════════════════════════════════════
#  WEBSOCKET
# ═══════════════════════════════════════════════════════════════

engine = SignalEngine()
recorder = DataRecorder() if RECORD_DATA else None
beeper = BeepAlert()

def on_message(ws, message):
    data = json.loads(message)
    if "stream" in data:
        s = data["stream"]; p = data["data"]
        if "aggTrade" in s:
            engine.process_trade(p)
            if recorder: recorder.record_trade(p)
        elif "depth" in s:
            engine.process_orderbook(p)
            if recorder: recorder.record_orderbook(p)
    else:
        if "e" in data and data["e"] == "aggTrade":
            engine.process_trade(data)
            if recorder: recorder.record_trade(data)
        else:
            engine.process_orderbook(data)
            if recorder: recorder.record_orderbook(data)
    engine.maybe_display()

def on_error(ws, err): file_logger.error(f"Error: {err}")
def on_close(ws, c, m):
    file_logger.warning(f"Closed ({c})")
    print(f"\n\033[93m### Reconnecting in {RECONNECT_DELAY}s... ###\033[0m")
def on_open(ws):
    file_logger.info(f"Connected — {PAIR.upper()} v7 | Core+Edge scoring + 3 filters + recording + beep")

def build_url():
    streams = [f"{PAIR}@depth{DEPTH}@{SPEED}", f"{PAIR}@aggTrade"]
    return f"{BINANCE_WS_HOST}/stream?streams={'/'.join(streams)}"

if __name__ == "__main__":
    print("╔══════════════════════════════════════════════════════════════════════════╗")
    print("║          📊 ADVANCED ORDER FLOW SCANNER v7.0                            ║")
    print("║          Core+Edge Scoring · 3 Filters · Data Recorder · Alerts         ║")
    print("╠══════════════════════════════════════════════════════════════════════════╣")
    print(f"║  Pair: {PAIR.upper():<10}  Alert: {ALERT_THRESHOLD}%+  Conv: {CONVICTION_HOLD_TIME}s  Cooldown: {COOLDOWN_AFTER_ALERT}s     ║")
    print(f"║  Trend: 5m window   Volume: ≥{VOLUME_MIN_RATIO:.0%} of 2min avg                      ║")
    print("╠══════════════════════════════════════════════════════════════════════════╣")
    if RECORD_DATA:
        print(f"║  📹 Recording to: {os.path.basename(recorder.session_dir):<40}       ║")
        print("║     Saving: trades · orderbook · signals · alerts (all compressed)    ║")
    else:
        print("║  📹 Recording: DISABLED                                               ║")
    if BEEP_ENABLED:
        print(f"║  🔔 Beep alert: ON — will beep for {BEEP_DURATION}s on signal fire                 ║")
    else:
        print("║  🔔 Beep alert: OFF                                                   ║")
    print("╠══════════════════════════════════════════════════════════════════════════╣")
    print("║  ⏳ Buffering... trend needs ~60s of data, patience.                     ║")
    print("╚══════════════════════════════════════════════════════════════════════════╝\n")

    try:
        ws = websocket.WebSocketApp(build_url(),
            on_open=on_open, on_message=on_message,
            on_error=on_error, on_close=on_close)
        ws.run_forever(reconnect=RECONNECT_DELAY)
    except KeyboardInterrupt:
        print("\n\033[93mShutting down...\033[0m")
    finally:
        beeper.stop()
        if recorder:
            stats = recorder.get_stats()
            recorder.close()
            print(f"\n📹 Recording saved: {stats['trades']} trades, {stats['orderbooks']} OB snapshots, {stats['signals']} signals, {stats['alerts']} alerts")
            print(f"   Location: {recorder.session_dir}")