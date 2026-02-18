# 📊 How to Trade Off the Order Flow Scanner v7 (Position Mode)

## System Overview
This is a **15-30 minute position system**, not a scalper. Signals are slower, smoother, and higher conviction. The conviction bar takes **2 minutes** to fill.

## Scoring: Core + Edge

### 🎯 Core Score (6 signals)
| Signal | Weight | What it reads |
|---|---|---|
| Trade Flow | 25% | Who's crossing the spread aggressively |
| OB Delta | 15% | Bids vs asks growing/shrinking |
| VW Imbalance | 20% | Near-price order book balance |
| MTF Confluence | 15% | 60/180/300s windows all agree |
| **VWAP** | **15%** | Price vs session VWAP (institutional level) |
| **Structure** | **10%** | Higher-highs/lower-lows (15-min trend structure) |

### ⚡ Edge Bonuses (order book edge)
| Signal | Bonus | What it reads |
|---|---|---|
| Absorption | +8% | Walls absorbing aggression |
| Spoof Detection | +8% | Fake orders detected |
| Iceberg Hunt | +8% | Hidden whale activity |
| Liq. Cascade | +6% | Forced liquidation flow |

**Final Score = Core % + Edge Bonus %** (capped at 100%)

---

## The 3 Filters

| Filter | Setting | Purpose |
|---|---|---|
| 📈 Trend (15m) | 0.05% move | Only trade with the 15-min trend |
| 📊 Volume | ≥40% of avg | Block dead market signals |
| ⏱ Conviction | **120 seconds** | Score must hold 2 min before firing |

---

## Entry Rules
1. **🟢/🔴 STRONG alert** displayed (60%+ score, held 2+ min)
2. **Trend ✓** — signal aligns with 15-min trend
3. **Volume ✓** — market is active
4. **Chart confirms** — match with S/R levels

## Risk Management
- **Stop-loss:** 0.8-1.5% (wider for 30-min holds)
- **Take-profit:** 1.5-3.0% (bigger targets)
- **R:R:** Minimum 1:2
- **Max position:** 1-2% of account
- **Hold time:** 15-30 minutes typical
- **Time stop:** 30 minutes max

## Exit Signals (automatic)
1. Score drops below **30%** for **30 seconds** → Close
2. Signal flips opposite direction at **60%+** → Close immediately
3. **30-minute time stop** → Close regardless
