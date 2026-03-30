# Options Flow PRO - Combined Intelligence

## 🚀 Features

### 3 Data Sources Combined
1. **📊 Market CAP** (Your Google Sheets) - Call/Put Premium, Delta, Gamma
2. **🐋 Unusual Whales** - Individual whale trades, sentiment
3. **📈 E*Trade** - Volume ratios, hot strikes

### 5 Computed Alpha Metrics
| Metric | Formula | Signal |
|--------|---------|--------|
| **Premium Imbalance** | (Call-Put)/(Call+Put) | >0.5 = Bullish |
| **Delta Conviction** | CallΔ/(|CallΔ|+|PutΔ|) | >0.7 = Strong |
| **Smart Money Flow** | (CallPrem×CallΔ)-(PutPrem×|PutΔ|) | >0 = Bullish |
| **Volume Spike** | Vol/AvgVol | >3x = Unusual |
| **Whale Activity** | Count of >$100K trades | >5 = Hot |

### Combined Score (0-100)
- Market CAP: 35 points
- Unusual Whales: 35 points  
- E*Trade: 20 points
- Bonus (source agreement): 10 points

### Screens
1. **Dashboard** - Stats, Top 5, Upload
2. **Combined Table** - All symbols with all metrics
3. **Symbol Detail** - Deep dive with 3 source panels, whale trades, charts
4. **Whale Tape** - Live feed of large trades

## 🏃 Quick Start

```bash
cd options-pro
start.bat
```

Then:
1. Upload MarketCap.csv → 📊 Market CAP
2. Upload unusual_whales.csv → 🐋 Unusual Whales
3. Upload etrade.csv → 📈 E*Trade
4. View combined analysis!

## 📁 Files to Upload

| Source | File | Key Columns |
|--------|------|-------------|
| Market CAP | MarketCap.csv | Symbol, Call Premium, Delta, Gamma |
| Unusual Whales | flow_*.csv | underlying_symbol, premium, bearish_or_bullish |
| E*Trade | etrade_*.csv | Symbol, Call Volume Ratio |

## 🔌 Ports

| Service | Port |
|---------|------|
| Backend API | 9080 |
| Frontend | 9000 |

Different from V1 (8080/3000) - can run both!

## 📊 Signal Thresholds

| Score | Signal | Action |
|-------|--------|--------|
| 85-100 | 🟢 STRONG BUY | High conviction |
| 70-84 | 🟢 BUY | Good opportunity |
| 55-69 | 🟡 WATCH | Monitor |
| 40-54 | ⚪ NEUTRAL | Mixed signals |
| <40 | 🔴 BEARISH/QUIET | Avoid |

## 🎯 Best Practices

1. Upload all 3 sources for complete analysis
2. Look for 3/3 source agreement
3. Focus on Score 70+ with Vol Ratio 5x+
4. Check whale trades for strike confirmation
5. Track daily to see trends

Happy Trading! 💰
