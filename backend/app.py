from fastapi import FastAPI, UploadFile, File, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
import sqlite3
import pandas as pd
import io
from datetime import datetime, date
from typing import Optional, List
import json
import math
import re

app = FastAPI(title="Options Flow PRO - Combined Intelligence")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

DB_PATH = "options_pro.db"

def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    conn = get_db()
    
    # Source 1: Market CAP data
    conn.execute("""
        CREATE TABLE IF NOT EXISTS market_cap (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            upload_date TEXT NOT NULL,
            symbol TEXT NOT NULL,
            last_price REAL,
            pct_change_open REAL,
            call_premium REAL,
            put_premium REAL,
            call_delta REAL,
            put_delta REAL,
            call_put_ratio REAL,
            call_gamma REAL,
            put_gamma REAL,
            sigma2_pct_change REAL,
            volume INTEGER,
            avg_volume INTEGER,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(upload_date, symbol)
        )
    """)
    
    # Source 2: Unusual Whales individual trades
    conn.execute("""
        CREATE TABLE IF NOT EXISTS unusual_whales (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            upload_date TEXT NOT NULL,
            trade_date TEXT,
            trade_time TEXT,
            symbol TEXT NOT NULL,
            side TEXT,
            strike REAL,
            option_type TEXT,
            expiry TEXT,
            dte INTEGER,
            premium REAL,
            size INTEGER,
            volume INTEGER,
            open_interest INTEGER,
            implied_volatility REAL,
            delta REAL,
            gamma REAL,
            theta REAL,
            underlying_price REAL,
            bearish_or_bullish TEXT,
            sector TEXT,
            industry TEXT,
            marketcap REAL,
            tags TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    
    # Source 3: E*Trade volume data
    conn.execute("""
        CREATE TABLE IF NOT EXISTS etrade (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            upload_date TEXT NOT NULL,
            symbol TEXT NOT NULL,
            display_symbol TEXT,
            expiry TEXT,
            strike REAL,
            option_type TEXT,
            trade_price REAL,
            option_volume INTEGER,
            open_interest INTEGER,
            ask_price REAL,
            bid_price REAL,
            dte INTEGER,
            option_dollar_volume REAL,
            underlying_price REAL,
            stock_volume INTEGER,
            call_volume INTEGER,
            avg_call_volume REAL,
            call_volume_ratio REAL,
            avg_option_volume REAL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    
    # Combined daily summary (computed from all sources)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS combined_daily (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            upload_date TEXT NOT NULL,
            symbol TEXT NOT NULL,
            price REAL,
            pct_change REAL,
            
            -- Market CAP raw
            mc_call_premium REAL,
            mc_put_premium REAL,
            mc_call_delta REAL,
            mc_put_delta REAL,
            mc_call_gamma REAL,
            mc_put_gamma REAL,
            mc_call_put_ratio REAL,
            mc_volume INTEGER,
            mc_avg_volume INTEGER,
            
            -- Market CAP computed
            premium_imbalance REAL,
            delta_conviction REAL,
            smart_money_flow REAL,
            gamma_squeeze_score REAL,
            volume_spike REAL,
            
            -- Unusual Whales aggregated
            uw_total_premium REAL,
            uw_whale_count INTEGER,
            uw_bullish_count INTEGER,
            uw_bearish_count INTEGER,
            uw_bullish_pct REAL,
            uw_avg_dte REAL,
            uw_largest_trade REAL,
            uw_top_strike TEXT,
            
            -- E*Trade aggregated
            et_max_call_vol_ratio REAL,
            et_total_dollar_volume REAL,
            et_total_option_volume INTEGER,
            et_hot_strikes TEXT,
            
            -- Scoring
            mc_score REAL,
            uw_score REAL,
            et_score REAL,
            bonus_score REAL,
            combined_score REAL,
            
            -- Signals
            mc_bullish INTEGER,
            uw_bullish INTEGER,
            et_bullish INTEGER,
            sources_agree INTEGER,
            signal TEXT,
            signal_strength TEXT,
            
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(upload_date, symbol)
        )
    """)
    
    # Indexes
    conn.execute("CREATE INDEX IF NOT EXISTS idx_mc_date ON market_cap(upload_date)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_mc_symbol ON market_cap(symbol)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_uw_date ON unusual_whales(upload_date)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_uw_symbol ON unusual_whales(symbol)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_et_date ON etrade(upload_date)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_et_symbol ON etrade(symbol)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_cd_date ON combined_daily(upload_date)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_cd_symbol ON combined_daily(symbol)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_cd_score ON combined_daily(combined_score DESC)")
    
    conn.commit()
    conn.close()

init_db()

# ============== HELPER FUNCTIONS ==============

def safe_div(a, b, default=0):
    """Safe division avoiding divide by zero"""
    if b is None or b == 0:
        return default
    return a / b if a is not None else default

def parse_etrade_symbol(option_symbol):
    """Extract base symbol from E*Trade option symbol like MT----260116C00047000"""
    if not option_symbol:
        return None
    # Remove quotes and extract letters at start
    clean = str(option_symbol).strip().strip('"')
    match = re.match(r'^([A-Z]+)', clean)
    return match.group(1) if match else None

def get_local_date():
    """Get local date string"""
    now = datetime.now()
    return now.strftime('%Y-%m-%d')

# ============== COMPUTATION ENGINE ==============

def compute_combined_scores(upload_date: str):
    """Compute all metrics and scores for a given date"""
    conn = get_db()
    
    # Get all symbols from all sources for this date
    symbols = set()
    
    mc_rows = conn.execute("SELECT DISTINCT symbol FROM market_cap WHERE upload_date = ?", (upload_date,)).fetchall()
    symbols.update(r[0] for r in mc_rows)
    
    uw_rows = conn.execute("SELECT DISTINCT symbol FROM unusual_whales WHERE upload_date = ?", (upload_date,)).fetchall()
    symbols.update(r[0] for r in uw_rows)
    
    et_rows = conn.execute("SELECT DISTINCT symbol FROM etrade WHERE upload_date = ?", (upload_date,)).fetchall()
    symbols.update(r[0] for r in et_rows)
    
    # Clear existing combined data for this date
    conn.execute("DELETE FROM combined_daily WHERE upload_date = ?", (upload_date,))
    
    for symbol in symbols:
        # Get Market CAP data
        mc = conn.execute("SELECT * FROM market_cap WHERE upload_date = ? AND symbol = ?", 
                         (upload_date, symbol)).fetchone()
        
        # Get Unusual Whales aggregated
        uw_agg = conn.execute("""
            SELECT 
                COUNT(*) as trade_count,
                SUM(premium) as total_premium,
                MAX(premium) as largest_trade,
                AVG(dte) as avg_dte,
                SUM(CASE WHEN bearish_or_bullish = 'bullish' THEN 1 ELSE 0 END) as bullish_count,
                SUM(CASE WHEN bearish_or_bullish = 'bearish' THEN 1 ELSE 0 END) as bearish_count
            FROM unusual_whales 
            WHERE upload_date = ? AND symbol = ? AND premium >= 100000
        """, (upload_date, symbol)).fetchone()
        
        # Get top strike from UW
        uw_top = conn.execute("""
            SELECT strike, option_type, SUM(premium) as total
            FROM unusual_whales 
            WHERE upload_date = ? AND symbol = ?
            GROUP BY strike, option_type
            ORDER BY total DESC LIMIT 1
        """, (upload_date, symbol)).fetchone()
        
        # Get E*Trade aggregated
        et_agg = conn.execute("""
            SELECT 
                MAX(call_volume_ratio) as max_vol_ratio,
                SUM(option_dollar_volume) as total_dollar_vol,
                SUM(option_volume) as total_option_vol
            FROM etrade 
            WHERE upload_date = ? AND symbol = ?
        """, (upload_date, symbol)).fetchone()
        
        # Get E*Trade hot strikes
        et_hot = conn.execute("""
            SELECT strike, option_type, expiry, call_volume_ratio
            FROM etrade 
            WHERE upload_date = ? AND symbol = ? AND call_volume_ratio > 3
            ORDER BY call_volume_ratio DESC LIMIT 3
        """, (upload_date, symbol)).fetchall()
        
        # === COMPUTE METRICS ===
        
        # From Market CAP
        price = mc['last_price'] if mc else None
        pct_change = mc['pct_change_open'] if mc else None
        call_prem = mc['call_premium'] if mc else 0
        put_prem = mc['put_premium'] if mc else 0
        call_delta = mc['call_delta'] if mc else 0
        put_delta = mc['put_delta'] if mc else 0
        call_gamma = mc['call_gamma'] if mc else 0
        put_gamma = mc['put_gamma'] if mc else 0
        volume = mc['volume'] if mc else 0
        avg_volume = mc['avg_volume'] if mc else 1
        
        # 1. Premium Imbalance: (Call - Put) / (Call + Put), range -1 to +1
        total_prem = (call_prem or 0) + (put_prem or 0)
        premium_imbalance = safe_div((call_prem or 0) - (put_prem or 0), total_prem, 0)
        
        # 2. Delta Conviction: CallΔ / (|CallΔ| + |PutΔ|), range 0 to 1
        total_delta = abs(call_delta or 0) + abs(put_delta or 0)
        delta_conviction = safe_div(call_delta or 0, total_delta, 0.5)
        if delta_conviction < 0:
            delta_conviction = 0
        
        # 3. Smart Money Flow: (CallPrem × CallΔ) - (PutPrem × |PutΔ|)
        smart_money_flow = ((call_prem or 0) * (call_delta or 0)) - ((put_prem or 0) * abs(put_delta or 0))
        
        # 4. Gamma Squeeze Score (simplified - just gamma magnitude)
        gamma_squeeze_score = abs(call_gamma or 0) / 1000000 if call_gamma else 0
        
        # 5. Volume Spike: Volume / Avg Volume
        volume_spike = safe_div(volume, avg_volume, 1)
        
        # From Unusual Whales
        uw_total = uw_agg['total_premium'] or 0
        uw_count = uw_agg['trade_count'] or 0
        uw_bullish = uw_agg['bullish_count'] or 0
        uw_bearish = uw_agg['bearish_count'] or 0
        uw_bullish_pct = safe_div(uw_bullish, uw_bullish + uw_bearish, 0.5) * 100
        uw_avg_dte = uw_agg['avg_dte'] or 0
        uw_largest = uw_agg['largest_trade'] or 0
        uw_top_strike = f"${uw_top['strike']:.0f} {uw_top['option_type']}" if uw_top and uw_top['strike'] else None
        
        # From E*Trade
        et_max_ratio = et_agg['max_vol_ratio'] or 0
        et_total_dollar = et_agg['total_dollar_vol'] or 0
        et_total_vol = et_agg['total_option_vol'] or 0
        et_hot_str = json.dumps([{"strike": h['strike'], "type": h['option_type'], 
                                  "expiry": h['expiry'], "ratio": h['call_volume_ratio']} 
                                 for h in et_hot]) if et_hot else "[]"
        
        # === SCORING ===
        
        # Market CAP Score (0-35)
        mc_score = 0
        if mc:
            # Premium Imbalance: 0-15 pts
            mc_score += min(15, max(0, (premium_imbalance + 1) / 2 * 15))
            # Delta Conviction: 0-10 pts
            mc_score += min(10, delta_conviction * 10)
            # Smart Money Flow: 0-10 pts (log scale)
            if smart_money_flow > 0:
                smf_score = min(10, math.log10(smart_money_flow + 1) / 7 * 10)
                mc_score += max(0, smf_score)
        
        # Unusual Whales Score (0-35)
        uw_score = 0
        if uw_count > 0:
            # Whale Premium: 0-15 pts (log scale, $5M+ = 15)
            if uw_total > 0:
                uw_score += min(15, math.log10(uw_total + 1) / math.log10(5000000) * 15)
            # Bullish %: 0-10 pts
            uw_score += (uw_bullish_pct / 100) * 10
            # Whale Count: 0-10 pts
            uw_score += min(10, uw_count)
        
        # E*Trade Score (0-20)
        et_score = 0
        if et_max_ratio > 0:
            # Volume Ratio: 0-15 pts (10x = 15)
            et_score += min(15, et_max_ratio / 10 * 15)
            # Dollar Volume: 0-5 pts
            if et_total_dollar > 0:
                et_score += min(5, math.log10(et_total_dollar + 1) / 7 * 5)
        
        # Bonus Score (0-10)
        bonus_score = 0
        
        # Determine bullish/bearish for each source
        mc_bullish = 1 if premium_imbalance > 0.3 else (0 if premium_imbalance < -0.3 else -1)
        uw_bullish_sig = 1 if uw_bullish_pct > 60 else (0 if uw_bullish_pct < 40 else -1)
        et_bullish_sig = 1 if et_max_ratio > 3 else 0
        
        # Count agreeing sources
        sources_agree = 0
        if mc_bullish == 1:
            sources_agree += 1
        if uw_bullish_sig == 1:
            sources_agree += 1
        if et_bullish_sig == 1:
            sources_agree += 1
        
        # Bonus for agreement
        if sources_agree == 3:
            bonus_score += 10
        elif sources_agree == 2:
            bonus_score += 5
        
        # Near-term DTE bonus
        if uw_avg_dte and uw_avg_dte < 14:
            bonus_score += 2
        
        # Combined Score
        combined_score = mc_score + uw_score + et_score + bonus_score
        combined_score = min(100, max(0, combined_score))
        
        # Signal
        if combined_score >= 85:
            signal = "STRONG BUY"
            signal_strength = "strong"
        elif combined_score >= 70:
            signal = "BUY"
            signal_strength = "strong"
        elif combined_score >= 55:
            signal = "WATCH"
            signal_strength = "moderate"
        elif combined_score >= 40:
            signal = "NEUTRAL"
            signal_strength = "weak"
        elif combined_score >= 25:
            signal = "CAUTIOUS"
            signal_strength = "weak"
        else:
            signal = "BEARISH" if premium_imbalance < -0.3 else "QUIET"
            signal_strength = "weak"
        
        # Insert combined data
        conn.execute("""
            INSERT INTO combined_daily (
                upload_date, symbol, price, pct_change,
                mc_call_premium, mc_put_premium, mc_call_delta, mc_put_delta,
                mc_call_gamma, mc_put_gamma, mc_call_put_ratio, mc_volume, mc_avg_volume,
                premium_imbalance, delta_conviction, smart_money_flow, gamma_squeeze_score, volume_spike,
                uw_total_premium, uw_whale_count, uw_bullish_count, uw_bearish_count,
                uw_bullish_pct, uw_avg_dte, uw_largest_trade, uw_top_strike,
                et_max_call_vol_ratio, et_total_dollar_volume, et_total_option_volume, et_hot_strikes,
                mc_score, uw_score, et_score, bonus_score, combined_score,
                mc_bullish, uw_bullish, et_bullish, sources_agree, signal, signal_strength
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            upload_date, symbol, price, pct_change,
            call_prem, put_prem, call_delta, put_delta,
            call_gamma, put_gamma, mc['call_put_ratio'] if mc else None, volume, avg_volume,
            premium_imbalance, delta_conviction, smart_money_flow, gamma_squeeze_score, volume_spike,
            uw_total, uw_count, uw_bullish, uw_bearish,
            uw_bullish_pct, uw_avg_dte, uw_largest, uw_top_strike,
            et_max_ratio, et_total_dollar, et_total_vol, et_hot_str,
            mc_score, uw_score, et_score, bonus_score, combined_score,
            mc_bullish, uw_bullish_sig, et_bullish_sig, sources_agree, signal, signal_strength
        ))
    
    conn.commit()
    conn.close()
    return len(symbols)

# ============== UPLOAD ENDPOINTS ==============

@app.get("/")
def root():
    return {"status": "Options Flow PRO running", "port": 9080}

@app.post("/upload/marketcap")
async def upload_marketcap(file: UploadFile = File(...), upload_date: Optional[str] = None):
    """Upload Market CAP data"""
    try:
        contents = await file.read()
        df = pd.read_csv(io.BytesIO(contents)) if file.filename.endswith('.csv') else pd.read_excel(io.BytesIO(contents))
        
        col_map = {
            'Symbol': 'symbol', 'Last': 'last_price', '% Change from Open': 'pct_change_open',
            'Call Premium': 'call_premium', 'Put Premium': 'put_premium',
            'Cumulative Call Delta': 'call_delta', 'Cumulative Put Delta': 'put_delta',
            'Call Put Ratio': 'call_put_ratio', 'Cumulative Call Gamma': 'call_gamma',
            'Cumulative Put Gamma': 'put_gamma', 'Sigma 2 Percentage Change': 'sigma2_pct_change',
            'Volume': 'volume', 'Average Volume': 'avg_volume'
        }
        df = df.rename(columns=col_map)
        df['symbol'] = df['symbol'].astype(str).str.strip().str.strip('"').str.upper()
        
        date_val = upload_date or get_local_date()
        
        conn = get_db()
        conn.execute("DELETE FROM market_cap WHERE upload_date = ?", (date_val,))
        
        for _, row in df.iterrows():
            conn.execute("""
                INSERT INTO market_cap (upload_date, symbol, last_price, pct_change_open, call_premium,
                    put_premium, call_delta, put_delta, call_put_ratio, call_gamma, put_gamma,
                    sigma2_pct_change, volume, avg_volume)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (date_val, row.get('symbol'), row.get('last_price'), row.get('pct_change_open'),
                  row.get('call_premium'), row.get('put_premium'), row.get('call_delta'),
                  row.get('put_delta'), row.get('call_put_ratio'), row.get('call_gamma'),
                  row.get('put_gamma'), row.get('sigma2_pct_change'), row.get('volume'), row.get('avg_volume')))
        
        conn.commit()
        conn.close()
        
        compute_combined_scores(date_val)
        return {"status": "success", "source": "Market CAP", "rows": len(df), "date": date_val}
    except Exception as e:
        raise HTTPException(500, str(e))

@app.post("/upload/unusualwhales")
async def upload_unusualwhales(file: UploadFile = File(...), upload_date: Optional[str] = None):
    """Upload Unusual Whales flow data"""
    try:
        contents = await file.read()
        df = pd.read_csv(io.BytesIO(contents)) if file.filename.endswith('.csv') else pd.read_excel(io.BytesIO(contents))
        
        df['underlying_symbol'] = df['underlying_symbol'].astype(str).str.strip().str.upper()
        
        date_val = upload_date or get_local_date()
        
        conn = get_db()
        conn.execute("DELETE FROM unusual_whales WHERE upload_date = ?", (date_val,))
        
        for _, row in df.iterrows():
            conn.execute("""
                INSERT INTO unusual_whales (upload_date, trade_date, trade_time, symbol, side, strike,
                    option_type, expiry, dte, premium, size, volume, open_interest, implied_volatility,
                    delta, gamma, theta, underlying_price, bearish_or_bullish, sector, industry, marketcap, tags)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (date_val, row.get('date'), row.get('time'), row.get('underlying_symbol'),
                  row.get('side'), row.get('strike'), row.get('type'), row.get('expiry'),
                  row.get('DTE'), row.get('premium'), row.get('size'), row.get('volume'),
                  row.get('open_interest'), row.get('implied_volatility'), row.get('delta'),
                  row.get('gamma'), row.get('theta'), row.get('underlying_price'),
                  row.get('bearish_or_bullish'), row.get('sector'), row.get('industry_type'),
                  row.get('marketcap'), row.get('tags')))
        
        conn.commit()
        conn.close()
        
        compute_combined_scores(date_val)
        return {"status": "success", "source": "Unusual Whales", "rows": len(df), "date": date_val}
    except Exception as e:
        raise HTTPException(500, str(e))

@app.post("/upload/etrade")
async def upload_etrade(file: UploadFile = File(...), upload_date: Optional[str] = None):
    """Upload E*Trade volume data"""
    try:
        contents = await file.read()
        df = pd.read_csv(io.BytesIO(contents)) if file.filename.endswith('.csv') else pd.read_excel(io.BytesIO(contents))
        
        date_val = upload_date or get_local_date()
        
        conn = get_db()
        conn.execute("DELETE FROM etrade WHERE upload_date = ?", (date_val,))
        
        for _, row in df.iterrows():
            symbol = parse_etrade_symbol(row.get('Symbol'))
            if not symbol:
                continue
            
            # Parse numeric values, removing commas
            def parse_num(val):
                if pd.isna(val):
                    return None
                if isinstance(val, str):
                    return float(val.replace(',', ''))
                return float(val)
            
            conn.execute("""
                INSERT INTO etrade (upload_date, symbol, display_symbol, expiry, strike, option_type,
                    trade_price, option_volume, open_interest, ask_price, bid_price, dte,
                    option_dollar_volume, underlying_price, stock_volume, call_volume,
                    avg_call_volume, call_volume_ratio, avg_option_volume)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (date_val, symbol, row.get('Display Symbol'), row.get('Expiration Date'),
                  parse_num(row.get('Strike Price')), row.get('Option Type'),
                  parse_num(row.get('Trade Price')), parse_num(row.get('Volume, Option')),
                  parse_num(row.get('Open Interest, Option')), parse_num(row.get('Ask Price, Option')),
                  parse_num(row.get('Bid Price, Option')), parse_num(row.get('Days til Expiry')),
                  parse_num(row.get('Option Dollar Volume')), parse_num(row.get('Underlying Trade Price')),
                  parse_num(row.get('Volume')), parse_num(row.get('Call Volume')),
                  parse_num(row.get('Avg Call Volume')), parse_num(row.get('Call Volume Ratio')),
                  parse_num(row.get('Avg Option Volume'))))
        
        conn.commit()
        conn.close()
        
        compute_combined_scores(date_val)
        return {"status": "success", "source": "E*Trade", "rows": len(df), "date": date_val}
    except Exception as e:
        raise HTTPException(500, str(e))

# ============== DATA ENDPOINTS ==============

@app.get("/stats")
def get_stats():
    """Get overall statistics"""
    conn = get_db()
    stats = {}
    
    stats['market_cap_rows'] = conn.execute("SELECT COUNT(*) FROM market_cap").fetchone()[0]
    stats['unusual_whales_rows'] = conn.execute("SELECT COUNT(*) FROM unusual_whales").fetchone()[0]
    stats['etrade_rows'] = conn.execute("SELECT COUNT(*) FROM etrade").fetchone()[0]
    stats['combined_rows'] = conn.execute("SELECT COUNT(*) FROM combined_daily").fetchone()[0]
    stats['total_symbols'] = conn.execute("SELECT COUNT(DISTINCT symbol) FROM combined_daily").fetchone()[0]
    stats['total_dates'] = conn.execute("SELECT COUNT(DISTINCT upload_date) FROM combined_daily").fetchone()[0]
    stats['latest_date'] = conn.execute("SELECT MAX(upload_date) FROM combined_daily").fetchone()[0]
    
    # Counts by signal
    if stats['latest_date']:
        signal_counts = conn.execute("""
            SELECT signal, COUNT(*) FROM combined_daily 
            WHERE upload_date = ? GROUP BY signal
        """, (stats['latest_date'],)).fetchall()
        stats['signal_counts'] = {r[0]: r[1] for r in signal_counts}
        
        # Top 5 by score
        top5 = conn.execute("""
            SELECT symbol, price, combined_score, signal, sources_agree
            FROM combined_daily WHERE upload_date = ?
            ORDER BY combined_score DESC LIMIT 5
        """, (stats['latest_date'],)).fetchall()
        stats['top_5'] = [dict(r) for r in top5]
    
    conn.close()
    return stats

@app.get("/dates")
def get_dates():
    """Get available dates"""
    conn = get_db()
    rows = conn.execute("""
        SELECT upload_date, COUNT(*) as symbols FROM combined_daily 
        GROUP BY upload_date ORDER BY upload_date DESC
    """).fetchall()
    conn.close()
    return {"dates": [{"date": r[0], "symbols": r[1]} for r in rows]}

@app.get("/combined")
def get_combined(
    upload_date: Optional[str] = None,
    min_score: Optional[float] = None,
    min_vol_ratio: Optional[float] = None,
    sources: Optional[int] = None,
    signal: Optional[str] = None,
    limit: int = 500
):
    """Get combined daily data with filters"""
    conn = get_db()
    
    # Default to latest date
    if not upload_date:
        upload_date = conn.execute("SELECT MAX(upload_date) FROM combined_daily").fetchone()[0]
    
    query = "SELECT * FROM combined_daily WHERE upload_date = ?"
    params = [upload_date]
    
    if min_score:
        query += " AND combined_score >= ?"
        params.append(min_score)
    if min_vol_ratio:
        query += " AND et_max_call_vol_ratio >= ?"
        params.append(min_vol_ratio)
    if sources:
        query += " AND sources_agree >= ?"
        params.append(sources)
    if signal:
        query += " AND signal = ?"
        params.append(signal)
    
    query += " ORDER BY combined_score DESC LIMIT ?"
    params.append(limit)
    
    rows = conn.execute(query, params).fetchall()
    conn.close()
    
    return {"date": upload_date, "data": [dict(r) for r in rows]}

@app.get("/symbol/{symbol}")
def get_symbol_detail(symbol: str, upload_date: Optional[str] = None):
    """Get detailed data for a symbol"""
    conn = get_db()
    
    if not upload_date:
        upload_date = conn.execute("SELECT MAX(upload_date) FROM combined_daily").fetchone()[0]
    
    # Combined summary
    combined = conn.execute(
        "SELECT * FROM combined_daily WHERE upload_date = ? AND symbol = ?",
        (upload_date, symbol.upper())
    ).fetchone()
    
    # Market CAP raw
    market_cap = conn.execute(
        "SELECT * FROM market_cap WHERE upload_date = ? AND symbol = ?",
        (upload_date, symbol.upper())
    ).fetchone()
    
    # Unusual Whales trades
    uw_trades = conn.execute("""
        SELECT * FROM unusual_whales 
        WHERE upload_date = ? AND symbol = ?
        ORDER BY premium DESC
    """, (upload_date, symbol.upper())).fetchall()
    
    # E*Trade strikes
    et_strikes = conn.execute("""
        SELECT * FROM etrade 
        WHERE upload_date = ? AND symbol = ?
        ORDER BY call_volume_ratio DESC
    """, (upload_date, symbol.upper())).fetchall()
    
    # Historical data
    history = conn.execute("""
        SELECT upload_date, price, combined_score, signal, premium_imbalance, delta_conviction,
               uw_total_premium, uw_whale_count, uw_bullish_pct, et_max_call_vol_ratio, sources_agree
        FROM combined_daily WHERE symbol = ?
        ORDER BY upload_date DESC LIMIT 30
    """, (symbol.upper(),)).fetchall()
    
    conn.close()
    
    return {
        "symbol": symbol.upper(),
        "date": upload_date,
        "combined": dict(combined) if combined else None,
        "market_cap": dict(market_cap) if market_cap else None,
        "whale_trades": [dict(r) for r in uw_trades],
        "etrade_strikes": [dict(r) for r in et_strikes],
        "history": [dict(r) for r in history]
    }

@app.get("/symbol/{symbol}/history")
def get_symbol_history(symbol: str, days: int = 30):
    """Get historical combined data for charting"""
    conn = get_db()
    rows = conn.execute("""
        SELECT * FROM combined_daily WHERE symbol = ?
        ORDER BY upload_date ASC LIMIT ?
    """, (symbol.upper(), days)).fetchall()
    conn.close()
    return {"symbol": symbol.upper(), "history": [dict(r) for r in rows]}

@app.get("/whale-tape")
def get_whale_tape(upload_date: Optional[str] = None, min_premium: float = 500000, limit: int = 100):
    """Get whale trade tape"""
    conn = get_db()
    
    if not upload_date:
        upload_date = conn.execute("SELECT MAX(upload_date) FROM unusual_whales").fetchone()[0]
    
    rows = conn.execute("""
        SELECT * FROM unusual_whales 
        WHERE upload_date = ? AND premium >= ?
        ORDER BY premium DESC LIMIT ?
    """, (upload_date, min_premium, limit)).fetchall()
    
    # Summary stats
    summary = conn.execute("""
        SELECT COUNT(*) as count, SUM(premium) as total,
               SUM(CASE WHEN bearish_or_bullish = 'bullish' THEN 1 ELSE 0 END) as bullish,
               SUM(CASE WHEN bearish_or_bullish = 'bearish' THEN 1 ELSE 0 END) as bearish
        FROM unusual_whales WHERE upload_date = ? AND premium >= ?
    """, (upload_date, min_premium)).fetchone()
    
    conn.close()
    
    return {
        "date": upload_date,
        "trades": [dict(r) for r in rows],
        "summary": dict(summary) if summary else {}
    }

@app.get("/symbols/search")
def search_symbols(q: str, limit: int = 20):
    """Search symbols"""
    conn = get_db()
    rows = conn.execute(
        "SELECT DISTINCT symbol FROM combined_daily WHERE symbol LIKE ? ORDER BY symbol LIMIT ?",
        (f"%{q.upper()}%", limit)
    ).fetchall()
    conn.close()
    return {"symbols": [r[0] for r in rows]}

@app.get("/export")
def export_data(upload_date: Optional[str] = None):
    """Export combined data as CSV"""
    conn = get_db()
    
    if not upload_date:
        upload_date = conn.execute("SELECT MAX(upload_date) FROM combined_daily").fetchone()[0]
    
    df = pd.read_sql_query(
        "SELECT * FROM combined_daily WHERE upload_date = ? ORDER BY combined_score DESC",
        conn, params=(upload_date,)
    )
    conn.close()
    
    output = io.BytesIO()
    df.to_csv(output, index=False)
    output.seek(0)
    
    return StreamingResponse(
        output, media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename=combined_{upload_date}.csv"}
    )

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=9080)
