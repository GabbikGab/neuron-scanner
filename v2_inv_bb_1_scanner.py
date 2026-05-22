import aiohttp
import asyncio
import pandas as pd
import signal
from datetime import datetime, timedelta
from pathlib import Path
import ssl
import certifi

# ================= НАСТРОЙКИ =================
INVERT_SIGNALS = True
MIN_CONFIDENCE = 70
MIN_VOLUME = 1000000
SCAN_INTERVAL = 60
CACHE_MINUTES = 15

# ================= ГЛОБАЛЬНЫЕ ПЕРЕМЕННЫЕ =================
shutdown_flag = False
telegram_session = None

# ================= ЛОГИРОВАНИЕ =================
def log_signal(signal):
    script_dir = Path(__file__).parent
    log_file = script_dir / "v2_inv_bb_1_scanner_log.txt"
    with open(log_file, "a", encoding="utf-8") as f:
        f.write(f"\n{'='*50}")
        f.write(f"\n{datetime.now().strftime('%Y-%m-%d %H:%M')}")
        f.write(f"\nМонета: {signal['symbol']}")
        f.write(f"\nСторона: {signal['side']}")
        f.write(f"\nВход: {signal['entry']:.6f}")
        f.write(f"\nTP1: {signal['tp1']:.6f}")
        f.write(f"\nTP2: {signal['tp2']:.6f}")
        f.write(f"\nTP3: {signal['tp3']:.6f}")
        f.write(f"\nSL: {signal['sl']:.6f}")
        f.write(f"\nСила: {signal['strength']}/100")
        if signal.get('original_side'):
            f.write(f"\nОригинал: {signal['original_side']} → инвертировано")
        f.write(f"\n{'='*50}\n")

BASE = "https://api.bybit.com"
TELEGRAM_TOKEN = "8680205124:AAEbj_QkAs3j6b7wLt2HgOdV_af2QpsXIko"
TELEGRAM_CHAT = "3994615"

sent_cache = {}
cycle_sent = set()
SEMAPHORE = asyncio.Semaphore(15)

def handle_shutdown(signum, frame):
    global shutdown_flag
    print("\n👋 Получен сигнал остановки...")
    shutdown_flag = True

async def send_telegram(session, msg):
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
        data = {"chat_id": TELEGRAM_CHAT, "text": msg}
        async with session.post(url, data=data) as resp:
            if resp.status != 200:
                print(f"Telegram error: status {resp.status}")
    except Exception as e:
        print("Telegram error:", e)

async def get_symbols(session):
    try:
        url = BASE + "/v5/market/tickers"
        params = {"category": "linear"}
        async with session.get(url, params=params) as resp:
            if resp.status != 200:
                print(f"Symbols request error: status {resp.status}")
                return []
            r = await resp.json()
            if r.get("retCode") != 0:
                print(f"Symbols API error: {r.get('retMsg')}")
                return []
            symbols = []
            for s in r["result"]["list"]:
                try:
                    vol = float(s["turnover24h"])
                    if vol > MIN_VOLUME:
                        symbols.append(s["symbol"])
                except:
                    pass
            print(f"Scanning: {len(symbols)} symbols")
            return symbols
    except Exception as e:
        print("Symbol error:", e)
        return []

async def get_klines(session, symbol):
    try:
        url = BASE + "/v5/market/kline"
        params = {
            "category": "linear",
            "symbol": symbol,
            "interval": "5",
            "limit": 200
        }
        async with session.get(url, params=params, timeout=10) as resp:
            if resp.status != 200:
                return None
            r = await resp.json()
            if r.get("retCode") != 0:
                return None
            data = r["result"]["list"]
            if not data:
                return None
            df = pd.DataFrame(data)
            df = df[[0, 1, 2, 3, 4, 5]]
            df.columns = ["time", "open", "high", "low", "close", "volume"]
            df = df.astype(float)
            df = df.sort_values("time")
            return df
    except:
        return None

async def get_open_interest(session, symbol):
    try:
        url = BASE + "/v5/market/open-interest"
        params = {
            "category": "linear",
            "symbol": symbol,
            "intervalTime": "5min",
            "limit": 2
        }
        async with session.get(url, params=params, timeout=10) as resp:
            if resp.status != 200:
                return None, None
            r = await resp.json()
            if r.get("retCode") != 0:
                return None, None
            data = r["result"]["list"]
            if len(data) < 2:
                return None, None
            oi_now = float(data[0]["openInterest"])
            oi_prev = float(data[1]["openInterest"])
            return oi_now, oi_prev
    except:
        return None, None

async def get_funding_info(session, symbol):
    try:
        url = BASE + "/v5/market/funding/history"
        params = {
            "category": "linear",
            "symbol": symbol,
            "limit": 1
        }
        async with session.get(url, params=params, timeout=10) as resp:
            if resp.status != 200:
                return 0, "N/A"
            r = await resp.json()
            if r.get("retCode") != 0:
                return 0, "N/A"
            
            funding_rate = float(r["result"]["list"][0]["fundingRate"])
            
            now = datetime.now()
            hour = now.hour
            
            if hour < 8:
                next_funding = datetime(now.year, now.month, now.day, 8, 0, 0)
            elif hour < 16:
                next_funding = datetime(now.year, now.month, now.day, 16, 0, 0)
            else:
                tomorrow = now + timedelta(days=1)
                next_funding = datetime(tomorrow.year, tomorrow.month, tomorrow.day, 0, 0, 0)
            
            time_left = next_funding - now
            hours_left = int(time_left.total_seconds() / 3600)
            minutes_left = int((time_left.total_seconds() % 3600) / 60)
            
            if hours_left > 0:
                time_str = f"{hours_left}h {minutes_left}min"
            else:
                time_str = f"{minutes_left}min"
            
            return funding_rate * 100, time_str
    except:
        return 0, "N/A"

async def get_orderbook(session, symbol):
    try:
        url = BASE + "/v5/market/orderbook"
        params = {
            "category": "linear",
            "symbol": symbol,
            "limit": 50
        }
        async with session.get(url, params=params, timeout=10) as resp:
            if resp.status != 200:
                return 0, 0
            r = await resp.json()
            if r.get("retCode") != 0:
                return 0, 0
            bids = r["result"]["b"]
            asks = r["result"]["a"]
            bid_vol = sum(float(b[1]) for b in bids)
            ask_vol = sum(float(a[1]) for a in asks)
            return bid_vol, ask_vol
    except:
        return 0, 0

def indicators(df):
    df = df.copy()
    # ИСПРАВЛЕНО: EMA 7 и 13 вместо 9 и 21
    df["EMA7"] = df["close"].ewm(span=7, adjust=False).mean()
    df["EMA13"] = df["close"].ewm(span=13, adjust=False).mean()
    df["VOL_MA"] = df["volume"].rolling(20).mean()
    df["ATR"] = (df["high"] - df["low"]).rolling(14).mean()
    return df

async def get_symbol_info(session, symbol):
    result = {
        "volume_24h": 0,
        "funding_rate": 0,
        "funding_left": "N/A"
    }
    
    try:
        url = BASE + "/v5/market/tickers"
        params = {"category": "linear", "symbol": symbol}
        async with session.get(url, params=params, timeout=10) as resp:
            if resp.status == 200:
                r = await resp.json()
                if r.get("retCode") == 0 and r["result"]["list"]:
                    result["volume_24h"] = float(r["result"]["list"][0].get("turnover24h", 0))
    except:
        pass
    
    try:
        funding_rate, funding_left = await get_funding_info(session, symbol)
        result["funding_rate"] = funding_rate
        result["funding_left"] = funding_left
    except:
        pass
    
    return result

async def analyze(session, symbol):
    async with SEMAPHORE:
        df = await get_klines(session, symbol)
        if df is None or len(df) < 50:
            return None
        
        df = indicators(df)
        last = df.iloc[-1]
        prev = df.iloc[-2]
        
        # ИСПРАВЛЕНО: проверка EMA7 и EMA13
        if pd.isna(last["ATR"]) or pd.isna(last["EMA7"]) or pd.isna(last["EMA13"]):
            return None
        
        score = 0
        
        volume_spike = last["volume"] > last["VOL_MA"] * 2
        if volume_spike:
            score += 2
        
        momentum = abs(last["close"] - prev["close"]) / prev["close"] if prev["close"] != 0 else 0
        if momentum > 0.003:
            score += 1
        
        # ИСПРАВЛЕНО: EMA7 и EMA13
        ema_long = last["EMA7"] > last["EMA13"]
        ema_short = last["EMA7"] < last["EMA13"]
        
        high20 = df["high"].rolling(20).max().iloc[-2]
        low20 = df["low"].rolling(20).min().iloc[-2]
        breakout_up = last["close"] > high20
        breakout_down = last["close"] < low20
        
        if breakout_up or breakout_down:
            score += 2
        
        oi_now, oi_prev = await get_open_interest(session, symbol)
        if oi_now and oi_prev and oi_prev > 0:
            if oi_now > oi_prev * 1.03:
                score += 3
        
        bid_vol, ask_vol = await get_orderbook(session, symbol)
        if bid_vol > ask_vol * 1.5:
            score += 2
        if ask_vol > bid_vol * 1.5:
            score += 2
        
        if score < 6:
            return None
        
        symbol_info = await get_symbol_info(session, symbol)
        
        entry = last["close"]
        atr = last["ATR"]
        
        if breakout_up and ema_long:
            orig_side = "LONG"
            orig_side_emoji = "🟢 LONG"
            orig_tp1 = entry + atr * 4
            orig_tp2 = entry + atr * 8
            orig_tp3 = entry + atr * 15
            orig_sl = entry - atr * 4
        elif breakout_down and ema_short:
            orig_side = "SHORT"
            orig_side_emoji = "🔴 SHORT"
            orig_tp1 = entry - atr * 4
            orig_tp2 = entry - atr * 8
            orig_tp3 = entry - atr * 15
            orig_sl = entry + atr * 4
        else:
            return None
        
        if INVERT_SIGNALS:
            if orig_side == "LONG":
                side = "🔴 SHORT"
                tp1 = entry - atr * 4
                tp2 = entry - atr * 8
                tp3 = entry - atr * 15
                sl = entry + atr * 4
            else:
                side = "🟢 LONG"
                tp1 = entry + atr * 4
                tp2 = entry + atr * 8
                tp3 = entry + atr * 15
                sl = entry - atr * 4
            
            confidence = min(score * 10, 95)
            
            if confidence < MIN_CONFIDENCE:
                return None
            
            return {
                "symbol": symbol,
                "side": side,
                "entry": round(entry, 6),
                "tp1": round(tp1, 6),
                "tp2": round(tp2, 6),
                "tp3": round(tp3, 6),
                "sl": round(sl, 6),
                "confidence": confidence,
                "strength": confidence,
                "original_side": orig_side_emoji,
                "volume_24h": symbol_info["volume_24h"],
                "funding_rate": symbol_info["funding_rate"],
                "funding_left": symbol_info["funding_left"]
            }
        else:
            confidence = min(score * 10, 95)
            
            if confidence < MIN_CONFIDENCE:
                return None
            
            return {
                "symbol": symbol,
                "side": orig_side_emoji,
                "entry": round(entry, 6),
                "tp1": round(orig_tp1, 6),
                "tp2": round(orig_tp2, 6),
                "tp3": round(orig_tp3, 6),
                "sl": round(orig_sl, 6),
                "confidence": confidence,
                "strength": confidence,
                "volume_24h": symbol_info["volume_24h"],
                "funding_rate": symbol_info["funding_rate"],
                "funding_left": symbol_info["funding_left"]
            }

async def scan(session):
    global cycle_sent, shutdown_flag
    cycle_sent = set()
    
    symbols = await get_symbols(session)
    if not symbols:
        print("No symbols found")
        return
    
    tasks = [analyze(session, symbol) for symbol in symbols]
    results = await asyncio.gather(*tasks, return_exceptions=True)
    
    for result in results:
        if shutdown_flag:
            return
        if isinstance(result, Exception):
            continue
        if result and isinstance(result, dict):
            now = datetime.now()
            symbol = result["symbol"]
            
            if symbol in cycle_sent:
                continue
            
            cache_seconds = CACHE_MINUTES * 60
            if symbol in sent_cache and (now - sent_cache[symbol]).seconds < cache_seconds:
                continue
            
            cycle_sent.add(symbol)
            sent_cache[symbol] = now
            
            log_signal(result)
            
            volume = result.get('volume_24h', 0)
            if volume >= 1_000_000_000:
                volume_str = f"{volume/1_000_000_000:.1f} B"
            elif volume >= 1_000_000:
                volume_str = f"{volume/1_000_000:.1f} M"
            elif volume >= 1_000:
                volume_str = f"{volume/1_000:.1f} K"
            else:
                volume_str = f"{volume:.0f}"
            
            funding_rate = result.get('funding_rate', 0)
            funding_left = result.get('funding_left', 'N/A')
            
            date_part = now.strftime('%d.%m.%y')
            time_part = now.strftime('%H:%M')
            date_time_str = f"{date_part} | {time_part}"
            
            msg = f"""
🔔🔔 v2_inv_bb_1_scanner 🔔🔔 

#️⃣ {result['symbol']}
{result['side']}

Entry: {result['entry']}
SL: {result['sl']}

TP1: {result['tp1']}
TP2: {result['tp2']}
TP3: {result['tp3']}

Confidence: {result['confidence']}%
Volume 24h: $ {volume_str}
Funding: {funding_rate:.4f}% | Left: {funding_left}

#{result['symbol']} | {date_time_str}
"""
            print(msg)
            await send_telegram(session, msg)

async def main():
    global shutdown_flag
    
    signal.signal(signal.SIGINT, handle_shutdown)
    
    print(f"🚀 Scanner started at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"📊 Minimum volume: ${MIN_VOLUME:,}")
    print(f"🔄 Scan interval: {SCAN_INTERVAL} seconds")
    print(f"🔄 Инверсия сигналов: {'ВКЛ (LONG↔SHORT)' if INVERT_SIGNALS else 'ВЫКЛ'}")
    print(f"🎯 Минимальный Confidence: {MIN_CONFIDENCE}%")
    print(f"⏱️ Кэш сигналов: {CACHE_MINUTES} минут")
    print(f"📈 EMA: 7 и 13 (быстрые)")
    print("-" * 50)
    
    ssl_context = ssl.create_default_context(cafile=certifi.where())
    connector = aiohttp.TCPConnector(limit=30, ssl=ssl_context)
    timeout = aiohttp.ClientTimeout(total=30)
    
    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        await send_telegram(session, "🛫 v2_inv_bb_1_scanner started (EMA 7/13)")
        
        while not shutdown_flag:
            try:
                await scan(session)
            except Exception as e:
                print(f"❌ Ошибка: {e}")
                import traceback
                traceback.print_exc()
            
            if shutdown_flag:
                break
            
            print(f"\n⏰ Следующий скан через {SCAN_INTERVAL} секунд...")
            for _ in range(SCAN_INTERVAL):
                if shutdown_flag:
                    break
                await asyncio.sleep(1)
        
        print("\n👋 Остановлено")
        await send_telegram(session, "🛬 v2_inv_bb_1_scanner stopped")

if __name__ == "__main__":
    asyncio.run(main())