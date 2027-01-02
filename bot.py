import ccxt.async_support as ccxt
import asyncio
import aiohttp
import time
import json
import os
import logging
from dotenv import load_dotenv
from datetime import datetime
import pytz
import math

load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '.env'))

# === CONFIG ===
BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")
TIMEFRAMES = ['5m', '15m', '30m', '1h']
TF_INTERVAL_MINUTES = {'5m': 5, '15m': 15, '30m': 30, '1h': 60}
CANDLE_LIMIT = 12
MIN_BIG_BODY_PCT = 1.0
MAX_BIG_BODY_PCT = 2.0          # never trade a big candle above this
MAX_SMALL_BODY_PCT = 0.1
MIN_LOWER_WICK_PCT = 20.0
BATCH_DELAY = 0.5
NUM_CHUNKS = 8

# TRADE SETTINGS
LEVERAGE = 9
ENTRY_CAPITAL = 25.0
DCA1_CAPITAL = 50.0
DCA2_CAPITAL = 25.0
DCA_CAPITAL = {1: DCA1_CAPITAL, 2: DCA2_CAPITAL}
SL_PCT = 6.5 / 100              # from the first entry price, all trades

# SAFETY NET: close 70% of the position at 70% of the way from avg entry to TP
SAFETY_SHARE = 0.70             # part of the position
SAFETY_DISTANCE = 0.70          # part of the distance to TP

# REVERSAL: Double Sure, my Groups 1-4, 24h change close to zero
REVERSAL_GROUPS = (1, 2, 3, 4)
REVERSAL_RANGE_PCT = 0.5

# DOUBLE SURE
DOUBLE_SURE_WICK_PCT = 10.0     # both wicks above this % of body
DS_DUMP_DAY_CHANGE_PCT = 20.0   # DS Rising, 24h above -> SELL
DS_PUMP_DAY_CHANGE_PCT = -20.0  # DS Falling, 24h below -> BUY

TP_CHECK_INTERVAL = 3.0
ORDER_CHECK_INTERVAL = 2.0
POSITION_CHECK_INTERVAL = 10.0
MISMATCH_LIMIT = 3              # size differences in a row = manual change
MAX_OPEN_TRADES = 5

TRADE_FILE = 'open_trades.json'
CLOSED_TRADE_FILE = 'closed_trades.json'
ETH_HISTORY_FILE = 'eth_history.json'
RELEASED_FILE = 'released_stops.json'
ETH_HISTORY_MAX = 50

ORDER_KEYS = ('tp_order_id', 'tp1_order_id', 'dca1_order_id', 'dca2_order_id')

API_KEY = os.getenv('BINANCE_API_KEY')
API_SECRET = os.getenv('BINANCE_SECRET')
if not API_KEY or not API_SECRET:
    raise ValueError("BINANCE_API_KEY and BINANCE_SECRET must be set")

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
trade_lock = asyncio.Lock()

# ===== MY 29 GROUPS (Double Sure only) =====
# Key: EMA9, EMA21, Gap moves (1st->2nd, 2nd->3rd). U up, D down, - flat.
# Rule: trend (B/S/U) + pattern (R/F) + 24h sign (+/-) + side (L buy, S sell)
GROUPS = {
    1: ("DD DD UU", "BR+L BR-S BF-S BF+L"),
    2: ("DD DD DD", "BR+S BR-L BF-L SR+S SR-L SF+L UF-L"),
    3: ("UU UU DD", "UR+S UR-L UF-L UF+S BR-L SR+S SR-L SF+L"),
    4: ("UU UU UU", "UR-L UR+S UF-L UF+S"),
    5: ("DD DD DU", "BR+L BR-S BF-S BF+S"),
    6: ("UD UD D-", "BF-S BF+S SR-L UR-L"),
    7: ("UU UU DU", "BR-L UR+L UR-L UF+L UF-S"),
    8: ("DU DU UD", "BR+L SR+S SR-L"),
    9: ("UD UD UD", "SR+S SF+L SF-L"),
    10: ("DU DU DU", "SR+L UR+L UR-L SF+L UF+L"),
    11: ("DD DD UD", "BR-L BR+S"),
    12: ("DD DD U-", "BF+L BF-S BR+S"),
    13: ("DD DD --", "BR+L BR-L BF+S"),
    14: ("DU DU -D", "SR+S SR-L"),
    15: ("DD DD D-", "BR+S BF-L"),
    16: ("UU UU -U", "UR+S"),
    17: ("DU DU --", "SR+S"),
    18: ("DD DD -D", "BR-S"),
    19: ("UU UU UD", "SR+L UR+S UF+L"),
    20: ("UU UU -D", "UR-L"),
    21: ("UU UU D-", "SR-L UR-L SR+S UR+S SF+L UF+L"),
    22: ("DU DU D-", "SF+L SF-S"),
    23: ("DD DD -U", "BF+S BR-S"),
    24: ("UD UD -D", "SR+S SF-L"),
    25: ("UD UD DD", "UF+L UF-S SF+L"),
    26: ("DU DU -U", "UF-L"),
    27: ("UU UU U-", "UR+S"),
    28: ("DU DU DD", "SR+L SR-L"),
    29: ("UD UD DU", "BR+L BF-S"),
}

exchange = None
sent_signals = {}
open_trades = {}
pending_symbols = set()
position_checked = {}
released_stops = {}   # symbol -> stop id of a trade handed over to manual

eth_trend = "SIDEWAYS"
eth_last_candle = None
eth_history = []   # [{'time', 'ema9', 'ema21'}], one per closed 1h candle

def get_ist_time():
    return datetime.now(pytz.timezone('Asia/Kolkata'))

# === PERSISTENCE ===
def read_json(path, default):
    try:
        if os.path.exists(path):
            with open(path) as f:
                return json.load(f)
    except Exception as e:
        logging.error(f"Load {path} error: {e}")
    return default

def write_json(path, data):
    try:
        with open(path, 'w') as f:
            json.dump(data, f, default=str)
    except Exception as e:
        logging.error(f"Save {path} error: {e}")

def save_trades():
    write_json(TRADE_FILE, open_trades)

def save_closed_trade(closed):
    closed_list = read_json(CLOSED_TRADE_FILE, [])
    closed_list.append(closed)
    write_json(CLOSED_TRADE_FILE, closed_list)

# === TELEGRAM ===
async def telegram_call(method, data):
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/{method}"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(url, data=data, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                return await resp.json()
    except Exception as e:
        logging.error(f"Telegram {method} error: {e}")
        return {}

async def send_telegram(msg):
    r = await telegram_call('sendMessage', {'chat_id': CHAT_ID, 'text': msg, 'parse_mode': 'Markdown'})
    return r.get('result', {}).get('message_id')

async def edit_telegram_message(mid, text):
    if mid:
        await telegram_call('editMessageText', {'chat_id': CHAT_ID, 'message_id': mid,
                                                'text': text, 'parse_mode': 'Markdown'})

# === EXCHANGE HELPERS ===
async def initialize_exchange():
    ex = ccxt.binance({
        'apiKey': API_KEY,
        'secret': API_SECRET,
        'options': {'defaultType': 'future', 'marginMode': 'isolated'},
        'enableRateLimit': True,
    })
    await ex.load_markets()
    logging.info("Connected to Binance Futures")
    return ex

def round_price(symbol, price):
    try:
        tick = float(exchange.market(symbol)['info']['filters'][0]['tickSize'])
        return round(price, int(round(-math.log10(tick))))
    except Exception:
        return price

def round_amount(symbol, amt):
    try:
        return float(exchange.amount_to_precision(symbol, amt))
    except Exception:
        return 0.0 if amt <= 0 else amt

def get_symbols(markets):
    return [s for s in markets if 'USDT' in s and markets[s].get('swap') and markets[s].get('active', True)]

async def prepare_symbol(symbol):
    """Returns True only when the coin is confirmed at isolated margin and LEVERAGE."""
    try:
        await exchange.set_margin_mode('isolated', symbol)
    except Exception as e:
        if '-4046' not in str(e):   # -4046 = already isolated, which is fine
            logging.error(f"Margin mode failed {symbol}: {e}")
            await send_telegram(f"⚠️ TRADE SKIPPED: could not set isolated margin for {symbol}")
            return False
    try:
        r = await exchange.set_leverage(LEVERAGE, symbol)
        if int(r['leverage']) != LEVERAGE:
            raise ValueError(f"exchange reports {r['leverage']}x")
        return True
    except Exception as e:
        logging.error(f"Leverage failed {symbol}: {e}")
        await send_telegram(f"⚠️ TRADE SKIPPED: could not set {LEVERAGE}x for {symbol}")
        return False

async def position_size(sym):
    positions = await exchange.fetch_positions([sym])
    return sum(abs(float(p.get('contracts') or 0)) for p in positions)

# === ORDERS ===
async def safe_fetch_order(sym, order_id):
    try:
        return await exchange.fetch_order(order_id, sym)
    except Exception as e:
        logging.error(f"fetch_order failed {sym} {order_id}: {e}")
        return None

async def cancel_order_safe(sym, order_id):
    if not order_id:
        return
    try:
        await exchange.cancel_order(order_id, sym)
    except Exception as e:
        logging.warning(f"cancel_order {sym} {order_id}: {e}")

async def place_limit_order(sym, side, amount, price, label, reduce_only=False):
    try:
        amount = round_amount(sym, amount)
        if amount <= 0:
            return None
        params = {'reduceOnly': True} if reduce_only else {}
        return await exchange.create_order(sym, 'limit', side, amount, price, params)
    except ccxt.InsufficientFunds:
        await send_telegram(f"⚠️ *{label} ORDER NOT PLACED (Insufficient Funds)*\n"
                            f"Symbol: {sym}\nSide: {side.upper()}\nPrice: {price:.6f}\n"
                            f"Required Margin: ${amount * price / LEVERAGE:.2f}")
        return None
    except Exception as e:
        logging.error(f"Place {label} order failed {sym}: {e}")
        return None

def stop_price(sym, side, entry):
    return round_price(sym, entry * (1 - SL_PCT) if side == 'buy' else entry * (1 + SL_PCT))

async def place_stop_order(sym, side, entry):
    """Stop-loss stored on Binance (Algo Order endpoint), closes the whole position."""
    price = stop_price(sym, side, entry)
    try:
        r = await exchange.request('algoOrder', 'fapiPrivate', 'POST', {
            'algoType': 'CONDITIONAL', 'symbol': exchange.market_id(sym),
            'side': 'SELL' if side == 'buy' else 'BUY', 'type': 'STOP_MARKET',
            'triggerPrice': exchange.price_to_precision(sym, price),
            'closePosition': 'true', 'workingType': 'CONTRACT_PRICE'})
        return r['algoId']
    except Exception as e:
        logging.error(f"STOP order failed {sym}: {e}")
        await send_telegram(f"🚨 NO EXCHANGE STOP-LOSS for {sym} at {price}. Check it on Binance now.")
        return None

async def cancel_stop_safe(sym, algo_id):
    if not algo_id:
        return
    try:
        await exchange.request('algoOrder', 'fapiPrivate', 'DELETE', {'algoId': algo_id})
    except Exception as e:
        logging.warning(f"cancel stop {sym} {algo_id}: {e}")

# === HELPERS ===
def format_duration(seconds):
    s = int(seconds)
    if s < 60: return f"{s}s"
    if s < 3600: return f"{s // 60}m {s % 60}s"
    return f"{s // 3600}h {(s % 3600) // 60}m"

def is_bullish(c): return c[4] > c[1]
def is_bearish(c): return c[4] < c[1]
def body_pct(c): return abs(c[4] - c[1]) / c[1] * 100 if c[1] != 0 else 0

def lower_wick_pct(c):
    body = abs(c[4] - c[1])
    return (min(c[1], c[4]) - c[3]) / body * 100 if body else 0

def upper_wick_pct(c):
    body = abs(c[4] - c[1])
    return (c[2] - max(c[1], c[4])) / body * 100 if body else 0

def get_wick_signal(candle):
    """Returns (side, is_reversal)."""
    if body_pct(candle) < 0.5:
        return None, False
    upper, lower = upper_wick_pct(candle), lower_wick_pct(candle)
    if is_bullish(candle):
        if upper > 50 or lower > 30:
            return 'sell', True
        return 'buy', False
    if lower > 30:
        return None, False
    return 'sell', False

# === PATTERNS ===
def detect_three(candles, rising):
    if len(candles) < 9:
        return False, None
    big, c1, c0 = candles[-4], candles[-3], candles[-2]
    big_dir, small_dir = (is_bullish, is_bearish) if rising else (is_bearish, is_bullish)
    volume_ok = all(big[5] > candles[i][5] for i in (-5, -6, -7, -8))
    big_ok = big_dir(big) and body_pct(big) >= MIN_BIG_BODY_PCT and volume_ok
    small_ok = all(small_dir(c) and body_pct(c) < MAX_SMALL_BODY_PCT
                   and lower_wick_pct(c) >= MIN_LOWER_WICK_PCT for c in (c1, c0))
    return big_ok and small_ok, big

# === ETH TREND ===
def calculate_ema(prices, period):
    multiplier = 2 / (period + 1)
    ema = sum(prices[:period]) / period
    for price in prices[period:]:
        ema = (price - ema) * multiplier + ema
    return ema

def phase_name(direction, ema9_dir, ema21_dir, gap_dir):
    dirs = (ema9_dir, ema21_dir)
    if direction == "BULLISH":
        if dirs == ("UP", "UP"):
            return "🟢 Bullish Momentum Building" if gap_dir == "UP" else "🟡 Bullish Momentum Fading"
        if dirs == ("UP", "DOWN"): return "🟢 Bullish Recovery"
        if dirs == ("DOWN", "UP"): return "🟠 Bullish Pullback"
        return "🟡 Bullish Indecision"
    if direction == "BEARISH":
        if dirs == ("DOWN", "DOWN"):
            return "🔴 Bearish Momentum Building" if gap_dir == "UP" else "🟠 Bearish Momentum Fading"
        if dirs == ("DOWN", "UP"): return "🔴 Bearish Recovery"
        if dirs == ("UP", "DOWN"): return "🟡 Bearish Pullback"
        return "🟠 Bearish Indecision"
    if ema9_dir == "UP" and gap_dir == "UP": return "⚪ Sideways (Bullish Bias)"
    if ema9_dir == "DOWN" and gap_dir == "UP": return "⚪ Sideways (Bearish Bias)"
    if gap_dir == "DOWN": return "🟣 Market Compression"
    return "⚪ Transition / Indecision"

NEXT_PHASE = {
    "🔴 Bearish Momentum Building": ("🟠 Bearish Momentum Fading", "High"),
    "🟠 Bearish Momentum Fading": ("⚪ Sideways (Bullish Bias)", "Medium"),
    "🔴 Bearish Recovery": ("🟠 Bearish Momentum Fading", "Medium"),
    "🟡 Bearish Pullback": ("🔴 Bearish Momentum Building", "Medium"),
    "🟠 Bearish Indecision": ("⚪ Sideways (Bearish Bias)", "Low"),
    "⚪ Sideways (Bullish Bias)": ("🟢 Bullish Momentum Building", "High"),
    "⚪ Sideways (Bearish Bias)": ("🔴 Bearish Momentum Building", "High"),
    "🟣 Market Compression": ("⚡ Strong Breakout Expected", "Medium"),
    "⚪ Transition / Indecision": ("Waiting for Confirmation", "Low"),
    "🟢 Bullish Recovery": ("🟢 Bullish Momentum Building", "High"),
    "🟢 Bullish Momentum Building": ("🚀 Bullish Breakout", "High"),
    "🟡 Bullish Momentum Fading": ("⚪ Sideways", "Medium"),
    "🟠 Bullish Pullback": ("🟢 Bullish Momentum Building", "Medium"),
    "🟡 Bullish Indecision": ("⚪ Sideways (Bullish Bias)", "Low"),
}

async def update_eth_trend():
    global eth_trend, eth_last_candle
    try:
        candles = (await exchange.fetch_ohlcv("ETH/USDT:USDT", "1h", limit=50))[:-1]
        if candles[-1][0] == eth_last_candle:
            return
        eth_last_candle = candles[-1][0]
        closes = [c[4] for c in candles]

        phases = []   # [start, end, name]
        for i in range(21, len(closes)):
            now, prev = closes[:i + 1], closes[:i]
            ema9, ema21 = calculate_ema(now, 9), calculate_ema(now, 21)
            ema9_prev, ema21_prev = calculate_ema(prev, 9), calculate_ema(prev, 21)
            gap, gap_prev = abs(ema9 - ema21), abs(ema9_prev - ema21_prev)
            direction = "SIDEWAYS"
            if gap / ema21 * 100 >= 0.30:
                direction = "BULLISH" if ema9 > ema21 else "BEARISH"
            name = phase_name(direction,
                              "UP" if ema9 > ema9_prev else "DOWN",
                              "UP" if ema21 > ema21_prev else "DOWN",
                              "UP" if gap > gap_prev else "DOWN")
            t = candles[i][0]
            if phases and phases[-1][2] == name:
                phases[-1][1] = t
            else:
                if phases:
                    phases[-1][1] = t
                phases.append([t, t, name])
        latest = phases[-1][2]

        ema9, ema21 = calculate_ema(closes, 9), calculate_ema(closes, 21)
        # a restart must not append the same candle twice
        if not eth_history or eth_history[-1]['time'] != candles[-1][0]:
            eth_history.append({'time': candles[-1][0], 'ema9': ema9, 'ema21': ema21})
            del eth_history[:-ETH_HISTORY_MAX]
            write_json(ETH_HISTORY_FILE, eth_history)

        eth_trend = "BULLISH" if "Bullish" in latest else "BEARISH" if "Bearish" in latest else "SIDEWAYS"
        next_phase, confidence = NEXT_PHASE.get(latest, ("Unknown", "Low"))

        def hhmm(ms):
            return datetime.fromtimestamp(ms / 1000, pytz.timezone("Asia/Kolkata")).strftime("%H:%M")

        text = (f"📊 ETH FILTER\nTrend: {eth_trend}\nEMA9: {ema9:.2f}\nEMA21: {ema21:.2f}\n"
                f"EMA Gap: {abs(ema9 - ema21) / ema21 * 100:.2f}%\n\n"
                f"📊 ETH MARKET PHASE (Last Hours)\n\n")
        for start, end, name in phases[-4:]:
            text += f"{hhmm(start)} → {hhmm(end)}\n{name}\n\n"
        text += f"➡️ Next Expected Phase\n{next_phase}\nConfidence: {confidence}"
        await send_telegram(text)
    except Exception as e:
        logging.error(f"ETH trend error: {e}")

async def eth_filter_loop():
    while True:
        await update_eth_trend()
        await asyncio.sleep(60)

def check_eth_ema_sync(signal_time):
    """Reject if EMA9 and EMA21 moved opposite ways in either of the last 2 steps."""
    last = [h for h in eth_history if h['time'] <= signal_time][-3:]
    if len(last) < 3:
        return True
    for a, b in zip(last, last[1:]):
        if (b['ema9'] - a['ema9']) * (b['ema21'] - a['ema21']) < 0:
            return False
    return True

def my_rule(signal_time, trend, pattern, day_change):
    """Returns (group number or None, 'buy'/'sell' or None)."""
    last = [h for h in eth_history if h['time'] <= signal_time][-3:]
    if len(last) < 3 or any(b['time'] - a['time'] != 3600000 for a, b in zip(last, last[1:])):
        return None, None

    def moves(values):
        v = [round(x, 2) for x in values]   # same decimals as the ETH FILTER message
        return "".join("U" if b > a else "D" if b < a else "-" for a, b in zip(v, v[1:]))

    key = " ".join([
        moves([h['ema9'] for h in last]),
        moves([h['ema21'] for h in last]),
        moves([abs(h['ema9'] - h['ema21']) / h['ema21'] * 100 for h in last]),
    ])
    want = {"BEARISH": "B", "SIDEWAYS": "S", "BULLISH": "U"}[trend] + pattern[0] + ("+" if day_change >= 0 else "-")
    for number, (group_key, rules) in GROUPS.items():
        if group_key == key:
            for r in rules.split():
                if r[:3] == want:
                    return number, "buy" if r[3] == "L" else "sell"
            return number, None
    return None, None

# === TP / DCA PLAN ===
def make_plan(symbol, side, rising, entry, candle, signal_close):
    """candle = big candle, signal_close = close of the 2nd small candle."""
    o, h, l, c = candle[1:5]
    if rising and side == 'buy':
        dca1, dca2 = o, o * 0.975
        tps = [entry * 1.01, signal_close, signal_close * 0.9985]
    elif rising:
        dca1, dca2 = entry * 1.01, entry * 1.01 * 1.025
        tps = [entry * 0.99, signal_close, o * 1.0015]
    elif side == 'buy':
        dca1, dca2 = entry * 0.99, entry * 0.99 * 0.975
        tps = [o, (h + l) / 2, c * 0.9985]
    else:
        dca1, dca2 = o, o * 1.025
        tps = [entry * 0.99, c, o * 1.0015]
    return {'dca1': round_price(symbol, dca1), 'dca2': round_price(symbol, dca2),
            'tps': [None if t is None else round_price(symbol, t) for t in tps]}

def stage_tp(sym, tr, stage, avg):
    if not tr.get('plan'):   # trade opened by the old bot
        return round_price(sym, avg * (1.008 if tr['side'] == 'buy' else 0.992))
    target = tr['plan']['tps'][stage]
    return target if target is not None else round_price(sym, avg * 1.002)

def safety_price(sym, side, avg, tp):
    """70% of the way from avg entry to TP, or None if that TP would not make a profit."""
    if (tp <= avg) if side == 'buy' else (tp >= avg):
        return None
    return round_price(sym, avg + (tp - avg) * SAFETY_DISTANCE)

def tp_path(sym, tr):
    if not tr.get('plan'):
        return f"{tr['initial_price']:.6f} → {tr['tp']:.6f}"
    stage = tr['dca_stage']
    qty = tr.get('qty', sum(e['amount'] for e in tr['entries']))
    value = qty * tr.get('avg_entry', tr['initial_price'])
    for n in (1, 2):
        if stage < n:
            add = DCA_CAPITAL[n] * LEVERAGE / tr[f'dca{n}_level']
            qty += add
            value += add * tr[f'dca{n}_level']
    first, second = tr['plan']['tps'][0], tr['plan']['tps'][1]
    third = stage_tp(sym, tr, 2, value / qty) if qty else tr['tp']
    return (f"{tr['initial_price']:.6f} → {first:.6f} → {second:.6f} (DCA1{' ✓' if stage >= 1 else ''})"
            f" → {third:.6f} (DCA2{' ✓' if stage >= 2 else ''})")

def add_tag(tr, text):
    tags = tr.setdefault('tags', [])
    if text not in tags:
        tags.append(text)

# === TRADE MESSAGE ===
def build_trade_message(tr, sym, hit_type=None, exit_price=None, pnl_usdt=None, pnl_pct=None):
    is_long = tr['side'] == 'buy'
    divider = "━━━━━━━━━━━━━━━"
    lines = [divider]
    if hit_type:
        icon = '✅' if hit_type == 'TP' else '❌' if hit_type == 'SL' else '✋'
        lines.append(f"{icon} {hit_type} {'HIT' if hit_type != 'MANUAL' else 'TAKEOVER'} — "
                     f"{'LONG' if is_long else 'SHORT'} {sym}")
        if tr.get('is_double_sure'):
            lines.append("🎯 DOUBLE SURE BET")
    else:
        if tr.get('is_double_sure'):
            lines.append("🎯 DOUBLE SURE BET")
        lines.append(f"{'🟢 LONG' if is_long else '🔴 SHORT'} {sym}")
    lines.extend(tr.get('tags', []))
    lines.append(divider)

    margin = sum(e['margin'] for e in tr['entries'])
    lines.append(f"📥 Entry: `{tr['initial_price']:.6f}`  ⏱ {tr.get('timeframe', 'N/A')}")
    lines.append(f"💰 Margin: ${margin:g}  ({tr.get('leverage', LEVERAGE)}x)")
    lines.append("")
    lines.append("Entries: " + " | ".join(
        f"{'Initial' if e['stage'] == 0 else 'DCA' + str(e['stage'])}: {e['price']:.6f} (${e['margin']:.3g})"
        for e in tr['entries']))
    if len(tr['entries']) > 1:
        lines.append(f"Avg: `{tr['avg_entry']:.6f}`")
    lines.append("")

    if not hit_type:
        pending = [f"DCA{n}: `{tr[f'dca{n}_level']:.6f}`" for n in (1, 2)
                   if tr.get(f'dca{n}_level') is not None and tr['dca_stage'] < n]
        if pending:
            lines += ["🧩 DCA Orders: " + " | ".join(pending), ""]

    lines += ["🎯 TP Path", tp_path(sym, tr)]
    if not hit_type:
        early = safety_price(sym, tr['side'], tr['avg_entry'], tr['tp'])
        if tr.get('booked'):
            lines.append("🪙 70% booked, rest waiting for full TP")
        elif early is not None:
            lines.append(f"🪙 70% at `{early:.6f}` | 30% at `{tr['tp']:.6f}`")
    lines.append("")
    sign = "-" if is_long else "+"
    lines.append(f"🛡 SL: `{stop_price(sym, tr['side'], tr['initial_price']):.6f}` ({sign}{SL_PCT * 100:.1f}%)")
    lines.append("")
    lines.append(f"🕯 Wick: Upper {tr.get('upper_wick_pct', 0):.1f}% | Lower {tr.get('lower_wick_pct', 0):.1f}%")
    lines.append(f"📊 Δ Candle: {tr.get('candle_change_pct', 0):.2f}%  |  Δ 24h: {tr.get('day_change_pct', 0):+.2f}%")
    kind = "Strong Rejection" if tr.get('is_reversal') else "Continuation"
    lines.append(f"🔍 {tr.get('pattern', 'Pattern')} ({kind})")
    if tr.get('signal_reason'):
        lines.append(tr['signal_reason'])

    if hit_type == 'MANUAL':
        lines += ["", "✋ You changed this trade. Bot TP/DCA orders cancelled, stop-loss left on Binance.",
                  f"💵 Booked by bot before that: ${pnl_usdt:+.2f}"]
    elif hit_type:
        lines += ["", f"📤 Avg Exit: `{exit_price:.6f}`",
                  f"⏱ Duration: {format_duration(time.time() - tr['open_ts'])}", "",
                  f"💵 PnL: {pnl_pct:+.2f}% (${pnl_usdt:+.2f}) {'🟢' if pnl_usdt >= 0 else '🔴'}"]
    return "\n".join(lines)

async def refresh_message(sym, tr):
    await edit_telegram_message(tr.get('msg_id_initial'), build_trade_message(tr, sym))

# === TRADE MANAGEMENT (call these while holding trade_lock) ===
def upgrade_trade(tr):
    """Add the new fields to trades saved by the previous version."""
    if 'qty' not in tr:
        tr['qty'] = sum(e['amount'] for e in tr['entries'])
        tr['refresh'] = True
    for key, value in (('tp1_order_id', None), ('booked', False), ('realized', 0.0),
                       ('exit_qty', 0.0), ('exit_value', 0.0), ('seen', {}), ('mismatch', 0)):
        tr.setdefault(key, value)

def add_exit(tr, amount, price):
    direction = 1 if tr['side'] == 'buy' else -1
    tr['realized'] += (price - tr['avg_entry']) * amount * direction
    tr['exit_qty'] += amount
    tr['exit_value'] += amount * price
    tr['qty'] = max(tr['qty'] - amount, 0.0)

def apply_fill(sym, tr, key, order):
    """Record whatever this bot order has filled since we last looked."""
    oid = str(order['id'])
    filled = float(order.get('filled') or 0)
    cost = filled * float(order.get('average') or order.get('price') or 0)
    old_filled, old_cost = tr['seen'].get(oid, (0.0, 0.0))
    amount = filled - old_filled
    if amount <= 0:
        return False
    price = (cost - old_cost) / amount
    tr['seen'][oid] = (filled, cost)

    if key.startswith('dca'):
        stage = int(key[3])
        total = tr['qty'] + amount
        tr['avg_entry'] = (tr['avg_entry'] * tr['qty'] + price * amount) / total
        tr['qty'] = total
        margin = amount * price / tr.get('leverage', LEVERAGE)
        entry = next((e for e in tr['entries'] if e['stage'] == stage), None)
        if entry:
            all_amount = entry['amount'] + amount
            entry['price'] = round_price(sym, (entry['price'] * entry['amount'] + price * amount) / all_amount)
            entry['amount'] = all_amount
            entry['margin'] += margin
        else:
            tr['entries'].append({'price': round_price(sym, price), 'amount': amount,
                                  'margin': margin, 'ts': time.time(), 'stage': stage})
        tr['booked'] = False     # new money in: book 70% again
        tr['refresh'] = True
        if order.get('status') == 'closed':
            tr['dca_stage'] = max(tr['dca_stage'], stage)
    else:
        add_exit(tr, amount, price)
    return True

async def sync_orders(sym, tr):
    """Read every bot order. Returns (anything filled, an order was cancelled by hand)."""
    changed = cancelled = False
    for key in ORDER_KEYS:
        if not tr.get(key):
            continue
        order = await safe_fetch_order(sym, tr[key])
        if not order:
            continue
        changed = apply_fill(sym, tr, key, order) or changed
        status = order.get('status')
        if status == 'closed':
            tr[key] = None
            if key == 'tp1_order_id':
                tr['booked'] = True
        elif status in ('canceled', 'expired', 'rejected'):
            tr[key] = None
            # the bot clears its own cancels at once, so 'canceled' here was done by hand
            if status == 'canceled':
                cancelled = True
            elif key in ('tp_order_id', 'tp1_order_id'):
                tr['refresh'] = True
    save_trades()
    return changed, cancelled

async def cancel_and_settle(sym, tr, key):
    """Cancel one bot order, counting anything it filled first. False = state unknown."""
    if not tr.get(key):
        return True
    await cancel_order_safe(sym, tr[key])
    order = await safe_fetch_order(sym, tr[key])
    if not order or order.get('status') == 'open':
        return False
    apply_fill(sym, tr, key, order)
    if key == 'tp1_order_id' and order.get('status') == 'closed':
        tr['booked'] = True
    tr[key] = None
    save_trades()
    return True

async def replace_tps(sym, tr):
    """Place the 70% safety order and the full TP for the current position."""
    for key in ('tp1_order_id', 'tp_order_id'):
        if not await cancel_and_settle(sym, tr, key):
            tr['refresh'] = True
            return
    tr['tp'] = stage_tp(sym, tr, tr['dca_stage'], tr['avg_entry'])
    if (tr['tp'] < tr['avg_entry']) if tr['side'] == 'buy' else (tr['tp'] > tr['avg_entry']):
        add_tag(tr, f"⚠️ TP{tr['dca_stage'] + 1} is past breakeven: it exits at a loss")
    size = min(tr['qty'], await position_size(sym))
    if size <= 0:
        return
    close_side = 'sell' if tr['side'] == 'buy' else 'buy'
    rest = size
    early = safety_price(sym, tr['side'], tr['avg_entry'], tr['tp'])
    if early is not None and not tr['booked']:
        part = round_amount(sym, size * SAFETY_SHARE)
        if 0 < part < size:
            order = await place_limit_order(sym, close_side, part, early, 'TP 70%', reduce_only=True)
            if order:
                tr['tp1_order_id'] = order['id']
                rest = size - part
    order = await place_limit_order(sym, close_side, rest, tr['tp'], 'TP', reduce_only=True)
    tr['tp_order_id'] = order['id'] if order else None
    tr['refresh'] = order is None
    save_trades()

async def finish_trade(sym, tr, hit_type):
    """Cancel leftover orders, record the result and remove the trade."""
    for key in ORDER_KEYS:
        await cancel_order_safe(sym, tr.get(key))
    if hit_type == 'MANUAL':
        if tr.get('sl_order_id'):
            released_stops[sym] = tr['sl_order_id']
            write_json(RELEASED_FILE, released_stops)
    else:
        await cancel_stop_safe(sym, tr.get('sl_order_id'))

    margin = sum(e['margin'] for e in tr['entries'])
    pnl_usdt = tr['realized']
    pnl_pct = pnl_usdt / (margin * tr.get('leverage', LEVERAGE)) * 100
    exit_price = tr['exit_value'] / tr['exit_qty'] if tr['exit_qty'] else tr['avg_entry']
    save_closed_trade({**tr, 'exit_price': exit_price, 'exit_ts': time.time(), 'hit_type': hit_type,
                       'pnl_pct': pnl_pct, 'pnl_usdt': pnl_usdt, 'closed_at': get_ist_time().isoformat()})
    del open_trades[sym]
    save_trades()
    await edit_telegram_message(tr.get('msg_id_initial'), build_trade_message(
        tr, sym, hit_type, exit_price, pnl_usdt, pnl_pct))
    if hit_type == 'MANUAL':
        await send_telegram(f"✋ {sym}: manual change seen. Bot stopped managing it. Check your stop-loss.")

def is_flat(sym, tr):
    return round_amount(sym, tr['qty']) <= 0 if tr['qty'] > 1e-9 else True

async def after_tp(sym, tr):
    """Bot quantity is fully sold. A DCA may have filled at the same moment."""
    for key in ('dca1_order_id', 'dca2_order_id'):
        if not await cancel_and_settle(sym, tr, key):
            return              # try again next cycle
    if not is_flat(sym, tr):    # keep managing and protecting the new fill
        await replace_tps(sym, tr)
        await refresh_message(sym, tr)
    elif await position_size(sym) > 0:
        await finish_trade(sym, tr, 'MANUAL')   # extra size is not the bot's: keep the stop
    else:
        await finish_trade(sym, tr, 'TP')

async def close_trade(sym, hit_type, price):
    try:
        tr = open_trades[sym]
        for key in ORDER_KEYS:
            if not await cancel_and_settle(sym, tr, key):
                logging.warning(f"{sym}: could not confirm {key}, closing anyway")
        size = await position_size(sym)
        if size > 0:   # reduceOnly: can never open a reverse position
            close_side = 'sell' if tr['side'] == 'buy' else 'buy'
            order = await exchange.create_order(sym, 'market', close_side, round_amount(sym, size),
                                                None, {'reduceOnly': True})
            price = order.get('average') or price
        if is_flat(sym, tr):
            hit_type = 'TP'
        else:
            add_exit(tr, tr['qty'], price)
        await finish_trade(sym, tr, hit_type)
    except Exception as e:
        logging.error(f"Close trade failed {sym}: {e}")

async def check_trade(sym):
    async with trade_lock:
        tr = open_trades.get(sym)
        if not tr:
            return
        upgrade_trade(tr)

        # 1) account for fills (partial or full) and spot hand-cancelled orders
        changed, cancelled = await sync_orders(sym, tr)
        if is_flat(sym, tr):
            await after_tp(sym, tr)
            return
        size = await position_size(sym)

        # 2) position already closed on Binance (stop-loss or manual)?
        if size == 0:
            await close_trade(sym, "SL", (await exchange.fetch_ticker(sym))['last'])
            return

        # 3) manual changes
        if abs(size - tr['qty']) > max(tr['qty'] * 0.001, 1e-9):
            tr['mismatch'] += 1
        else:
            tr['mismatch'] = 0
        if cancelled or tr['mismatch'] >= MISMATCH_LIMIT:
            await finish_trade(sym, tr, 'MANUAL')
            return
        if tr['mismatch']:
            return      # wait: Binance may not have updated yet

        # 4) DCA order missing (no funds etc.) and price reached its level: move TP anyway
        if tr.get('plan'):
            price = None
            for n in (1, 2):
                if tr['dca_stage'] >= n or tr.get(f'dca{n}_order_id'):
                    continue
                if price is None:
                    price = (await exchange.fetch_ticker(sym))['last']
                level = tr[f'dca{n}_level']
                if (price <= level) if tr['side'] == 'buy' else (price >= level):
                    tr['dca_stage'] = n
                    tr['refresh'] = changed = True
                    add_tag(tr, f"⚠️ DCA{n} not filled, TP moved to TP{n + 1}")

        # 5) (re)place TP orders when needed
        if tr.get('refresh') or not tr.get('tp_order_id'):
            await replace_tps(sym, tr)
        if changed:
            await refresh_message(sym, tr)

async def check_released():
    """After you close a hand-managed position, remove the leftover stop."""
    for sym, algo_id in list(released_stops.items()):
        if time.time() - position_checked.get(sym, 0) < POSITION_CHECK_INTERVAL:
            continue
        position_checked[sym] = time.time()
        if await position_size(sym) == 0:
            await cancel_stop_safe(sym, algo_id)
            released_stops.pop(sym, None)
            write_json(RELEASED_FILE, released_stops)

async def order_monitor_loop():
    while True:
        for sym in list(open_trades):
            try:
                await check_trade(sym)
            except Exception as e:
                logging.error(f"Order monitor error {sym}: {e}")
        try:
            async with trade_lock:
                await check_released()
        except Exception as e:
            logging.error(f"Released check error: {e}")
        await asyncio.sleep(ORDER_CHECK_INTERVAL)

async def sl_monitor_loop():
    """Backup to the stop-loss order on Binance."""
    while True:
        try:
            if open_trades:
                async with trade_lock:
                    symbols = list(open_trades)
                    tickers = await exchange.fetch_tickers(symbols) if symbols else {}
                    for sym in symbols:
                        tr = open_trades.get(sym)
                        current = tickers.get(sym, {}).get('last')
                        if not tr or not current:
                            continue
                        upgrade_trade(tr)
                        sl = stop_price(sym, tr['side'], tr['initial_price'])
                        if (current <= sl) if tr['side'] == 'buy' else (current >= sl):
                            await close_trade(sym, "SL", current)
        except Exception as e:
            logging.error(f"SL monitor loop error: {e}")
        await asyncio.sleep(TP_CHECK_INTERVAL)

async def attach_missing_stops():
    for sym, tr in list(open_trades.items()):
        upgrade_trade(tr)
        if not tr.get('sl_order_id'):
            tr['sl_order_id'] = await place_stop_order(sym, tr['side'], tr['initial_price'])
    save_trades()

# === SIGNAL PROCESSING ===
async def process_symbol(symbol, timeframe):
    reserved = False
    try:
        candles = await exchange.fetch_ohlcv(symbol, timeframe, limit=CANDLE_LIMIT)
        if len(candles) < 9:
            return

        signal_time = candles[-2][0]
        key = (symbol, timeframe)
        if len(open_trades) >= MAX_OPEN_TRADES or sent_signals.get(key) == signal_time:
            return
        sent_signals[key] = signal_time

        rising, big = detect_three(candles, True)
        if not rising:
            falling, big = detect_three(candles, False)
            if not falling:
                return
        pattern = 'Rising Three' if rising else 'Falling Three'

        side, is_reversal = get_wick_signal(big)
        candle_change = body_pct(big)
        if not side or candle_change > MAX_BIG_BODY_PCT:
            return

        upper_w, lower_w = upper_wick_pct(big), lower_wick_pct(big)
        is_ds = upper_w > DOUBLE_SURE_WICK_PCT and lower_w > DOUBLE_SURE_WICK_PCT
        if timeframe in ('30m', '1h') and not is_ds:
            return
        if not check_eth_ema_sync(signal_time):
            logging.info(f"{symbol} rejected - EMA sync filter")
            return

        try:
            day_change = float((await exchange.fetch_ticker(symbol))['percentage'])
        except Exception as e:
            logging.warning(f"fetch_ticker failed for {symbol}: {e}")
            if is_ds:
                return   # DS rules need the 24h sign
            day_change = 0.0

        trend = eth_trend
        tags = []

        if not is_ds:
            # normal signals: only the bullish Rising continuation BUY
            if not (trend == "BULLISH" and rising and side == 'buy' and not is_reversal):
                return
            source = "Bullish rising continuation"
        else:
            # what the old bot would do
            bot_side = 'sell' if rising else 'buy'
            if rising and day_change < 0 and trend != "BEARISH":
                bot_side = 'buy'
            elif not rising and day_change > 0 and trend != "BULLISH":
                bot_side = 'sell'

            group, rule_side = my_rule(signal_time, trend, pattern, day_change)

            if rising and day_change > DS_DUMP_DAY_CHANGE_PCT:
                side, source = 'sell', "Exception: huge dump"
                tags.append("🌊 HUGE DUMP INCOMING")
            elif not rising and day_change < DS_PUMP_DAY_CHANGE_PCT:
                side, source = 'buy', "Exception: huge pump"
                tags.append("🚀 HUGE PUMP INCOMING")
            elif rising and trend != "BEARISH" and day_change < 0:
                # universal fixed BUY: never reversed
                side, source = 'buy', "Exception: DS Rising, 24h negative"
            elif rule_side:
                side, source = rule_side, f"My rule: Group {group}"
                if group in REVERSAL_GROUPS and abs(day_change) <= REVERSAL_RANGE_PCT:
                    side = 'sell' if rule_side == 'buy' else 'buy'
                    source = f"Group {group} REVERSED (24h near zero)"
                    tags.append(f"🔄 REVERSAL: Group {group} {rule_side.upper()} → {side.upper()}")
            else:
                side, source = bot_side, "Old bot rule"
                tags.append("🔴 NOT IN MY 29 GROUPS - OLD BOT RULE")

            if rule_side and (rule_side != bot_side or rule_side != side):
                tags.append(f"⚠️ RISK: Group {group} says {rule_side.upper()}, "
                            f"bot says {bot_side.upper()}, taking {side.upper()}")

        # reserve a slot so parallel tasks can't exceed the limit or reuse a coin
        if symbol in open_trades or symbol in pending_symbols:
            return
        if len(open_trades) + len(pending_symbols) >= MAX_OPEN_TRADES:
            return
        pending_symbols.add(symbol)
        reserved = True

        # never open on a coin you already hold
        if await position_size(symbol) > 0:
            return
        if symbol in released_stops:   # position gone: remove its old stop first
            await cancel_stop_safe(symbol, released_stops.pop(symbol))
            write_json(RELEASED_FILE, released_stops)

        entry_price = round_price(symbol, candles[-2][4])
        colour = "Green" if rising else "Red"
        wicks = f"Upper:{upper_w:.1f}% Lower:{lower_w:.1f}%"
        head = f"Double Sure Bet | {wicks} Body:{candle_change:.2f}%" if is_ds else f"{colour} Candle | {wicks}"
        reason = f"{head} → {side.upper()}\n{source} → {side.upper()}"
        amount = round_amount(symbol, ENTRY_CAPITAL * LEVERAGE / entry_price)
        if amount <= 0:
            return
        if not await prepare_symbol(symbol):
            return
        try:
            entry_order = await exchange.create_market_order(symbol, side, amount)
        except ccxt.InsufficientFunds:
            plan = make_plan(symbol, side, rising, entry_price, big, entry_price)
            preview = {'side': side, 'plan': plan, 'initial_price': entry_price, 'dca_stage': 0,
                       'tp': plan['tps'][0],
                       'entries': [{'price': entry_price, 'amount': amount}],
                       'dca1_level': plan['dca1'], 'dca2_level': plan['dca2']}
            sign = "-" if side == 'buy' else "+"
            kind = "Strong Rejection" if is_reversal or is_ds else "Continuation"
            lines = (["🎯 DOUBLE SURE BET"] if is_ds else []) + tags + [
                "⚠️ *INSUFFICIENT FUNDS*", "",
                f"Symbol: {symbol}", f"Side: {side.upper()}",
                f"Pattern: {pattern} ({kind})", f"Timeframe: {timeframe}", "",
                f"📥 Entry: {entry_price:.6f}",
                f"🧩 DCA Orders: DCA1: {plan['dca1']:.6f} | DCA2: {plan['dca2']:.6f}", "",
                "🎯 TP Path", tp_path(symbol, preview), "",
                f"🛡 SL: {stop_price(symbol, side, entry_price):.6f} ({sign}{SL_PCT * 100:.1f}%)",
                f"🕯 Wick: Upper {upper_w:.1f}% | Lower {lower_w:.1f}%",
                f"📊 Δ Candle: {candle_change:.2f}% | Δ 24h: {day_change:+.2f}%",
                reason, "",
                f"Required Margin: ${ENTRY_CAPITAL:g} (+ ${DCA1_CAPITAL:g} DCA1 + ${DCA2_CAPITAL:g} DCA2) at {LEVERAGE}x"]
            await send_telegram("\n".join(lines))
            return
        except Exception as e:
            # a timeout can happen after Binance has filled the order
            logging.error(f"Entry order error {symbol}: {e}")
            await asyncio.sleep(3)
            try:
                size = await position_size(symbol)
            except Exception:
                await send_telegram(f"🚨 {symbol}: entry state UNKNOWN. Check Binance now.")
                return
            if size <= 0:
                return
            positions = await exchange.fetch_positions([symbol])
            price = next((p.get('entryPrice') for p in positions if p.get('contracts')), None)
            entry_order = {'average': price, 'filled': size}
        filled = round_price(symbol, entry_order.get('average') or entry_price)
        amount = entry_order.get('filled') or amount

        plan = make_plan(symbol, side, rising, filled, big, entry_price)
        sl_id, dca1, dca2 = await asyncio.gather(
            place_stop_order(symbol, side, filled),
            place_limit_order(symbol, side, DCA1_CAPITAL * LEVERAGE / plan['dca1'], plan['dca1'], 'DCA1'),
            place_limit_order(symbol, side, DCA2_CAPITAL * LEVERAGE / plan['dca2'], plan['dca2'], 'DCA2'),
        )

        trade = {
            'side': side, 'initial_price': filled, 'avg_entry': filled, 'qty': amount,
            'entries': [{'price': filled, 'amount': amount, 'margin': ENTRY_CAPITAL, 'ts': time.time(), 'stage': 0}],
            'tp': plan['tps'][0], 'plan': plan, 'dca_stage': 0, 'leverage': LEVERAGE,
            'dca1_level': plan['dca1'], 'dca2_level': plan['dca2'],
            'tp_order_id': None,
            'dca1_order_id': dca1['id'] if dca1 else None,
            'dca2_order_id': dca2['id'] if dca2 else None,
            'sl_order_id': sl_id, 'msg_id_initial': None, 'open_ts': time.time(),
            'timeframe': timeframe, 'pattern': pattern, 'is_double_sure': is_ds,
            'signal_reason': reason, 'is_reversal': is_reversal or is_ds, 'tags': tags,
            'candle_change_pct': candle_change, 'day_change_pct': day_change,
            'upper_wick_pct': upper_w, 'lower_wick_pct': lower_w, 'refresh': True,
        }
        upgrade_trade(trade)

        async with trade_lock:
            open_trades[symbol] = trade   # monitored before we wait on Telegram
            save_trades()
            try:
                await replace_tps(symbol, trade)
            except Exception as e:
                logging.error(f"TP placement failed {symbol}, will retry: {e}")
        trade['msg_id_initial'] = await send_telegram(build_trade_message(trade, symbol))
        async with trade_lock:
            save_trades()
        logging.info(f"Opened {side.upper()} {symbol} | {timeframe} | {pattern} | {source}")

    except Exception as e:
        logging.error(f"Trade failed {symbol}: {e}")
    finally:
        if reserved:
            pending_symbols.discard(symbol)

# === SCANNING ===
def get_next_candle_close():
    now = get_ist_time()
    secs_to = 300 - (now.minute * 60 + now.second) % 300
    if secs_to < 30:
        secs_to += 300
    return time.time() + secs_to

async def scan_loop(symbols):
    while True:
        wait_until = get_next_candle_close()
        await asyncio.sleep(max(0, wait_until - time.time()))

        # epoch minutes keep every timeframe aligned to Binance's UTC candle close
        epoch_min = round(wait_until / 60)
        due = [tf for tf in TIMEFRAMES if epoch_min % TF_INTERVAL_MINUTES[tf] == 0]

        await update_eth_trend()   # newest ETH snapshot before scanning
        size = math.ceil(len(symbols) / NUM_CHUNKS)
        chunks = [symbols[i:i + size] for i in range(0, len(symbols), size)]
        for tf in due:
            logging.info(f"Scanning {tf}")
            for i, chunk in enumerate(chunks):
                await asyncio.gather(*(process_symbol(s, tf) for s in chunk), return_exceptions=True)
                if i < len(chunks) - 1:
                    await asyncio.sleep(BATCH_DELAY)
        logging.info(f"Scan completed for: {due}")

async def daily_summary():
    while True:
        await asyncio.sleep(86400)
        try:
            total_pnl = sum(t.get('pnl_usdt', 0) for t in read_json(CLOSED_TRADE_FILE, []))
            usdt = (await exchange.fetch_balance()).get('USDT', {})
            await send_telegram(f"📊 *Daily Summary*\nTotal PnL: ${total_pnl:.2f}\n"
                                f"Open: {len(open_trades)}\nBalance: ${usdt.get('total', 0):.2f}")
        except Exception as e:
            logging.error(f"Daily summary error: {e}")

async def main():
    global exchange
    exchange = await initialize_exchange()
    symbols = get_symbols(exchange.markets)
    open_trades.update(read_json(TRADE_FILE, {}))
    released_stops.update(read_json(RELEASED_FILE, {}))
    eth_history.extend(read_json(ETH_HISTORY_FILE, []))
    await attach_missing_stops()
    await update_eth_trend()

    logging.info(f"Starting bot with {len(symbols)} symbols")
    await send_telegram(f"🚀 **Bot Restarted** @ {get_ist_time().strftime('%Y-%m-%d %H:%M IST')}\n"
                        f"29 Groups | ${ENTRY_CAPITAL:g} + ${DCA1_CAPITAL:g} + ${DCA2_CAPITAL:g} | SL {SL_PCT * 100:g}%")
    await asyncio.gather(scan_loop(symbols), sl_monitor_loop(), order_monitor_loop(),
                         daily_summary(), eth_filter_loop())

if __name__ == "__main__":
    asyncio.run(main())
