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
ENTRY_CAPITAL = 5.0
DCA_CAPITAL = 10.0              # each of DCA1 and DCA2
SL_PCT = 8.0 / 100              # Double Sure: from the first entry price
NON_DS_SL_PCT = 3.5 / 100       # non-DS: from the big candle open

# DOUBLE SURE
DOUBLE_SURE_WICK_PCT = 10.0     # both wicks above this % of body
DS_DUMP_DAY_CHANGE_PCT = 20.0   # DS Rising, 24h above -> SELL
DS_PUMP_DAY_CHANGE_PCT = -20.0  # DS Falling, 24h below -> BUY

TP_CHECK_INTERVAL = 3.0
ORDER_CHECK_INTERVAL = 2.0
POSITION_CHECK_INTERVAL = 10.0
MAX_OPEN_TRADES = 5

TRADE_FILE = 'open_trades.json'
CLOSED_TRADE_FILE = 'closed_trades.json'
ETH_HISTORY_FILE = 'eth_history.json'
ETH_HISTORY_MAX = 50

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
    25: ("UD UD DD", "UF+L UF-S"),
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
prepared_symbols = set()
symbol_leverage = {}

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
        return amt

def get_symbols(markets):
    return [s for s in markets if 'USDT' in s and markets[s].get('swap') and markets[s].get('active', True)]

async def prepare_symbol(symbol):
    try:
        if symbol not in prepared_symbols:
            await exchange.set_margin_mode('isolated', symbol)
            prepared_symbols.add(symbol)
        if symbol_leverage.get(symbol) != LEVERAGE:
            await exchange.set_leverage(LEVERAGE, symbol)
            symbol_leverage[symbol] = LEVERAGE
    except Exception as e:
        logging.warning(f"Prepare {symbol} failed: {e}")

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
        await send_telegram(f"⚠️ *{label} ORDER NOT PLACED (Insufficient Funds)*\nSymbol: {sym}\nPrice: {price:.6f}")
        return None
    except Exception as e:
        logging.error(f"Place {label} order failed {sym}: {e}")
        return None

def stop_price(sym, side, ref, pct=SL_PCT):
    return round_price(sym, ref * (1 - pct) if side == 'buy' else ref * (1 + pct))

def sl_terms(tr):
    return tr.get('sl_ref', tr['initial_price']), tr.get('sl_pct', SL_PCT)

async def place_stop_order(sym, side, ref, pct=SL_PCT):
    """Stop-loss stored on Binance (Algo Order endpoint), closes the whole position."""
    price = stop_price(sym, side, ref, pct)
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
        eth_history[:] = [h for h in eth_history if h['time'] != candles[-1][0]]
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

def last_three_eth():
    """Newest 3 ETH readings, or [] unless they are consecutive hours up to now."""
    hour = 3_600_000
    latest = int(time.time() * 1000) // hour * hour - hour
    last = eth_history[-3:]
    return last if [h['time'] for h in last] == [latest - 2 * hour, latest - hour, latest] else []

def check_eth_ema_sync():
    """All timeframes: EMA9 and EMA21 never move opposite ways (flat is fine)."""
    v = [(round(h['ema9'], 2), round(h['ema21'], 2)) for h in last_three_eth()]
    return len(v) == 3 and all((b[0] - a[0]) * (b[1] - a[1]) >= 0 for a, b in zip(v, v[1:]))

def my_rule(trend, pattern, day_change):
    """Returns (group number or None, 'buy'/'sell' or None)."""
    last = last_three_eth()
    if not last:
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
def make_plan(symbol, side, rising, entry, candle, is_ds):
    o, h, l, c = candle[1:5]
    if rising and side == 'buy':
        dca1 = l if is_ds else o
        dca2 = dca1 * 0.975
        tps = [entry * 1.01, h, None]           # None = average entry + 0.2%
    elif rising:
        dca1, dca2 = entry * 1.01, entry * 1.01 * 1.025
        tps = [o, h, h * 1.002]
    elif side == 'buy':
        dca1, dca2 = entry * 0.99, entry * 0.99 * 0.975
        tps = [o, (o + c) / 2, c]
    else:
        dca1, dca2 = o, o * 1.025
        tps = [entry * 0.99, c, o * 1.002]
    return {'dca1': round_price(symbol, dca1), 'dca2': round_price(symbol, dca2),
            'tps': [None if t is None else round_price(symbol, t) for t in tps]}

def stage_tp(sym, tr, stage, avg):
    target = tr['plan']['tps'][stage]
    if target is None:
        return round_price(sym, avg * 1.002)
    if tr['side'] == 'sell' and target >= avg:   # short TP must be below average
        return round_price(sym, avg * 0.998)
    return target

def tp_path(sym, tr):
    if not tr.get('plan'):   # trade opened by the old bot
        return f"{tr['initial_price']:.6f} → {tr['tp']:.6f}"
    stage = tr['dca_stage']
    amount = sum(e['amount'] for e in tr['entries'] if e['stage'] <= 1)
    value = sum(e['price'] * e['amount'] for e in tr['entries'] if e['stage'] <= 1)
    if stage < 1:
        add = DCA_CAPITAL * LEVERAGE / tr['dca1_level']
        amount += add
        value += add * tr['dca1_level']
    first = tr['plan']['tps'][0]
    second = stage_tp(sym, tr, 1, value / amount)
    amount += sum(e['amount'] for e in tr['entries'] if e['stage'] == 2)
    value += sum(e['price'] * e['amount'] for e in tr['entries'] if e['stage'] == 2)
    if stage < 2:
        add = DCA_CAPITAL * LEVERAGE / tr['dca2_level']
        amount += add
        value += add * tr['dca2_level']
    third = stage_tp(sym, tr, 2, value / amount)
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
        lines.append(f"{'✅' if hit_type == 'TP' else '❌'} {hit_type} HIT — {'LONG' if is_long else 'SHORT'} {sym}")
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
        f"{'Initial' if e['stage'] == 0 else 'DCA' + str(e['stage'])}: {e['price']:.6f} (${e['margin']:g})"
        for e in tr['entries']))
    if len(tr['entries']) > 1:
        lines.append(f"Avg: `{tr['avg_entry']:.6f}`")
    lines.append("")

    if not hit_type:
        pending = [f"DCA{n}: `{tr[f'dca{n}_level']:.6f}`" for n in (1, 2)
                   if tr.get(f'dca{n}_level') is not None and tr['dca_stage'] < n]
        if pending:
            lines += ["🧩 DCA Orders: " + " | ".join(pending), ""]

    lines += ["🎯 TP Path", tp_path(sym, tr), ""]
    sign = "-" if is_long else "+"
    sl_ref, sl_pct = sl_terms(tr)
    lines.append(f"🛡 SL: `{stop_price(sym, tr['side'], sl_ref, sl_pct):.6f}` ({sign}{sl_pct * 100:.1f}%)")
    lines.append("")
    lines.append(f"🕯 Wick: Upper {tr.get('upper_wick_pct', 0):.1f}% | Lower {tr.get('lower_wick_pct', 0):.1f}%")
    lines.append(f"📊 Δ Candle: {tr.get('candle_change_pct', 0):.2f}%  |  Δ 24h: {tr.get('day_change_pct', 0):+.2f}%")
    lines.append(f"🔍 {tr.get('pattern', 'Pattern')}")
    if tr.get('signal_reason'):
        lines.append(tr['signal_reason'])

    if hit_type:
        lines += ["", f"📤 Exit: `{exit_price:.6f}`",
                  f"⏱ Duration: {format_duration(time.time() - tr['open_ts'])}", "",
                  f"💵 PnL: {pnl_pct:+.2f}% (${pnl_usdt:+.2f}) {'🟢' if pnl_usdt >= 0 else '🔴'}"]
    return "\n".join(lines)

# === TRADE MANAGEMENT (call these while holding trade_lock) ===
async def replace_tp(sym, tr):
    await cancel_order_safe(sym, tr.get('tp_order_id'))
    close_side = 'sell' if tr['side'] == 'buy' else 'buy'
    order = await place_limit_order(sym, close_side, await position_size(sym), tr['tp'], 'TP', reduce_only=True)
    tr['tp_order_id'] = order['id'] if order else None
    save_trades()

async def move_tp(sym, tr):
    """Move TP to the level for the current DCA stage."""
    is_long = tr['side'] == 'buy'
    avg, stage = tr['avg_entry'], tr['dca_stage']
    if tr.get('plan'):
        tr['tp'] = stage_tp(sym, tr, stage, avg)
    else:
        tr['tp'] = round_price(sym, avg * (1.008 if is_long else 0.992))
    if (tr['tp'] < avg) if is_long else (tr['tp'] > avg):
        add_tag(tr, f"⚠️ TP{stage + 1} is past breakeven: it exits at a loss")
    await replace_tp(sym, tr)
    await edit_telegram_message(tr.get('msg_id_initial'), build_trade_message(tr, sym))

async def handle_dca_filled(sym, tr, order, stage):
    tr['entries'].append({
        'price': round_price(sym, order.get('average') or order.get('price')),
        'amount': order.get('filled') or order.get('amount'),
        'margin': DCA_CAPITAL, 'ts': time.time(), 'stage': stage})
    total = sum(e['amount'] for e in tr['entries'])
    tr['avg_entry'] = sum(e['price'] * e['amount'] for e in tr['entries']) / total
    tr['dca_stage'] = max(tr['dca_stage'], stage)
    tr[f'dca{stage}_order_id'] = None
    save_trades()
    await move_tp(sym, tr)

async def finish_trade(sym, tr, hit_type, exit_price):
    """Cancel leftover orders, record the result and remove the trade."""
    for key in ('tp_order_id', 'dca1_order_id', 'dca2_order_id'):
        if not (hit_type == 'TP' and key == 'tp_order_id'):
            await cancel_order_safe(sym, tr.get(key))
    await cancel_stop_safe(sym, tr.get('sl_order_id'))

    avg = tr['avg_entry']
    pnl_pct = ((exit_price - avg) if tr['side'] == 'buy' else (avg - exit_price)) / avg * 100
    pnl_usdt = sum(e['margin'] for e in tr['entries']) * pnl_pct / 100 * tr.get('leverage', LEVERAGE)
    save_closed_trade({**tr, 'exit_price': exit_price, 'exit_ts': time.time(), 'hit_type': hit_type,
                       'pnl_pct': pnl_pct, 'pnl_usdt': pnl_usdt, 'closed_at': get_ist_time().isoformat()})
    del open_trades[sym]
    save_trades()
    await edit_telegram_message(tr.get('msg_id_initial'), build_trade_message(
        tr, sym, hit_type, exit_price, pnl_usdt, pnl_pct))

async def close_trade(sym, hit_type, price):
    try:
        tr = open_trades[sym]
        if tr.get('tp_order_id'):
            order = await safe_fetch_order(sym, tr['tp_order_id'])
            if order and order.get('status') == 'closed':
                await finish_trade(sym, tr, 'TP', round_price(sym, order.get('average') or order.get('price')))
                return
        exit_price = price
        size = await position_size(sym)
        if size > 0:   # reduceOnly: can never open a reverse position
            close_side = 'sell' if tr['side'] == 'buy' else 'buy'
            order = await exchange.create_order(sym, 'market', close_side, round_amount(sym, size),
                                                None, {'reduceOnly': True})
            exit_price = order.get('average') or price
        await finish_trade(sym, tr, hit_type, round_price(sym, exit_price))
    except Exception as e:
        logging.error(f"Close trade failed {sym}: {e}")

async def check_trade(sym):
    async with trade_lock:
        tr = open_trades.get(sym)
        if not tr:
            return

        # 1) TP filled?
        if tr.get('tp_order_id'):
            order = await safe_fetch_order(sym, tr['tp_order_id'])
            if order and order.get('status') == 'closed':
                await finish_trade(sym, tr, 'TP', round_price(sym, order.get('average') or order.get('price')))
                return

        # 2) DCA filled?
        for n in (1, 2):
            if tr.get(f'dca{n}_order_id'):
                order = await safe_fetch_order(sym, tr[f'dca{n}_order_id'])
                if order and order.get('status') == 'closed':
                    await handle_dca_filled(sym, tr, order, n)

        # 3) DCA order missing (no funds etc.) and price reached its level: move TP anyway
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
                    add_tag(tr, f"⚠️ DCA{n} not filled, TP moved to TP{n + 1}")
                    await move_tp(sym, tr)

        # 4) position already closed on Binance (stop-loss or manual)?
        if time.time() - position_checked.get(sym, 0) >= POSITION_CHECK_INTERVAL:
            position_checked[sym] = time.time()
            if await position_size(sym) == 0:
                await close_trade(sym, "SL", (await exchange.fetch_ticker(sym))['last'])
                return

        # 5) retry a TP order that failed earlier
        if not tr.get('tp_order_id'):
            await replace_tp(sym, tr)

async def order_monitor_loop():
    while True:
        for sym in list(open_trades):
            try:
                await check_trade(sym)
            except Exception as e:
                logging.error(f"Order monitor error {sym}: {e}")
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
                        sl = stop_price(sym, tr['side'], *sl_terms(tr))
                        if (current <= sl) if tr['side'] == 'buy' else (current >= sl):
                            await close_trade(sym, "SL", current)
        except Exception as e:
            logging.error(f"SL monitor loop error: {e}")
        await asyncio.sleep(TP_CHECK_INTERVAL)

async def attach_missing_stops():
    for sym, tr in list(open_trades.items()):
        if not tr.get('sl_order_id'):
            tr['sl_order_id'] = await place_stop_order(sym, tr['side'], *sl_terms(tr))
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
        if not check_eth_ema_sync():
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

            group, rule_side = my_rule(trend, pattern, day_change)

            if rising and day_change > DS_DUMP_DAY_CHANGE_PCT:
                side, source = 'sell', "Exception: huge dump"
                tags.append("🌊 HUGE DUMP INCOMING")
            elif not rising and day_change < DS_PUMP_DAY_CHANGE_PCT:
                side, source = 'buy', "Exception: huge pump"
                tags.append("🚀 HUGE PUMP INCOMING")
            elif rising and trend != "BEARISH" and day_change < 0:
                side, source = 'buy', "Exception: DS Rising, 24h negative"
            elif rule_side:
                side, source = rule_side, f"My rule: Group {group}"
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

        entry_price = round_price(symbol, candles[-2][4])
        amount = round_amount(symbol, ENTRY_CAPITAL * LEVERAGE / entry_price)
        if amount <= 0:
            return
        await prepare_symbol(symbol)
        try:
            entry_order = await exchange.create_market_order(symbol, side, amount)
        except ccxt.InsufficientFunds:
            await send_telegram(f"⚠️ *INSUFFICIENT FUNDS*\nSymbol: {symbol}\nSide: {side.upper()}\n"
                                f"Pattern: {pattern}\nTimeframe: {timeframe}\nRequired Margin: ${ENTRY_CAPITAL:g}")
            return
        filled = round_price(symbol, entry_order.get('average') or entry_price)

        plan = make_plan(symbol, side, rising, filled, big, is_ds)
        sl_ref, sl_pct = (filled, SL_PCT) if is_ds else (big[1], NON_DS_SL_PCT)
        close_side = 'sell' if side == 'buy' else 'buy'
        sl_id, dca1, dca2, tp_order = await asyncio.gather(
            place_stop_order(symbol, side, sl_ref, sl_pct),
            place_limit_order(symbol, side, DCA_CAPITAL * LEVERAGE / plan['dca1'], plan['dca1'], 'DCA1'),
            place_limit_order(symbol, side, DCA_CAPITAL * LEVERAGE / plan['dca2'], plan['dca2'], 'DCA2'),
            place_limit_order(symbol, close_side, amount, plan['tps'][0], 'TP', reduce_only=True),
        )

        trade = {
            'side': side, 'initial_price': filled, 'avg_entry': filled,
            'entries': [{'price': filled, 'amount': amount, 'margin': ENTRY_CAPITAL, 'ts': time.time(), 'stage': 0}],
            'tp': plan['tps'][0], 'plan': plan, 'dca_stage': 0, 'leverage': LEVERAGE,
            'dca1_level': plan['dca1'], 'dca2_level': plan['dca2'],
            'tp_order_id': tp_order['id'] if tp_order else None,
            'dca1_order_id': dca1['id'] if dca1 else None,
            'dca2_order_id': dca2['id'] if dca2 else None,
            'sl_order_id': sl_id, 'sl_ref': sl_ref, 'sl_pct': sl_pct,
            'msg_id_initial': None, 'open_ts': time.time(),
            'timeframe': timeframe, 'pattern': pattern, 'is_double_sure': is_ds,
            'signal_reason': f"{source} → {side.upper()}", 'tags': tags,
            'candle_change_pct': candle_change, 'day_change_pct': day_change,
            'upper_wick_pct': upper_w, 'lower_wick_pct': lower_w,
        }

        async with trade_lock:
            open_trades[symbol] = trade   # monitored before we wait on Telegram
            save_trades()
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

        await asyncio.sleep(2)     # let Binance close the 1h candle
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
    eth_history.extend(read_json(ETH_HISTORY_FILE, []))
    await attach_missing_stops()
    await update_eth_trend()

    logging.info(f"Starting bot with {len(symbols)} symbols")
    await send_telegram(f"🚀 **Bot Restarted** @ {get_ist_time().strftime('%Y-%m-%d %H:%M IST')}\n"
                        f"29 Groups | $5 + $10 + $10 | SL DS 8%, non-DS 3.5%")
    await asyncio.gather(scan_loop(symbols), sl_monitor_loop(), order_monitor_loop(),
                         daily_summary(), eth_filter_loop())

if __name__ == "__main__":
    asyncio.run(main())
