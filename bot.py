import ccxt.async_support as ccxt
import asyncio, aiohttp, time, json, os, logging, math
from dotenv import load_dotenv
from datetime import datetime
import pytz

load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '.env'))

# === CONFIG ===
BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")
TF_INTERVAL_MINUTES = {'5m': 5, '15m': 15, '30m': 30, '1h': 60}
CANDLE_LIMIT = 12
MIN_BIG_BODY_PCT = 1.0
MAX_BIG_BODY_PCT = 2.0      # bigger candles are never traded
MAX_SMALL_BODY_PCT = 0.1
MIN_LOWER_WICK_PCT = 20.0
DOUBLE_SURE_WICK_PCT = 10.0
DS_DUMP_DAY_CHANGE_PCT = 20.0
DS_PUMP_DAY_CHANGE_PCT = -20.0
BATCH_DELAY = 2.0
NUM_CHUNKS = 8
LEVERAGE = 9
TP_CHECK_INTERVAL = 0.5
ORDER_CHECK_INTERVAL = 2.0
MAX_OPEN_TRADES = 5
TRADE_FILE = 'open_trades.json'
CLOSED_TRADE_FILE = 'closed_trades.json'
ETH_HISTORY_FILE = 'eth_history.json'
ETH_HISTORY_MAX = 50
IST = pytz.timezone('Asia/Kolkata')

# === SCHEMES ===  dca: (margin, level, TP after it)
# level: ('open'|'low', 0) = big candle price; ('entry'|'prev', x) = x against you from entry / DCA1
# TP:    ('avg', x) = x profit from average entry; ('open'|'high'|'mid'|'close', x) = big candle price * (1+x)
def _s(cap, tp, sl, dca, lev=LEVERAGE):
    return {'cap': cap, 'tp': tp, 'sl': sl, 'dca': dca, 'lev': lev}

def _pct(cap, tp, sl, legs, lev=LEVERAGE):
    return _s(cap, ('avg', tp), sl, [(m, ('entry', x), ('avg', t)) for m, x, t in legs], lev)

def _rising_buy(level, sl):
    return _s(5.0, ('avg', 0.01), sl, [(10.0, (level, 0), ('high', 0)), (10.0, ('prev', 0.025), ('avg', 0.002))])

SCHEMES = {
    'bullish_long':           _rising_buy('open', 0.035),    # non-DS rising
    'double_sure_flip_long':  _rising_buy('low', 0.08),      # DS rising buy
    'double_sure':            _s(5.0, ('avg', 0.01), 0.08,   # DS rising sell
                                 [(10.0, ('entry', 0.01), ('high', 0)), (10.0, ('prev', 0.025), ('high', 0.002))]),
    'double_sure_red':        _s(5.0, ('open', 0), 0.08,     # DS falling buy
                                 [(10.0, ('entry', 0.01), ('mid', 0)), (10.0, ('prev', 0.025), ('close', 0))]),
    'double_sure_flip_short': _s(5.0, ('avg', 0.01), 0.08,   # DS falling sell
                                 [(10.0, ('open', 0), ('close', 0)), (10.0, ('prev', 0.025), ('open', 0.002))]),
    # never opens new trades; kept so an older saved 'sideways' trade is still managed
    'sideways':               _pct(20.0, 0.008, 0.05, [(40.0, 0.01, 0.008), (20.0, 0.03, 0.006)]),
}

SCHEMES['double_sure_dump'] = SCHEMES['double_sure']        # same as Rising sell
SCHEMES['double_sure_pump'] = SCHEMES['double_sure_red']    # same as Falling buy

def cfg(tr):
    name = tr.get('dca_scheme', 'sideways')
    if name == 'double_sure' and tr.get('is_double_sure_red'):
        name = 'double_sure_red'
    return SCHEMES[name]

def tp_price(tr, spec, avg):
    ref, x = spec
    if ref == 'avg':
        return avg * (1 + x if tr['side'] == 'buy' else 1 - x)
    price = (tr['big_open'] + tr['big_close']) / 2 if ref == 'mid' else tr[f'big_{ref}']
    price *= 1 + x
    if tr['side'] == 'sell' and price >= avg:   # would close at a loss
        return avg * (1 - 0.002)
    return price

# === 29 GROUPS ===  (EMA9 and EMA21 moves, EMA gap moves) over the last 3 ETH FILTER messages
# rule: ETH trend (Bu/Be/Si, SB = Sideways or Bullish), pattern R/F + 24h sign (* = either), B/S, ! = risky
GROUPS = {
    1:  ('↓↓', '↑↑', 'Be R+ B, Be R- S, Be F- S, Be F+ B'),
    2:  ('↓↓', '↓↓', 'Be R+ S, Be R- B, Be F- B, Si R+ S!, Si R- B, Si F+ B, Bu F- B'),
    3:  ('↑↑', '↓↓', 'Bu R+ S, Bu R- B, Bu F- B, Bu F+ S, Be R- B, Si R+ S, Si R- B, Si F+ B'),
    4:  ('↑↑', '↑↑', 'Bu R- B, Bu R+ S, Bu F- B, Bu F+ S'),
    5:  ('↓↓', '↓↑', 'Be R+ B, Be R- S, Be F- S, Be F+ S'),
    6:  ('↑↓', '↓→', 'Be F- S, Be F+ S, SB R- B'),
    7:  ('↑↑', '↓↑', 'Be R- B, Bu R+ B, Bu R- B, Bu F+ B, Bu F- S'),
    8:  ('↓↑', '↑↓', 'Be R+ B, Si R+ S, Si R- B'),
    9:  ('↑↓', '↑↓', 'Si R+ S, Si F* B'),
    10: ('↓↑', '↓↑', 'Si R+ B, Bu R+ B, Bu R- B, SB F+ B'),
    11: ('↓↓', '↑↓', 'Be R- B, Be R+ S'),
    12: ('↓↓', '↑→', 'Be F+ B, Be F- S, Be R+ S'),
    13: ('↓↓', '→→', 'Be R+ B, Be R- B, Be F+ S'),
    14: ('↓↑', '→↓', 'Si R+ S, Si R- B'),
    15: ('↓↓', '↓→', 'Be R+ S, Be F- B'),
    16: ('↑↑', '→↑', 'Bu R+ S'),
    17: ('↓↑', '→→', 'Si R+ S'),
    18: ('↓↓', '→↓', 'Be R- S'),
    19: ('↑↑', '↑↓', 'Si R+ B, Bu R+ S, Bu F+ B'),
    20: ('↑↑', '→↓', 'Bu R- B'),
    21: ('↑↑', '↓→', 'SB R- B, SB R+ S, SB F+ B'),
    22: ('↓↑', '↓→', 'Si F+ B, Si F- S'),
    23: ('↓↓', '→↑', 'Be F+ S, Be R- S'),
    24: ('↑↓', '→↓', 'Si R+ S, Si F- B'),
    25: ('↑↓', '↓↓', 'Bu F+ B, Bu F- S'),
    26: ('↓↑', '→↑', 'Bu F- B'),
    27: ('↑↑', '↑→', 'Bu R+ S'),
    28: ('↓↑', '↓↓', 'Si R+ B, Si R- B'),
    29: ('↑↓', '↓↑', 'Be R+ B, Be F- S'),
}
TRENDS = {'Bu': ('BULLISH',), 'Be': ('BEARISH',), 'Si': ('SIDEWAYS',), 'SB': ('SIDEWAYS', 'BULLISH')}

API_KEY = os.getenv('BINANCE_API_KEY')
API_SECRET = os.getenv('BINANCE_SECRET')
if not API_KEY or not API_SECRET:
    raise ValueError("BINANCE_API_KEY and BINANCE_SECRET must be set")

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
trade_lock = asyncio.Lock()

exchange = None
sent_signals = {}
open_trades = {}
prepared_symbols = set()
symbol_leverage = {}
eth_trend = "SIDEWAYS"
eth_last_candle = None
eth_history = []

# === FILES ===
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
    try:
        data = []
        if os.path.exists(CLOSED_TRADE_FILE):
            with open(CLOSED_TRADE_FILE) as f:
                data = json.load(f)
        write_json(CLOSED_TRADE_FILE, data + [closed])
    except Exception as e:
        logging.error(f"Save closed trade error: {e}")

# === TELEGRAM ===
async def telegram_call(method, data):
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/{method}"
    data = {'chat_id': CHAT_ID, 'parse_mode': 'Markdown', **data}
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(url, data=data, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                return (await resp.json()).get('result')
    except Exception as e:
        logging.error(f"Telegram {method} error: {e}")

async def send_telegram(msg):
    result = await telegram_call('sendMessage', {'text': msg})
    return result.get('message_id') if result else None

async def edit_telegram_message(mid, text):
    if mid:
        await telegram_call('editMessageText', {'message_id': mid, 'text': text})

# === HELPERS ===
def format_duration(seconds):
    if seconds < 60: return f"{int(seconds)}s"
    minutes, secs = int(seconds // 60), int(seconds % 60)
    if minutes < 60: return f"{minutes}m {secs}s"
    return f"{minutes // 60}h {minutes % 60}m"

def body_pct(c): return abs(c[4] - c[1]) / c[1] * 100 if c[1] != 0 else 0

def wick_pcts(c):
    o, h, l, cl = c[1:5]
    body = abs(cl - o)
    if body == 0: return 0, 0
    return (h - max(o, cl)) / body * 100, (min(o, cl) - l) / body * 100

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

def calculate_ema(prices, period):
    k = 2 / (period + 1)
    ema = sum(prices[:period]) / period
    for p in prices[period:]:
        ema = (p - ema) * k + ema
    return ema

# === ETH PHASE ===
def phase_name(direction, ema9_dir, ema21_dir, gap_dir):
    if direction == "BULLISH":
        if ema9_dir == "UP" and ema21_dir == "UP":
            return "🟢 Bullish Momentum Building" if gap_dir == "UP" else "🟡 Bullish Momentum Fading"
        return {("UP", "DOWN"): "🟢 Bullish Recovery", ("DOWN", "UP"): "🟠 Bullish Pullback"}.get((ema9_dir, ema21_dir), "🟡 Bullish Indecision")
    if direction == "BEARISH":
        if ema9_dir == "DOWN" and ema21_dir == "DOWN":
            return "🔴 Bearish Momentum Building" if gap_dir == "UP" else "🟠 Bearish Momentum Fading"
        return {("DOWN", "UP"): "🔴 Bearish Recovery", ("UP", "DOWN"): "🟡 Bearish Pullback"}.get((ema9_dir, ema21_dir), "🟠 Bearish Indecision")
    if gap_dir == "UP":
        return "⚪ Sideways (Bullish Bias)" if ema9_dir == "UP" else "⚪ Sideways (Bearish Bias)"
    return "🟣 Market Compression"

NEXT_PHASE = {
    "🔴 Bearish Momentum Building": ("🟠 Bearish Momentum Fading", "High"),
    "🟠 Bearish Momentum Fading": ("⚪ Sideways (Bullish Bias)", "Medium"),
    "🔴 Bearish Recovery": ("🟠 Bearish Momentum Fading", "Medium"),
    "🟡 Bearish Pullback": ("🔴 Bearish Momentum Building", "Medium"),
    "🟠 Bearish Indecision": ("⚪ Sideways (Bearish Bias)", "Low"),
    "⚪ Sideways (Bullish Bias)": ("🟢 Bullish Momentum Building", "High"),
    "⚪ Sideways (Bearish Bias)": ("🔴 Bearish Momentum Building", "High"),
    "🟣 Market Compression": ("⚡ Strong Breakout Expected", "Medium"),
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

        phases = []   # [start, end, phase]
        for i in range(21, len(closes)):
            now, prev = closes[:i + 1], closes[:i]
            e9, e21 = calculate_ema(now, 9), calculate_ema(now, 21)
            p9, p21 = calculate_ema(prev, 9), calculate_ema(prev, 21)
            gap = abs(e9 - e21)
            direction = "SIDEWAYS"
            if gap / e21 * 100 >= 0.30 and e9 != e21:
                direction = "BULLISH" if e9 > e21 else "BEARISH"
            phase = phase_name(direction, "UP" if e9 > p9 else "DOWN", "UP" if e21 > p21 else "DOWN",
                               "UP" if gap > abs(p9 - p21) else "DOWN")
            t = candles[i][0]
            if phases and phases[-1][2] == phase:
                phases[-1][1] = t
                continue
            if phases:
                phases[-1][1] = t
            phases.append([t, t, phase])
        phases[-1][1] = candles[-1][0]
        latest = phases[-1][2]

        ema9, ema21 = calculate_ema(closes, 9), calculate_ema(closes, 21)
        eth_history[:] = [h for h in eth_history if h['time'] != candles[-1][0]]
        eth_history.append({'time': candles[-1][0], 'ema9': ema9, 'ema21': ema21})
        del eth_history[:-ETH_HISTORY_MAX]
        write_json(ETH_HISTORY_FILE, eth_history)

        eth_trend = "BULLISH" if "Bullish" in latest else "BEARISH" if "Bearish" in latest else "SIDEWAYS"
        next_phase, confidence = NEXT_PHASE.get(latest, ("Unknown", "Low"))

        text = (f"📊 ETH FILTER\nTrend: {eth_trend}\nEMA9: {ema9:.2f}\nEMA21: {ema21:.2f}\n"
                f"EMA Gap: {abs(ema9 - ema21) / ema21 * 100:.2f}%\n\n")
        text += "📊 ETH MARKET PHASE (Last Hours)\n\n"
        for start, end, phase in phases[-4:]:
            s, e = (datetime.fromtimestamp(x / 1000, IST).strftime("%H:%M") for x in (start, end))
            text += f"{s} → {e}\n{phase}\n\n"
        text += f"➡️ Next Expected Phase\n{next_phase}\nConfidence: {confidence}"
        await send_telegram(text)
    except Exception as e:
        logging.error(f"ETH trend error: {e}")

async def eth_filter_loop():
    while True:
        await update_eth_trend()
        await asyncio.sleep(60)

def eth_ema_sync_ok(signal_time):
    last3 = [h for h in eth_history if h['time'] < signal_time][-3:]
    if len(last3) < 3:
        return True
    return not any((b['ema9'] - a['ema9']) * (b['ema21'] - a['ema21']) < 0
                   for a, b in zip(last3, last3[1:]))

def group_rule(signal_time, trend, rising, day):
    """Returns (group number, side, marked risky) or None if the signal is not in the list."""
    last3 = [h for h in eth_history if h['time'] < signal_time][-3:]
    if len(last3) < 3:
        return None
    def moves(values):   # compared at 2 decimals, as shown in the ETH FILTER message
        v = [round(x, 2) for x in values]
        return ''.join('↑' if b > a else '↓' if b < a else '→' for a, b in zip(v, v[1:]))
    ema9 = moves([h['ema9'] for h in last3])
    if ema9 != moves([h['ema21'] for h in last3]):
        return None
    gap = moves([abs(h['ema9'] - h['ema21']) / h['ema21'] * 100 for h in last3])
    pattern, sign = 'R' if rising else 'F', '-' if day < 0 else '+'
    for n, (ema, g, rules) in GROUPS.items():
        if (ema, g) != (ema9, gap):
            continue
        for rule in rules.split(', '):
            t, ps, action = rule.split()
            if trend in TRENDS[t] and ps[0] == pattern and ps[1] in (sign, '*'):
                return n, 'buy' if action[0] == 'B' else 'sell', action.endswith('!')

# === PATTERN ===
def detect_pattern(candles):
    """Returns (pattern name, big candle) or (None, None). Cheapest checks first."""
    big, s1, s0 = candles[-4], candles[-3], candles[-2]
    if not MIN_BIG_BODY_PCT <= body_pct(big) <= MAX_BIG_BODY_PCT:
        return None, None
    green = big[4] > big[1]
    for c in (s1, s0):
        opposite = c[4] < c[1] if green else c[4] > c[1]
        if not (opposite and body_pct(c) < MAX_SMALL_BODY_PCT and wick_pcts(c)[1] >= MIN_LOWER_WICK_PCT):
            return None, None
    if not all(big[5] > candles[i][5] for i in (-5, -6, -7, -8)):
        return None, None
    return ('Rising Three' if green else 'Falling Three'), big

# === TRADE PLAN ===
def compute_trade_plan(symbol, scheme, tr, ref):
    """tr holds side and the big candle prices. Returns (tp, dca1_level, dca2_level, sl_reference)."""
    s = SCHEMES[scheme]
    sign = 1 if tr['side'] == 'buy' else -1
    levels = []
    for _, (base, x), _ in s['dca']:
        price = ref if base == 'entry' else levels[-1] if base == 'prev' else tr[f'big_{base}']
        levels.append(round_price(symbol, price * (1 - sign * x)))
    sl_ref = tr['big_open'] if scheme == 'bullish_long' else ref
    return (round_price(symbol, tp_price(tr, s['tp'], ref)), levels[0],
            levels[1] if len(levels) > 1 else None, round_price(symbol, sl_ref))

def compute_projected_tps(sym, tr):
    s = cfg(tr)
    stage = tr.get('dca_stage', 0)
    result = {'initial': tr.get('tp_initial', tr.get('tp'))}
    amount = tr['entries'][0]['amount']
    value = tr['entries'][0]['price'] * amount
    for n, (margin, _, spec) in enumerate(s['dca'], 1):
        level = tr.get(f'dca{n}_level')
        if not level:
            break
        if stage >= n:
            filled = [e for e in tr['entries'] if e['stage'] <= n]
            amount = sum(e['amount'] for e in filled)
            value = sum(e['price'] * e['amount'] for e in filled)
        else:
            add = round_amount(sym, margin * s['lev'] / level)
            amount, value = amount + add, value + level * add
        if amount > 0:
            result[f'after_dca{n}'] = round_price(sym, tp_price(tr, spec, value / amount))
            result[f'dca{n}_filled'] = stage >= n
    return result

def tp_path(start, projected, filled_mark=True):
    chain = f"{start:.6f} → {projected['initial']:.6f}"
    for n in (1, 2):
        if f'after_dca{n}' in projected:
            tick = " ✓" if filled_mark and projected.get(f'dca{n}_filled') else ""
            chain += f" → {projected[f'after_dca{n}']:.6f} (DCA{n}{tick})"
    return chain

def build_trade_message(tr, sym, is_final=False, hit_type=None, exit_price=None, pnl_usdt=None, pnl_pct=None):
    is_long = tr['side'] == 'buy'
    avg = tr['avg_entry']
    divider = "━━━━━━━━━━━━━━━"
    lines = [divider]
    if is_final and hit_type:
        lines.append(f"{'✅' if hit_type == 'TP' else '❌'} {hit_type} HIT — {'LONG' if is_long else 'SHORT'} {sym}")
    else:
        if tr.get('is_double_sure'): lines.append("🎯 DOUBLE SURE BET")
        if tr.get('is_double_sure_dump'): lines.append("🌊 HUGE DUMP INCOMING")
        if tr.get('is_double_sure_pump'): lines.append("🚀 HUGE PUMP INCOMING")
        if tr.get('is_risky'): lines.append("⚠️ CAUTION: RISKY")
        if tr.get('is_danger'): lines.append("⚡ HIGH VOLATILITY")
        elif tr.get('is_caution'): lines.append("🔸 SHARP MOVE")
        lines.append(f"{'🟢 LONG' if is_long else '🔴 SHORT'} {sym}")
    lines.append(divider)
    lines.append(f"📥 Entry: `{tr['initial_price']:.6f}`  ⏱ {tr.get('timeframe', 'N/A')}")
    lines.append(f"💰 Margin: ${sum(e['margin'] for e in tr['entries']):g}  ({tr.get('leverage', LEVERAGE)}x)")
    lines.append("")
    lines.append("Entries: " + " | ".join(
        f"{'Initial' if e['stage'] == 0 else 'DCA' + str(e['stage'])}: {e['price']:.6f} (${e['margin']:g})"
        for e in tr['entries']))
    if len(tr['entries']) > 1:
        lines.append(f"Avg: `{avg:.6f}`")
    lines.append("")
    if not is_final:
        orders = [f"DCA{n}: `{tr[f'dca{n}_level']:.6f}`" for n in (1, 2)
                  if tr.get(f'dca{n}_level') is not None and tr.get('dca_stage', 0) < n]
        if orders:
            lines += ["🧩 DCA Orders: " + " | ".join(orders), ""]
    lines += ["🎯 TP Path", tp_path(tr['initial_price'], compute_projected_tps(sym, tr)), ""]
    sl_pct = cfg(tr)['sl']
    sl_ref = tr.get('sl_reference_price', avg)
    sl_price = round_price(sym, sl_ref * (1 - sl_pct) if is_long else sl_ref * (1 + sl_pct))
    lines += [f"🛡 SL: `{sl_price:.6f}` ({'-' if is_long else '+'}{sl_pct * 100:.1f}%)", ""]
    lines.append(f"🕯 Wick: Upper {tr.get('upper_wick_pct', 0):.1f}% | Lower {tr.get('lower_wick_pct', 0):.1f}%")
    lines.append(f"📊 Δ Candle: {tr.get('candle_change_pct', 0):.2f}%  |  Δ 24h: {tr.get('day_change_pct', 0):+.2f}%")
    lines.append(f"🔍 {tr.get('pattern', 'Pattern')} ({'Strong Rejection' if tr.get('is_reversal') else 'Continuation'})")
    if tr.get('signal_reason'):
        lines.append(tr['signal_reason'])
    if is_final and hit_type:
        lines += ["", f"📤 Exit: `{exit_price:.6f}`", f"⏱ Duration: {format_duration(time.time() - tr['open_ts'])}", "",
                  f"💵 PnL: {pnl_pct:+.2f}% (${pnl_usdt:+.2f}) {'🟢' if (pnl_usdt or 0) >= 0 else '🔴'}"]
    return "\n".join(lines)

# === ORDERS ===
async def cancel_order_safe(sym, order_id):
    if order_id:
        try:
            await exchange.cancel_order(order_id, sym)
        except Exception as e:
            logging.warning(f"cancel_order {sym} {order_id}: {e}")

async def place_dca_limit_order(sym, side, capital, price, label, leverage, timeframe):
    try:
        amount = round_amount(sym, capital * leverage / price)
        if amount <= 0:
            return None
        return await exchange.create_order(sym, 'limit', side, amount, price)
    except ccxt.InsufficientFunds:
        await send_telegram(
            f"⚠️ *{label} LIMIT ORDER NOT PLACED (Insufficient Funds)*\n"
            f"Symbol: {sym}\nTimeframe: {timeframe}\nPrice: {price:.6f}\nRequired Margin: ${capital}")
    except Exception as e:
        logging.error(f"Place {label} order failed {sym}: {e}")

async def place_tp_order(sym, side, amount, price, timeframe):
    try:
        amount = round_amount(sym, amount)
        if amount <= 0:
            return None
        return await exchange.create_order(sym, 'limit', side, amount, price, {'reduceOnly': True})
    except ccxt.InsufficientFunds:
        await send_telegram(f"⚠️ *TP ORDER NOT PLACED (Insufficient Funds)*\nSymbol: {sym}\nTimeframe: {timeframe}\nPrice: {price:.6f}")
    except Exception as e:
        logging.error(f"Place TP order failed {sym}: {e}")

def sl_price(sym, tr):
    pct = cfg(tr)['sl']
    ref = tr.get('sl_reference_price', tr['avg_entry'])
    return round_price(sym, ref * (1 - pct) if tr['side'] == 'buy' else ref * (1 + pct))

async def place_sl_order(sym, tr):
    """STOP_MARKET held by Binance; closePosition covers DCA fills too."""
    try:
        r = await exchange.fapiPrivatePostAlgoOrder({
            'algoType': 'CONDITIONAL', 'symbol': exchange.market(sym)['id'],
            'side': 'SELL' if tr['side'] == 'buy' else 'BUY', 'type': 'STOP_MARKET',
            'triggerPrice': exchange.price_to_precision(sym, sl_price(sym, tr)), 'closePosition': 'true'})
        return r['algoId']
    except Exception as e:
        logging.error(f"Place SL order failed {sym}: {e}")
        await send_telegram(f"⚠️ *SL ORDER NOT PLACED*\nSymbol: {sym}\nSet the stop loss on Binance by hand.")

async def stop_triggered(sym, tr):
    """Fill price if Binance has already executed the stop, else None."""
    if not tr.get('sl_order_id'):
        return None
    try:
        r = await exchange.fapiPrivateGetAlgoOrder({'algoId': tr['sl_order_id']})
    except Exception as e:
        logging.error(f"Fetch SL order failed {sym}: {e}")
        return None
    if r.get('algoStatus') not in ('TRIGGERED', 'FINISHED'):
        return None
    return float(r.get('actualPrice') or 0) or sl_price(sym, tr)

async def cancel_sl_order(sym, tr):
    if tr.get('sl_order_id'):
        try:
            await exchange.fapiPrivateDeleteAlgoOrder({'algoId': tr['sl_order_id']})
        except Exception as e:
            logging.warning(f"cancel SL {sym}: {e}")

async def finalize_trade(sym, tr, hit_type, exit_price):
    avg = tr['avg_entry']
    sign = 1 if tr['side'] == 'buy' else -1
    pnl_pct = sign * (exit_price - avg) / avg * 100
    pnl_usdt = sum(e['margin'] for e in tr['entries']) * pnl_pct / 100 * tr.get('leverage', LEVERAGE)
    await cancel_sl_order(sym, tr)
    save_closed_trade({**tr, 'exit_price': exit_price, 'exit_ts': time.time(), 'hit_type': hit_type,
                       'pnl_pct': pnl_pct, 'pnl_usdt': pnl_usdt, 'closed_at': datetime.now(IST).isoformat()})
    await edit_telegram_message(tr.get('msg_id_initial'), build_trade_message(
        tr, sym, is_final=True, hit_type=hit_type, exit_price=exit_price, pnl_usdt=pnl_usdt, pnl_pct=pnl_pct))
    del open_trades[sym]
    save_trades()
    logging.info(f"{hit_type} on {sym} @ {exit_price}")

async def handle_dca_filled(sym, tr, order, stage):
    try:
        price = round_price(sym, order.get('average') or order.get('price'))
        s = cfg(tr)
        margin, _, spec = s['dca'][stage - 1]
        tr['entries'].append({'price': price, 'amount': order.get('filled') or order.get('amount'),
                              'margin': margin, 'ts': time.time(), 'stage': stage})
        total = sum(e['amount'] for e in tr['entries'])
        avg = sum(e['price'] * e['amount'] for e in tr['entries']) / total
        tr['avg_entry'] = avg
        tr['dca_stage'] = max(tr['dca_stage'], stage)
        tr[f'dca{stage}_order_id'] = None

        is_long = tr['side'] == 'buy'
        tr['tp'] = round_price(sym, tp_price(tr, spec, avg))

        await cancel_order_safe(sym, tr.get('tp_order_id'))
        new = await place_tp_order(sym, 'sell' if is_long else 'buy', total, tr['tp'], tr.get('timeframe', 'N/A'))
        tr['tp_order_id'] = new['id'] if new else None
        save_trades()
        await edit_telegram_message(tr.get('msg_id_initial'), build_trade_message(tr, sym))
    except Exception as e:
        logging.error(f"DCA{stage} fill handling failed {sym}: {e}")

async def check_trade_orders(sym):
    async with trade_lock:
        tr = open_trades.get(sym)
        if not tr:
            return
        stopped = await stop_triggered(sym, tr)
        if stopped:
            for key in ('tp_order_id', 'dca1_order_id', 'dca2_order_id'):
                await cancel_order_safe(sym, tr.get(key))
            await finalize_trade(sym, tr, 'SL', round_price(sym, stopped))
            return
        for key, stage in (('tp_order_id', 0), ('dca1_order_id', 1), ('dca2_order_id', 2)):
            order_id = tr.get(key)
            if not order_id:
                continue
            try:
                order = await exchange.fetch_order(order_id, sym)
            except Exception as e:
                logging.error(f"fetch_order failed {sym} {order_id}: {e}")
                continue
            if not order or order.get('status') != 'closed':
                continue
            if stage:
                await handle_dca_filled(sym, tr, order, stage)
                continue
            try:
                exit_price = round_price(sym, order.get('average') or order.get('price'))
                await cancel_order_safe(sym, tr.get('dca1_order_id'))
                await cancel_order_safe(sym, tr.get('dca2_order_id'))
                await finalize_trade(sym, tr, 'TP', exit_price)
            except Exception as e:
                logging.error(f"TP fill handling failed {sym}: {e}")
            return

async def order_monitor_loop():
    while True:
        try:
            for sym in list(open_trades):
                await check_trade_orders(sym)
        except Exception as e:
            logging.error(f"Order monitor loop error: {e}")
        await asyncio.sleep(ORDER_CHECK_INTERVAL)

async def close_trade(sym, hit_type, price):
    try:
        tr = open_trades[sym]
        for key in ('tp_order_id', 'dca1_order_id', 'dca2_order_id'):
            await cancel_order_safe(sym, tr.get(key))
        order = await exchange.create_market_order(
            sym, 'sell' if tr['side'] == 'buy' else 'buy', sum(e['amount'] for e in tr['entries']),
            {'reduceOnly': True})
        await finalize_trade(sym, tr, hit_type, round_price(sym, order.get('average') or price))
    except Exception as e:
        logging.error(f"Close trade failed {sym}: {e}")

async def apply_missed_dca(sym, tr, current):
    """DCA order never placed but price reached its level: move TP to that stage's TP."""
    is_long = tr['side'] == 'buy'
    for n, (_, _, spec) in enumerate(cfg(tr)['dca'], 1):
        level = tr.get(f'dca{n}_level')
        if (not level or tr.get(f'dca{n}_order_id') or tr.get('dca_stage', 0) >= n
                or tr.get('tp_stage', 0) >= n):
            continue
        if not (current <= level if is_long else current >= level):
            continue
        tr['tp_stage'] = n
        tr['tp'] = round_price(sym, tp_price(tr, spec, tr['avg_entry']))
        await cancel_order_safe(sym, tr.get('tp_order_id'))
        new = await place_tp_order(sym, 'sell' if is_long else 'buy', sum(e['amount'] for e in tr['entries']),
                                   tr['tp'], tr.get('timeframe', 'N/A'))
        tr['tp_order_id'] = new['id'] if new else None
        save_trades()
        await send_telegram(f"⚠️ DCA{n} not placed on {sym}. TP moved to {tr['tp']:.6f}")

async def sl_monitor_loop():
    while True:
        try:
            async with trade_lock:
                if open_trades:
                    tickers = await exchange.fetch_tickers(list(open_trades))
                    for sym, tr in list(open_trades.items()):
                        t = tickers.get(sym, {})
                        current = t.get('last') or t.get('close') or t.get('markPrice')
                        if not current:
                            continue
                        is_long = tr['side'] == 'buy'
                        sl_pct = cfg(tr)['sl']
                        ref = tr.get('sl_reference_price', tr['avg_entry'])
                        if (current <= ref * (1 - sl_pct)) if is_long else (current >= ref * (1 + sl_pct)):
                            await close_trade(sym, "SL", current)
                        else:
                            await apply_missed_dca(sym, tr, current)
            await asyncio.sleep(TP_CHECK_INTERVAL)
        except Exception as e:
            logging.error(f"SL monitor loop error: {e}")
            await asyncio.sleep(1)

# === SIGNAL ===
async def fetch_day_change(symbol):
    try:
        return (await exchange.fetch_ticker(symbol)).get('percentage') or 0.0
    except Exception as e:
        logging.warning(f"fetch_ticker failed for {symbol}: {e}")
        return 0.0

async def prepare_symbol(symbol, leverage):
    try:
        if symbol not in prepared_symbols:
            await exchange.set_margin_mode('isolated', symbol)
            prepared_symbols.add(symbol)
        if symbol_leverage.get(symbol) != leverage:
            await exchange.set_leverage(leverage, symbol)
            symbol_leverage[symbol] = leverage
    except Exception as e:
        logging.warning(f"Prepare {symbol} failed: {e}")

async def process_symbol(symbol, timeframe):
    try:
        candles = await exchange.fetch_ohlcv(symbol, timeframe, limit=CANDLE_LIMIT)
        if len(candles) < 9: return
        signal_time = candles[-2][0]
        key = (symbol, timeframe, 'pattern')
        async with trade_lock:
            if symbol in open_trades or len(open_trades) >= MAX_OPEN_TRADES or sent_signals.get(key) == signal_time: return
            sent_signals[key] = signal_time

        pattern, big = detect_pattern(candles)
        if not pattern: return
        upper_w, lower_w = wick_pcts(big)
        rising = pattern == 'Rising Three'
        if not rising and lower_w > 30: return
        is_ds = upper_w > DOUBLE_SURE_WICK_PCT and lower_w > DOUBLE_SURE_WICK_PCT
        trend = eth_trend
        # Without Double Sure only one trade exists: bullish continuation on 5m/15m
        if not is_ds and not (rising and trend == "BULLISH" and timeframe in ('5m', '15m')
                              and upper_w <= 50 and lower_w <= 30):
            return
        if not eth_ema_sync_ok(signal_time): return

        change = body_pct(big)
        day = await fetch_day_change(symbol)
        red = flip = dump = pump = risky = False
        if not is_ds:
            scheme, side = 'bullish_long', 'buy'
            reason = f"Green Candle | Upper:{upper_w:.1f}% Lower:{lower_w:.1f}% → BUY"
        else:
            scheme = 'double_sure'
            side, red = ('sell', False) if rising else ('buy', True)
            reason = (f"Double Sure Bet | Upper:{upper_w:.1f}% Lower:{lower_w:.1f}% Body:{change:.2f}% → "
                      + ("SELL (Green Rejection)" if rising else "BUY (Red Rejection)"))
            if rising and day > DS_DUMP_DAY_CHANGE_PCT:
                scheme, dump = 'double_sure_dump', True
                reason += f" | 🌊 Huge Dump Incoming (24h {day:+.1f}%)"
            elif rising and day < 0:
                if trend == "BEARISH":
                    reason += f" | ETH Bearish → SELL only (24h {day:+.1f}%)"
                else:
                    scheme, side, flip = 'double_sure_flip_long', 'buy', True
                    reason += f" | 🔄 Flipped to LONG (24h {day:+.1f}%)"
            elif not rising and day < DS_PUMP_DAY_CHANGE_PCT:
                scheme, red, pump = 'double_sure_pump', False, True
                reason += f" | 🚀 Huge Pump Incoming (24h {day:+.1f}%)"
            elif not rising and day > 0:
                if trend == "BULLISH":
                    reason += f" | ETH Bullish → BUY only (24h {day:+.1f}%)"
                else:
                    scheme, side, red, flip = 'double_sure_flip_short', 'sell', False, True
                    reason += f" | 🔄 Flipped to SHORT (24h {day:+.1f}%)"

        # 29 groups decide every DS signal except dump, pump and bullish/sideways Rising with 24h below 0
        if is_ds and not (dump or pump or (rising and day < 0 and trend != "BEARISH")):
            rule = group_rule(signal_time, trend, rising, day)
            if rule:
                number, rule_side, marked = rule
                risky = marked or rule_side != side
                side = rule_side
                if rising:
                    scheme, red, flip = ('double_sure_flip_long', False, True) if side == 'buy' else ('double_sure', False, False)
                else:
                    scheme, red, flip = ('double_sure', True, False) if side == 'buy' else ('double_sure_flip_short', False, True)
                reason = (f"Double Sure Bet | Upper:{upper_w:.1f}% Lower:{lower_w:.1f}% Body:{change:.2f}% "
                          f"→ {side.upper()} (Group {number} rule | 24h {day:+.1f}%)")

        plan_name = 'double_sure_red' if red else scheme
        s = SCHEMES[plan_name]
        lev, capital = s['lev'], s['cap']
        entry = round_price(symbol, candles[-2][4])
        base = {'side': side, 'dca_scheme': scheme, 'is_double_sure_red': red,
                'big_open': big[1], 'big_high': big[2], 'big_low': big[3], 'big_close': big[4],
                'dca_stage': 0}
        amount = None
        try:
            await prepare_symbol(symbol, lev)
            amount = round_amount(symbol, capital * lev / entry)
            if amount <= 0: return
            order = await exchange.create_market_order(symbol, side, amount)
            price = round_price(symbol, order.get('average') or entry)
            tp, dca1, dca2, sl_ref = compute_trade_plan(symbol, plan_name, base, price)

            ids = {'dca1_order_id': None, 'dca2_order_id': None}
            for n, level in enumerate((dca1, dca2), 1):
                if level is not None:
                    o = await place_dca_limit_order(symbol, side, s['dca'][n - 1][0], level, f'DCA{n}', lev, timeframe)
                    ids[f'dca{n}_order_id'] = o['id'] if o else None
            tp_order = await place_tp_order(symbol, 'sell' if side == 'buy' else 'buy', amount, tp, timeframe)

            tr = {**base, **ids,
                  'initial_price': price, 'avg_entry': price,
                  'entries': [{'price': price, 'amount': amount, 'margin': capital, 'ts': time.time(), 'stage': 0}],
                  'tp': tp, 'tp_initial': tp, 'tp_order_id': tp_order['id'] if tp_order else None,
                  'dca1_level': dca1, 'dca2_level': dca2, 'sl_reference_price': sl_ref,
                  'msg_id_initial': None, 'open_ts': time.time(), 'timeframe': timeframe,
                  'signal_reason': reason, 'pattern': pattern, 'is_reversal': is_ds,
                  'is_double_sure': is_ds, 'is_risky': risky, 'is_double_sure_dump': dump, 'is_double_sure_pump': pump,
                  'is_double_sure_flip_long': flip and side == 'buy',
                  'is_double_sure_flip_short': flip and side == 'sell',
                  'candle_change_pct': change, 'day_change_pct': day, 'leverage': lev,
                  'upper_wick_pct': upper_w, 'lower_wick_pct': lower_w}
            tr['sl_order_id'] = await place_sl_order(symbol, tr)
            tr['msg_id_initial'] = await send_telegram(build_trade_message(tr, symbol))
            async with trade_lock:
                open_trades[symbol] = tr
                save_trades()
            logging.info(f"Opened {side.upper()} {symbol} | {timeframe} | {scheme}")

        except ccxt.InsufficientFunds:
            tp, dca1, dca2, _ = compute_trade_plan(symbol, plan_name, base, entry)
            planned = amount or round_amount(symbol, capital * lev / entry)
            temp = {**base, 'entries': [{'price': entry, 'amount': planned, 'stage': 0}],
                    'tp': tp, 'tp_initial': tp, 'dca1_level': dca1, 'dca2_level': dca2}
            chain = tp_path(entry, compute_projected_tps(symbol, temp), filled_mark=False)
            dca2_str = f"{dca2:.6f}" if dca2 is not None else "N/A (no DCA2)"
            flag = ("🎯 DOUBLE SURE BET\n" if is_ds else "") + ("🌊 HUGE DUMP INCOMING\n" if dump else "") + ("🚀 HUGE PUMP INCOMING\n" if pump else "") + ("⚠️ CAUTION: RISKY\n" if risky else "")
            await send_telegram(
                f"{flag}⚠️ *INSUFFICIENT FUNDS*\n\n"
                f"Symbol: {symbol}\nSide: {side.upper()}\nPattern: {pattern}\nTimeframe: {timeframe}\n\n"
                f"Entry: {entry:.6f}\n🧩 DCA Orders: DCA1: {dca1:.6f} | DCA2: {dca2_str}\n\n"
                f"🎯 TP Path\n{chain}\n\n"
                f"🕯 Wick: Upper {upper_w:.1f}% | Lower {lower_w:.1f}%\n"
                f"Δ Candle: {change:.2f}% | Δ 24h: {day:+.2f}%\nRequired Margin: ${capital:g}")

    except Exception as e:
        logging.error(f"Trade failed {symbol}: {e}")

# === SCANNING ===
def next_candle_wait():
    now = datetime.now(IST)
    secs = 300 - (now.minute * 60 + now.second) % 300
    return secs + 300 if secs < 30 else secs

async def scan_loop(symbols):
    size = math.ceil(len(symbols) / NUM_CHUNKS)
    chunks = [symbols[i:i + size] for i in range(0, len(symbols), size)]
    while True:
        wait = next_candle_wait()
        wake = time.time() + wait
        await asyncio.sleep(wait)
        minute = round(wake / 60)     # epoch minute keeps 30m/1h aligned to Binance closes
        for tf, mins in TF_INTERVAL_MINUTES.items():
            if minute % mins:
                continue
            logging.info(f"Scanning {tf}")
            for i, chunk in enumerate(chunks):
                # nothing can be traded in these two cases, so don't fetch at all
                if len(open_trades) >= MAX_OPEN_TRADES or not eth_ema_sync_ok((minute - mins) * 60000):
                    logging.info(f"Skipping {tf}: max trades or EMA sync")
                    break
                await asyncio.gather(*(process_symbol(s, tf) for s in chunk), return_exceptions=True)
                if i < len(chunks) - 1:
                    await asyncio.sleep(BATCH_DELAY)

async def daily_summary():
    while True:
        await asyncio.sleep(86400)
        try:
            total_pnl = sum(t.get('pnl_usdt', 0) for t in read_json(CLOSED_TRADE_FILE, []))
            usdt = (await exchange.fetch_balance()).get('USDT', {})
            total = usdt.get('free', 0) + usdt.get('total', 0)
            await send_telegram(f"📊 *Daily Summary*\nTotal PnL: ${total_pnl:.2f}\nOpen: {len(open_trades)}\nBalance: ${total:.2f}")
        except Exception as e:
            logging.error(f"Daily summary error: {e}")

async def main():
    global exchange, open_trades, eth_history
    exchange = ccxt.binance({'apiKey': API_KEY, 'secret': API_SECRET, 'enableRateLimit': True,
                             'options': {'defaultType': 'future', 'marginMode': 'isolated'}})
    await exchange.load_markets()
    symbols = [s for s, m in exchange.markets.items() if 'USDT' in s and m.get('swap') and m.get('active', True)]
    open_trades = read_json(TRADE_FILE, {})
    eth_history = read_json(ETH_HISTORY_FILE, [])
    await update_eth_trend()
    logging.info(f"Starting bot with {len(symbols)} symbols")
    await send_telegram(f"🚀 **Bot Restarted** @ {datetime.now(IST).strftime('%Y-%m-%d %H:%M IST')}\nPatterns + Wick Filter | SL: trend-based | Insufficient Warning Active")
    await asyncio.gather(scan_loop(symbols), sl_monitor_loop(), order_monitor_loop(),
                         daily_summary(), eth_filter_loop())

if __name__ == "__main__":
    asyncio.run(main())
