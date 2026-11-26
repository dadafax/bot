#!/usr/bin/env python3
"""
Halcyon — bot crypto (Telegram -> Kraken) + API + interface
Modes : demo (simulation) | validate (ordres vérifiés par Kraken, non exécutés) | live (ordres réels)
"""

from dotenv import load_dotenv
load_dotenv()  # avant "from config import *"

import os
import re
import json
import time
import base64
import queue
import random
import secrets
import sqlite3
import asyncio
import threading
from collections import deque
from contextlib import asynccontextmanager, closing
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Dict, Optional

import ccxt
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, Response
import uvicorn

from config import *

BASE_DIR = Path(__file__).parent


# ==============================
# MODE EFFECTIF (avec verrous de sécurité)
# ==============================

def resolve_mode() -> str:
    mode = MODE if MODE in ("demo", "validate", "live") else "demo"
    if mode in ("validate", "live"):
        if not (os.getenv("KRAKEN_API_KEY") and os.getenv("KRAKEN_API_SECRET")):
            print(f"⚠️ MODE={mode} mais clés Kraken absentes -> retour en demo")
            return "demo"
    if mode == "live":
        if LIVE_CONFIRM != "YES_I_ACCEPT_THE_RISK":
            print("⚠️ MODE=live refusé : LIVE_CONFIRM=YES_I_ACCEPT_THE_RISK manquant -> demo")
            return "demo"
        if not os.getenv("DASHBOARD_PASSWORD"):
            print("⚠️ MODE=live refusé : DASHBOARD_PASSWORD manquant -> demo")
            return "demo"
    return mode


TRADE_MODE = resolve_mode()


# ==============================
# MODÈLES
# ==============================

@dataclass
class Position:
    symbol: str
    side: str
    entry_price: float
    amount: float
    cost: float
    stop_loss: float
    take_profit: float
    opened_at: str
    tweet_info: str = ""
    score: int = 0
    current_price: float = 0.0
    pnl_usd: float = 0.0
    pnl_pct: float = 0.0
    opened_ts: float = 0.0
    fees_paid: float = 0.0


@dataclass
class Signal:
    username: str
    text: str
    score: int
    signal: str
    timestamp: str
    pair: Optional[str] = None
    ts: float = 0.0


@dataclass
class PortfolioState:
    balance: float = STARTING_BALANCE
    positions: List[Position] = field(default_factory=list)
    trade_history: List[dict] = field(default_factory=list)
    signals: List[Signal] = field(default_factory=list)
    starting_balance: float = STARTING_BALANCE
    day_start_value: float = STARTING_BALANCE
    is_running: bool = True
    last_update: str = ""
    trading_paused: bool = False
    pause_reason: str = ""
    close_all: bool = False

    def total_value(self, prices: Dict[str, float]) -> float:
        value = self.balance
        for pos in self.positions:
            price = prices.get(pos.symbol, pos.entry_price)
            value += pos.amount * price
        return value


state = PortfolioState()
prices_cache: Dict[str, float] = {}
lock = threading.Lock()
equity_history = deque(maxlen=30000)   # [timestamp_ms, valeur]
cooldowns: Dict[str, float] = {}
sell_failures: Dict[str, int] = {}
exchange = None                        # instance ccxt utilisée par le thread du bot


# ==============================
# BASE DE DONNÉES (SQLite)
# ==============================

def db_exec(sql: str, params=()):
    with closing(sqlite3.connect(DB_PATH, timeout=10)) as c:
        c.execute(sql, params)
        c.commit()


def db_query(sql: str, params=()):
    with closing(sqlite3.connect(DB_PATH, timeout=10)) as c:
        return c.execute(sql, params).fetchall()


def init_db():
    parent = Path(DB_PATH).parent
    if str(parent) not in ("", "."):
        parent.mkdir(parents=True, exist_ok=True)
    db_exec("CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT)")
    db_exec("CREATE TABLE IF NOT EXISTS equity (mode TEXT, ts INTEGER, value REAL)")
    db_exec("""CREATE TABLE IF NOT EXISTS signals_log (
        ts REAL, channel TEXT, text TEXT, score INTEGER, signal TEXT, pair TEXT, prices TEXT)""")


def save_state():
    try:
        with lock:
            payload = json.dumps({
                "balance": state.balance,
                "starting_balance": state.starting_balance,
                "day_start_value": state.day_start_value,
                "positions": [asdict(p) for p in state.positions],
                "trade_history": state.trade_history[-500:],
                "trading_paused": state.trading_paused,
                "pause_reason": state.pause_reason,
                "cooldowns": cooldowns,
            })
        db_exec(
            "INSERT INTO kv(k, v) VALUES(?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v",
            (f"state:{TRADE_MODE}", payload),
        )
    except Exception as e:
        print(f"⚠️ Sauvegarde état impossible : {e}")


def load_state():
    try:
        rows = db_query("SELECT v FROM kv WHERE k = ?", (f"state:{TRADE_MODE}",))
        if rows:
            d = json.loads(rows[0][0])
            fields = Position.__dataclass_fields__
            with lock:
                state.balance = d["balance"]
                state.starting_balance = d.get("starting_balance", state.balance)
                state.day_start_value = d.get("day_start_value", state.balance)
                state.positions = [Position(**{k: v for k, v in p.items() if k in fields}) for p in d.get("positions", [])]
                state.trade_history = d.get("trade_history", [])
                state.trading_paused = d.get("trading_paused", False)
                state.pause_reason = d.get("pause_reason", "")
                cooldowns.update(d.get("cooldowns", {}))
            print(f"💾 État restauré ({len(state.positions)} position(s), {len(state.trade_history)} trade(s))")
        eq = db_query("SELECT ts, value FROM equity WHERE mode = ? ORDER BY ts DESC LIMIT 30000", (TRADE_MODE,))
        for ts, v in reversed(eq):
            equity_history.append([ts, v])
    except Exception as e:
        print(f"⚠️ Chargement état impossible : {e}")


def log_post(post: dict, score: int, signal: str, pair: Optional[str]):
    try:
        db_exec(
            "INSERT INTO signals_log VALUES (?,?,?,?,?,?,?)",
            (time.time(), post["user"], post["text"], score, signal, pair or "", json.dumps(prices_cache)),
        )
    except Exception as e:
        print(f"⚠️ Journal signaux : {e}")


def pause_trading(reason: str):
    with lock:
        state.trading_paused = True
        state.pause_reason = reason
    print(f"⛔ TRADING EN PAUSE : {reason}")
    save_state()


# ==============================
# KRAKEN
# ==============================

def make_exchange(authenticated: bool):
    params = {"enableRateLimit": True}
    if authenticated:
        params["apiKey"] = os.environ["KRAKEN_API_KEY"]
        params["secret"] = os.environ["KRAKEN_API_SECRET"]
    return ccxt.kraken(params)


def get_current_prices(ex, symbols: List[str]) -> Dict[str, float]:
    prices = {}
    for symbol in symbols:
        try:
            ticker = ex.fetch_ticker(symbol)
            if ticker.get("last"):
                prices[symbol] = ticker["last"]
        except Exception:
            pass
    return prices


class OrderProblem(Exception):
    """Ordre refusé ou impossible (rien n'a été exécuté)."""


class OrderUncertain(Exception):
    """On ne sait pas si l'ordre a été exécuté : intervention humaine nécessaire."""


def _fees(order: dict, base_ccy: str):
    fee_quote = fee_base = 0.0
    fees = order.get("fees") or ([order["fee"]] if order.get("fee") else [])
    for f in fees:
        if not f or f.get("cost") is None:
            continue
        if f.get("currency") == base_ccy:
            fee_base += float(f["cost"])
        else:
            fee_quote += float(f["cost"])
    return fee_quote, fee_base


def _min_amount(symbol: str) -> float:
    m = exchange.market(symbol)
    return float(((m.get("limits") or {}).get("amount") or {}).get("min") or 0)


def wait_for_fill(order: dict, symbol: str) -> dict:
    oid = order.get("id")
    for _ in range(8):
        try:
            o = exchange.fetch_order(oid, symbol)
            if o.get("status") == "closed" and (o.get("filled") or 0) > 0:
                return o
            if o.get("status") in ("canceled", "expired", "rejected"):
                raise OrderProblem(f"Ordre {oid} {o.get('status')}")
        except OrderProblem:
            raise
        except Exception as e:
            print(f"… attente confirmation ordre {oid} : {e}")
        time.sleep(1.5)
    raise OrderUncertain(f"Ordre {oid} ({symbol}) non confirmé : vérifie ton compte Kraken")


def execute_buy(symbol: str, size_quote: float, ref_price: float) -> dict:
    if TRADE_MODE == "demo":
        return {"price": ref_price, "amount": size_quote / ref_price, "cost": size_quote, "fees": 0.0}

    market = exchange.market(symbol)
    amount = float(exchange.amount_to_precision(symbol, size_quote / ref_price))
    min_amt = _min_amount(symbol)
    if amount <= 0 or amount < min_amt:
        raise OrderProblem(f"Montant trop faible pour {symbol} ({amount} < minimum {min_amt})")

    if TRADE_MODE == "validate":
        exchange.create_order(symbol, "market", "buy", amount, None, {"validate": True})
        print(f"🧪 Achat VALIDÉ par Kraken (non exécuté) : {amount} {symbol}")
        return {"price": ref_price, "amount": amount, "cost": amount * ref_price, "fees": 0.0}

    order = exchange.create_order(symbol, "market", "buy", amount)
    o = wait_for_fill(order, symbol)
    filled = float(o["filled"])
    avg = float(o.get("average") or o.get("price") or ref_price)
    fee_q, fee_b = _fees(o, market["base"])
    return {"price": avg, "amount": filled - fee_b, "cost": filled * avg + fee_q, "fees": fee_q}


def execute_sell(pos: Position, ref_price: float) -> dict:
    if TRADE_MODE in ("demo", "validate"):
        return {"price": ref_price, "proceeds": pos.amount * ref_price, "fees": 0.0}

    market = exchange.market(pos.symbol)
    bal = exchange.fetch_balance()
    free = float((bal.get("free") or {}).get(market["base"], 0) or 0)
    amount = float(exchange.amount_to_precision(pos.symbol, min(pos.amount, free)))
    if amount <= 0 or amount < _min_amount(pos.symbol):
        raise OrderProblem(f"Vente impossible {pos.symbol} : solde {free} insuffisant ou sous le minimum")

    order = exchange.create_order(pos.symbol, "market", "sell", amount)
    o = wait_for_fill(order, pos.symbol)
    filled = float(o["filled"])
    avg = float(o.get("average") or o.get("price") or ref_price)
    fee_q, _ = _fees(o, market["base"])
    return {"price": avg, "proceeds": filled * avg - fee_q, "fees": fee_q}


def sync_balance():
    if TRADE_MODE != "live":
        return
    try:
        bal = exchange.fetch_balance()
        free = float((bal.get("free") or {}).get(QUOTE, 0) or 0)
        with lock:
            state.balance = free
    except Exception as e:
        print(f"⚠️ Synchronisation du solde impossible : {e}")


def startup_live():
    """Vérifications au démarrage en mode live."""
    bal = exchange.fetch_balance()
    free_all = bal.get("free") or {}
    quote_free = float(free_all.get(QUOTE, 0) or 0)
    with lock:
        first_run = not state.trade_history and not state.positions and state.starting_balance == STARTING_BALANCE
        state.balance = quote_free
        if first_run:
            state.starting_balance = quote_free
            state.day_start_value = quote_free
    print(f"💶 Solde Kraken disponible : {quote_free:.2f} {QUOTE}")
    for pos in list(state.positions):
        base = pos.symbol.split("/")[0]
        have = float(free_all.get(base, 0) or 0)
        if have < pos.amount * 0.98:
            pause_trading(f"Position suivie {pos.symbol} introuvable chez Kraken (solde {have} < {pos.amount}). Vérifie à la main.")
    save_state()


# ==============================
# ANALYSE DES MESSAGES
# ==============================

TOPIC_KEYWORDS = {
    "bitcoin", "btc", "crypto", "cryptocurrency", "ethereum", "eth",
    "solana", "xrp", "ripple", "doge", "dogecoin", "cardano",
    "avalanche", "avax", "chainlink",
}

KEYWORD_TO_BASE = {
    "bitcoin": "BTC", "btc": "BTC", "ethereum": "ETH", "eth": "ETH", "solana": "SOL",
    "xrp": "XRP", "ripple": "XRP", "doge": "DOGE", "dogecoin": "DOGE", "cardano": "ADA",
    "avalanche": "AVAX", "avax": "AVAX", "chainlink": "LINK",
}


def _has_word(text: str, word: str) -> bool:
    return re.search(rf"\b{re.escape(word)}\b", text) is not None


def analyze_tweet(text: str, username: str):
    text_lower = text.lower().strip()
    if len(text_lower) < 10:
        return None, 0
    if not any(_has_word(text_lower, k) for k in TOPIC_KEYWORDS):
        return None, 0

    content = 0
    for phrase in STRONG_BULLISH_PHRASES:
        if phrase in text_lower:
            content += 4
    for phrase in STRONG_BEARISH_PHRASES:
        if phrase in text_lower:
            content -= 4
    for kw in BULLISH_KEYWORDS:
        if kw not in TOPIC_KEYWORDS and _has_word(text_lower, kw):
            content += 1
    for kw in BEARISH_KEYWORDS:
        if _has_word(text_lower, kw):
            content -= 1

    if content == 0:
        return None, 0

    weight = ACCOUNTS.get(username.lower(), 1)
    score = content + weight if content > 0 else content - weight

    if score >= MIN_SCORE_TO_TRADE:
        return "bullish", score
    if score <= -MIN_SCORE_TO_TRADE:
        return "bearish", score
    return None, score


def choose_symbol(text: str, prices: Dict[str, float]):
    """Paire citée dans le message (si une seule crypto est mentionnée), sinon BTC."""
    mentioned = {b for kw, b in KEYWORD_TO_BASE.items() if _has_word(text.lower(), kw)}
    if len(mentioned) == 1:
        sym = f"{next(iter(mentioned))}/{QUOTE}"
        if sym in prices:
            return sym
    default = f"BTC/{QUOTE}"
    if default in prices:
        return default
    available = [s for s in ALLOWED_PAIRS if s in prices]
    return random.choice(available) if available else None


# ==============================
# OUVERTURE / FERMETURE
# ==============================

def realized_today() -> float:
    start = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
    return sum(t.get("pnl_usd", 0) for t in state.trade_history if t.get("ts", 0) >= start)


def try_open(symbol: str, price: float, tweet_info: str, score: int) -> bool:
    now = time.time()
    real = TRADE_MODE != "demo"
    loss_pause = None

    with lock:
        if state.trading_paused:
            return False
        if any(p.symbol == symbol for p in state.positions):
            return False
        if real and len(state.positions) >= MAX_OPEN_POSITIONS:
            print(f"↩︎ Ignoré : {MAX_OPEN_POSITIONS} positions déjà ouvertes")
            return False
        if now - cooldowns.get(symbol, 0) < COOLDOWN_SECONDS:
            print(f"↩︎ Ignoré : {symbol} en pause après une clôture récente")
            return False
        if real and realized_today() <= -DAILY_LOSS_LIMIT:
            loss_pause = f"Limite de perte journalière atteinte ({DAILY_LOSS_LIMIT} {QUOTE})"
        size = state.balance * POSITION_SIZE_PCT
        if real:
            size = min(size, MAX_ORDER_QUOTE)
            if size < MIN_ORDER_QUOTE or size > state.balance:
                print(f"↩︎ Ignoré : taille d'ordre {size:.2f} {QUOTE} hors limites (min {MIN_ORDER_QUOTE})")
                return False
        elif state.balance <= 20:
            return False

    if loss_pause:
        pause_trading(loss_pause)
        return False

    try:
        fill = execute_buy(symbol, size, price)
    except OrderUncertain as e:
        pause_trading(str(e))
        return False
    except ccxt.NetworkError as e:
        pause_trading(f"Erreur réseau pendant un achat ({e}) : vérifie Kraken avant de reprendre")
        return False
    except Exception as e:
        print(f"❌ Achat {symbol} échoué : {e}")
        return False

    entry = fill["price"]
    with lock:
        state.positions.append(Position(
            symbol=symbol, side="long", entry_price=entry, amount=fill["amount"], cost=fill["cost"],
            stop_loss=entry * (1 - STOP_LOSS_PCT), take_profit=entry * (1 + TAKE_PROFIT_PCT),
            opened_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"), tweet_info=tweet_info,
            score=score, current_price=entry, opened_ts=now, fees_paid=fill["fees"],
        ))
        state.balance -= fill["cost"]
    print(f"✅ [{TRADE_MODE}] Position ouverte : {symbol} @ {entry:.4f} (score {score})")
    save_state()
    return True


def check_and_close_positions(prices: Dict[str, float], force_reason: Optional[str] = None):
    to_close = []
    with lock:
        for pos in state.positions:
            cp = prices.get(pos.symbol)
            if cp is None:
                continue
            pos.current_price = cp
            pos.pnl_pct = (cp - pos.entry_price) / pos.entry_price
            pos.pnl_usd = pos.amount * (cp - pos.entry_price)
            reason = force_reason
            if not reason:
                if cp <= pos.stop_loss:
                    reason = "Stop-Loss"
                elif cp >= pos.take_profit:
                    reason = "Take-Profit"
            if reason:
                to_close.append((pos, reason, cp))

    for pos, reason, cp in to_close:
        key = f"{pos.symbol}|{pos.opened_ts}"
        try:
            sale = execute_sell(pos, cp)
        except OrderUncertain as e:
            pause_trading(str(e))
            continue
        except ccxt.NetworkError as e:
            pause_trading(f"Erreur réseau pendant une vente ({e}) : vérifie Kraken avant de reprendre")
            continue
        except Exception as e:
            sell_failures[key] = sell_failures.get(key, 0) + 1
            print(f"❌ Vente {pos.symbol} échouée ({sell_failures[key]}/3) : {e}")
            if sell_failures[key] >= 3:
                pause_trading(f"Vente de {pos.symbol} impossible après 3 essais : {e}")
            continue

        pnl = sale["proceeds"] - pos.cost
        with lock:
            state.positions = [p for p in state.positions if p is not pos]
            state.balance += sale["proceeds"]
            state.trade_history.append({
                "symbol": pos.symbol, "reason": reason, "pnl_usd": pnl,
                "pnl_pct": pnl / pos.cost if pos.cost else 0.0,
                "entry_price": pos.entry_price, "exit_price": sale["price"],
                "ts": time.time(), "opened_ts": pos.opened_ts,
                "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            })
            cooldowns[pos.symbol] = time.time()
        sell_failures.pop(key, None)
        print(f"{'🛑' if reason == 'Stop-Loss' else '🎯' if reason == 'Take-Profit' else '🔔'} {reason} {pos.symbol} | {pnl:+.2f} {QUOTE}")
        save_state()


# ==============================
# TELEGRAM
# ==============================

posts_queue: "queue.Queue[dict]" = queue.Queue()


def telegram_enabled() -> bool:
    return all(os.getenv(k) for k in ("TG_API_ID", "TG_API_HASH", "TG_SESSION"))


def start_telegram_listener():
    from telethon import TelegramClient, events
    from telethon.sessions import StringSession

    async def run():
        while state.is_running:
            try:
                client = TelegramClient(
                    StringSession(os.environ["TG_SESSION"]),
                    int(os.environ["TG_API_ID"]),
                    os.environ["TG_API_HASH"],
                )
                await client.start()

                valid = []
                for ch in TELEGRAM_CHANNELS:
                    try:
                        await client.get_entity(ch)
                        valid.append(ch)
                        print(f"📡 Canal OK : {ch}")
                    except Exception as e:
                        print(f"⚠️ Canal introuvable '{ch}' : {e}")

                if not valid:
                    print("Aucun canal valide, nouvelle tentative dans 60 s")
                    await client.disconnect()
                    await asyncio.sleep(60)
                    continue

                @client.on(events.NewMessage(chats=valid))
                async def handler(event):
                    if event.is_group:      # ignore les groupes de discussion
                        return
                    text = event.message.message or ""
                    if not text:
                        return
                    chat = await event.get_chat()
                    username = (getattr(chat, "username", None) or str(event.chat_id)).lower()
                    print(f"📩 {username} : {text[:80]!r}")
                    posts_queue.put({
                        "id": f"{event.chat_id}:{event.message.id}",
                        "user": username,
                        "text": text,
                        "ts": event.message.date.timestamp(),
                    })

                print("Telegram connecté, écoute en cours…")
                await client.run_until_disconnected()
            except Exception as e:
                print(f"Erreur Telegram : {e} — reconnexion dans 15 s")
                await asyncio.sleep(15)

    threading.Thread(target=lambda: asyncio.run(run()), daemon=True).start()


# ==============================
# BOUCLE PRINCIPALE
# ==============================

DEMO_TWEETS = [
    {"user": "watcherguru", "text": "BREAKING: US to create a Strategic Bitcoin Reserve, this is huge for Bitcoin"},
    {"user": "watcherguru", "text": "JUST IN: Bitcoin ETF approved, institutional adoption is massive"},
    {"user": "watcherguru", "text": "Bitcoin ban announced in a major country, crackdown on crypto begins"},
    {"user": "whale_alert_io", "text": "1,000 BTC transferred from unknown wallet to Binance"},
    {"user": "watcherguru", "text": "Ethereum scaling continues to improve, Layer 2 adoption is great for ETH"},
]

seen_ids = deque(maxlen=5000)


def handle_post(post: dict, prices: Dict[str, float]):
    username, text = post["user"], post["text"]
    signal_type, score = analyze_tweet(text, username)
    if signal_type is None and score == 0:
        log_post(post, 0, "none", None)
        return

    sig = Signal(
        username=username, text=text[:280], score=score, signal=signal_type or "none",
        timestamp=datetime.now().strftime("%Y-%m-%d %H:%M:%S"), ts=time.time(),
    )

    if signal_type == "bullish":
        age = time.time() - post.get("ts", time.time())
        if age > MAX_SIGNAL_AGE:
            print(f"⏱️ Message trop ancien ({int(age)} s) : pas d'achat")
        else:
            symbol = choose_symbol(text, prices)
            if symbol and try_open(symbol, prices[symbol], f"@{username}: {text[:60]}...", score):
                sig.pair = symbol

    log_post(post, score, sig.signal, sig.pair)
    with lock:
        state.signals.insert(0, sig)
        state.signals = state.signals[:15]
        state.last_update = datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def bot_loop():
    global exchange, prices_cache
    print(f"Bot démarré — mode {TRADE_MODE} — devise {QUOTE}")
    try:
        exchange = make_exchange(TRADE_MODE in ("validate", "live"))
        exchange.load_markets()
        print("Connexion Kraken OK")
        if TRADE_MODE == "live":
            startup_live()
    except Exception as e:
        print(f"Erreur au démarrage Kraken : {e}")
        state.is_running = False
        return

    use_telegram = telegram_enabled()
    if not use_telegram:
        print("Telegram non configuré : faux messages de démo")

    while state.is_running:
        try:
            prices = get_current_prices(exchange, ALLOWED_PAIRS)
            if not prices:
                print("⚠️ Aucun prix reçu, nouvelle tentative…")
                time.sleep(5)
                continue
            prices_cache = prices
            sync_balance()
            check_and_close_positions(prices)

            if state.close_all:
                state.close_all = False
                check_and_close_positions(prices, force_reason="Arrêt manuel")
                pause_trading("Arrêt manuel demandé (close_all)")

            with lock:
                total = state.total_value(prices)
            now_ms = int(time.time() * 1000)
            equity_history.append([now_ms, round(total, 2)])
            try:
                db_exec("INSERT INTO equity VALUES (?,?,?)", (TRADE_MODE, now_ms, round(total, 2)))
            except Exception:
                pass

            if use_telegram:
                while not posts_queue.empty():
                    post = posts_queue.get_nowait()
                    if post["id"] in seen_ids:
                        continue
                    seen_ids.append(post["id"])
                    handle_post(post, prices)
            else:
                t = random.choice(DEMO_TWEETS)
                handle_post({"id": str(time.time()), "user": t["user"], "text": t["text"], "ts": time.time()}, prices)

            save_state()
            time.sleep(CHECK_INTERVAL)

        except Exception as e:
            print(f"Erreur : {e}")
            time.sleep(5)


# ==============================
# API
# ==============================

@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    load_state()
    if telegram_enabled():
        start_telegram_listener()
    threading.Thread(target=bot_loop, daemon=True).start()
    yield
    state.is_running = False


app = FastAPI(title="Halcyon Bot API", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def basic_auth(request: Request, call_next):
    pwd = os.getenv("DASHBOARD_PASSWORD")
    if not pwd or request.url.path == "/health" or request.method == "OPTIONS":
        return await call_next(request)
    header = request.headers.get("authorization", "")
    ok = False
    if header.startswith("Basic "):
        try:
            _, _, given = base64.b64decode(header[6:]).decode().partition(":")
            ok = secrets.compare_digest(given, pwd)
        except Exception:
            ok = False
    if not ok:
        return Response(status_code=401, headers={"WWW-Authenticate": 'Basic realm="Halcyon"'})
    return await call_next(request)


@app.get("/")
def home():
    return FileResponse(BASE_DIR / "web" / "index.html")


@app.get("/health")
def health():
    return {"ok": True}


@app.get("/api/status")
def get_status():
    return {
        "is_running": state.is_running,
        "mode": TRADE_MODE,
        "quote": QUOTE,
        "telegram": telegram_enabled(),
        "trading_paused": state.trading_paused,
        "pause_reason": state.pause_reason,
        "last_update": state.last_update,
        "positions_count": len(state.positions),
    }


@app.post("/api/pause")
def api_pause():
    pause_trading("Pause manuelle")
    return {"ok": True, "trading_paused": True}


@app.post("/api/resume")
def api_resume():
    with lock:
        state.trading_paused = False
        state.pause_reason = ""
    save_state()
    print("▶️ Trading repris")
    return {"ok": True, "trading_paused": False}


@app.post("/api/close_all")
def api_close_all():
    """Clôture toutes les positions suivies au prochain cycle, puis met le trading en pause."""
    state.close_all = True
    return {"ok": True, "message": "Clôture de toutes les positions demandée"}


@app.get("/api/kraken/check")
def kraken_check():
    if not (os.getenv("KRAKEN_API_KEY") and os.getenv("KRAKEN_API_SECRET")):
        return {"ok": False, "error": "Clés Kraken absentes"}
    try:
        bal = make_exchange(True).fetch_balance()
        return {"ok": True, "balances": {k: v for k, v in (bal.get("free") or {}).items() if v}}
    except Exception as e:
        return {"ok": False, "error": str(e)[:200]}


@app.get("/api/portfolio")
def get_portfolio():
    with lock:
        total = state.total_value(prices_cache)
        invested = sum(p.cost for p in state.positions)
        unrealized = sum(p.pnl_usd for p in state.positions)
        return {
            "cash": round(state.balance, 2),
            "invested": round(invested, 2),
            "unrealized_pnl": round(unrealized, 2),
            "total_value": round(total, 2),
            "starting_balance": state.starting_balance,
            "day_pnl": round(total - state.day_start_value, 2),
            "day_pnl_pct": round((total - state.day_start_value) / state.day_start_value * 100, 2) if state.day_start_value else 0,
            "positions_count": len(state.positions),
        }


@app.get("/api/positions")
def get_positions():
    with lock:
        return [
            {
                "symbol": p.symbol, "side": p.side,
                "entry_price": round(p.entry_price, 4),
                "current_price": round(p.current_price or p.entry_price, 4),
                "amount": round(p.amount, 6), "cost": round(p.cost, 2),
                "stop_loss": round(p.stop_loss, 4), "take_profit": round(p.take_profit, 4),
                "pnl_usd": round(p.pnl_usd, 2), "pnl_pct": round(p.pnl_pct * 100, 2),
                "score": p.score, "opened_at": p.opened_at, "opened_ts": p.opened_ts,
                "tweet_info": p.tweet_info,
            }
            for p in state.positions
        ]


@app.get("/api/signals")
def get_signals():
    with lock:
        return [
            {"username": s.username, "text": s.text, "score": s.score, "signal": s.signal,
             "timestamp": s.timestamp, "pair": s.pair, "ts": s.ts}
            for s in state.signals
        ]


@app.get("/api/history")
def get_history():
    with lock:
        return state.trade_history[-500:]


@app.get("/api/equity")
def get_equity():
    with lock:
        return {"points": list(equity_history)}


ohlc_exchange = ccxt.kraken({"enableRateLimit": True})
ohlc_lock = threading.Lock()
ohlc_cache: Dict[str, tuple] = {}
OHLC_RANGES = {"1H": ("1m", 60), "24H": ("15m", 96), "7J": ("1h", 168), "30J": ("4h", 180)}


@app.get("/api/ohlc")
def get_ohlc(symbol: str = "BTC/USD", range: str = "24H"):
    empty = {"t": [], "c": []}
    symbol = f"{symbol.split('/')[0]}/{QUOTE}"      # l'interface demande BTC/USD : on adapte à ta devise
    if symbol not in ALLOWED_PAIRS or range not in OHLC_RANGES:
        return empty
    key = f"{symbol}:{range}"
    cached = ohlc_cache.get(key)
    if cached and time.time() - cached[0] < 20:
        return cached[1]
    tf, limit = OHLC_RANGES[range]
    try:
        with ohlc_lock:
            candles = ohlc_exchange.fetch_ohlcv(symbol, tf, limit=limit)[-limit:]
    except Exception as e:
        print(f"Erreur OHLC : {e}")
        return cached[1] if cached else empty
    data = {"t": [c[0] for c in candles], "c": [c[4] for c in candles]}
    ohlc_cache[key] = (time.time(), data)
    return data


if __name__ == "__main__":
    print("\n" + "=" * 50)
    print(f"  HALCYON BOT — mode {TRADE_MODE.upper()}")
    print("=" * 50)
    print(f"\nAPI : http://127.0.0.1:{API_PORT}\nCtrl+C pour arrêter\n")
    uvicorn.run(app, host="0.0.0.0", port=API_PORT, log_level="info")