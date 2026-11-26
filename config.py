# ==============================
# CONFIGURATION DU BOT
# ==============================
import os

# --- Mode -------------------------------------------------------
# demo     : tout est simulé (aucun appel authentifié à Kraken)
# validate : les achats sont envoyés à Kraken avec validate=true (vérifiés, jamais exécutés)
# live     : VRAIS ordres sur ton compte Kraken (voir garde-fous plus bas)
MODE = os.getenv("MODE", "demo").lower()

# Devise de cotation de ton compte Kraken : "EUR" ou "USD"
# (regarde dans quelle devise est ton solde : les paires doivent correspondre)
QUOTE = os.getenv("QUOTE", "USD").upper()

API_PORT = int(os.getenv("PORT", 8000))

# --- Simulation (demo / validate uniquement) --------------------
STARTING_BALANCE = 1000.0

# --- Stratégie ---------------------------------------------------
STOP_LOSS_PCT = 0.04
TAKE_PROFIT_PCT = 0.08
POSITION_SIZE_PCT = 0.15
MIN_SCORE_TO_TRADE = 4

_BASES = ["BTC", "ETH", "SOL", "XRP", "ADA", "DOGE", "AVAX", "LINK"]
ALLOWED_PAIRS = [f"{b}/{QUOTE}" for b in _BASES]

# --- GARDE-FOUS (appliqués en validate et live) -------------------
# Confirmation explicite obligatoire pour passer en live
LIVE_CONFIRM = os.getenv("LIVE_CONFIRM", "")          # doit valoir YES_I_ACCEPT_THE_RISK
MAX_ORDER_QUOTE = float(os.getenv("MAX_ORDER_QUOTE", "25"))     # taille maxi d'un ordre
MIN_ORDER_QUOTE = float(os.getenv("MIN_ORDER_QUOTE", "10"))     # en dessous : on n'ouvre pas
MAX_OPEN_POSITIONS = int(os.getenv("MAX_OPEN_POSITIONS", "2"))
DAILY_LOSS_LIMIT = float(os.getenv("DAILY_LOSS_LIMIT", "10"))   # perte réalisée max / jour (UTC)
COOLDOWN_SECONDS = int(os.getenv("COOLDOWN_SECONDS", "1800"))   # pause par paire après clôture
MAX_SIGNAL_AGE = int(os.getenv("MAX_SIGNAL_AGE", "180"))        # ignore les messages plus vieux (s)

# --- Stockage ---------------------------------------------------
# Sur Railway : ajoute un Volume monté sur /data et mets DB_PATH=/data/bot.db
DB_PATH = os.getenv("DB_PATH", "bot.db")

# --- Sources Telegram -------------------------------------------
# !!! Recopie ici TON dictionnaire ACCOUNTS (usernames fournis par list_channels.py) !!!
ACCOUNTS = {
    "whale_alert_io": 1,
    "watcherguru": 2,
    "wublockchainenglish": 3,
    "CoinMarketCapAnnouncements": 2,
}

TELEGRAM_CHANNELS = list(ACCOUNTS.keys())

STRONG_BULLISH_PHRASES = [
    "strategic bitcoin reserve",
    "bitcoin reserve",
    "crypto capital of the world",
    "make the usa the crypto",
    "bitcoin etf approved",
    "etf approved",
    "pro-crypto",
    "huge for bitcoin",
    "bitcoin is the future",
    "buy bitcoin",
    "accumulate bitcoin",
]

STRONG_BEARISH_PHRASES = [
    "ban bitcoin",
    "ban crypto",
    "crypto ban",
    "bitcoin ban",
    "crackdown on crypto",
    "sec lawsuit",
    "crypto is a scam",
    "bitcoin is a scam",
]

BULLISH_KEYWORDS = [
    "bitcoin", "btc", "crypto", "cryptocurrency", "ethereum", "eth",
    "solana", "doge", "bullish", "moon", "all time high", "ath",
    "etf", "adoption", "reserve", "accumulate", "institutional",
    "massive", "huge", "great for", "buy",
]

BEARISH_KEYWORDS = [
    "ban", "banned", "crackdown", "regulation", "lawsuit",
    "fraud", "scam", "crash", "dump", "sell", "bearish",
    "bubble", "overvalued", "restriction",
]

CHECK_INTERVAL = 20