import asyncio
import html
import json
import logging
import math
import os
import re
import sys
import threading
import time
import urllib.parse
import xml.etree.ElementTree as ET
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Awaitable, Callable
from zoneinfo import ZoneInfo

import httpx
import yfinance as yf
from bs4 import BeautifulSoup
from flask import Flask
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ParseMode
from telegram.error import BadRequest
from telegram.ext import (
    ApplicationBuilder,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)
from telegram.request import HTTPXRequest

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("tgpersonalbot")

_LOG_BUFFER: deque[str] = deque(maxlen=80)


class _RingBufferHandler(logging.Handler):
    def emit(self, record: logging.LogRecord) -> None:
        try:
            msg = self.format(record)
            if BOT_TOKEN:
                msg = msg.replace(BOT_TOKEN, "***")
            _LOG_BUFFER.append(msg)
        except Exception:
            pass


_ring_handler = _RingBufferHandler()
_ring_handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s", datefmt="%H:%M:%S"))
logging.getLogger().addHandler(_ring_handler)

# --- Config ---
BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
ALLOWED_USER_ID_RAW = os.environ.get("ALLOWED_USER_ID", "").strip()
ALLOWED_USER_ID = int(ALLOWED_USER_ID_RAW) if ALLOWED_USER_ID_RAW.isdigit() else None

UPSTASH_URL = os.environ.get("UPSTASH_REDIS_REST_URL", "").strip()
UPSTASH_TOKEN = os.environ.get("UPSTASH_REDIS_REST_TOKEN", "").strip()
SELF_PING_URL = (os.environ.get("SELF_PING_URL") or os.environ.get("RENDER_EXTERNAL_URL") or "").strip()
SELF_PING_INTERVAL = max(60, int(os.environ.get("SELF_PING_INTERVAL", "300")))
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATE_FILE = os.environ.get("STATE_FILE", os.path.join(BASE_DIR, "bot_state.json"))

DEFAULT_STOCKS = [
    "SOUTHBANK.NS",
    "WIPRO.NS",
    "IDFCFIRSTB.NS",
    "ITC.NS",
    "YESBANK.NS",
    "KTKBANK.NS",
    "JYOTHYLAB.NS",
    "PGINVIT.NS",
]
TICKER_RE = re.compile(r"^[A-Z0-9._&-]{1,24}$")

_SEO_NOISE_RE = re.compile(
    r"(share price\s*(?:$|[-–|])|share price (?:live )?today|live nse\b.*\bstock price|stock price, news, quote|stock forecast|price target|prediction for 20|charts\s*-|fundamentals & ratios)",
    re.IGNORECASE,
)
_EMERGENCY_RE = re.compile(
    r"\b("
    r"sebi|rbi|ed raid|cbi|fraud|scam|probe|investigation|penalty|penalties|fine[ds]?|ban|banned|"
    r"suspended|suspension|trading halt|halted|insolvency|bankrupt(?:cy)?|nclt|default(?:ed|s)?|"
    r"whistleblower|arrested|show[- ]cause|resigns?|resignation|fire|explosion|blast|shutdown|"
    r"strike|cyber[- ]?attack|data breach|recall|crash(?:es|ed)?|plunge[sd]?|nosedive[sd]?|"
    r"tank(?:ed|s)?|lower circuit|upper circuit|delist(?:ing|ed)?|takeover|buyout|open offer|"
    r"profit warning|earnings shock|huge loss"
    r")\b",
    re.IGNORECASE,
)
_UP_REASON_RE = re.compile(
    r"\b(surge[sd]?|jump[sd]?|rally|rallies|soar[sd]?|gain[sd]?|rise[sd]?|rising|rebounds?|high|order win|"
    r"contract|approval|nod|upgrade[sd]?|overweight|buyback|dividend|bonus|split|beats?|record|index entry)\b",
    re.IGNORECASE,
)
_DOWN_REASON_RE = re.compile(
    r"\b(slump[sd]?|fall[sd]?|drop[sd]?|plunge[sd]?|crash(?:es|ed)?|decline[sd]?|slide[sd]?|low|"
    r"loss(?:es)?|miss(?:es|ed)?|downgrade[sd]?|sell[- ]?off|sells?|stake sale|block deal|penalty|"
    r"fine[ds]?|probe|resign|halt|weak|pressure)\b",
    re.IGNORECASE,
)
_CATALYST_RE = re.compile(
    r"\b(q[1-4]|results?|earnings|profit|revenue|sales|deal|stake|acquires?|acquisition|merger|"
    r"raises?|ncds?|debentures?|allot[st]?|dividend|rating|ipo|order|contract|reit|nifty|it sector)\b",
    re.IGNORECASE,
)
_STOP_NAME_WORDS = {"limited", "ltd", "india", "industries", "services", "office", "parks", "business", "reit", "corp", "company"}
_NON_ENGLISH_SCRIPT_RE = re.compile(r"[\u0400-\u04FF\u0600-\u06FF\u0900-\u0DFF\u4E00-\u9FFF]")
_NON_ENGLISH_HOSTS = (
    "aajtak.in",
    "abplive.com",
    "jagran.com",
    "amarujala.com",
    "bhaskar.com",
    "navbharattimes.indiatimes.com",
    "zeenews.india.com/hindi",
    "hindi.",
    "/hindi/",
    "ad-hoc-news.de",
)


def _is_english_text(text: str) -> bool:
    if not text or _NON_ENGLISH_SCRIPT_RE.search(text):
        return False
    letters = [ch for ch in text if ch.isalpha()]
    if not letters:
        return True
    ascii_letters = sum(1 for ch in letters if "a" <= ch.lower() <= "z")
    return (ascii_letters / len(letters)) >= 0.85


def _is_english_url(url: str) -> bool:
    low = url.lower()
    return not any(h in low for h in _NON_ENGLISH_HOSTS)


@dataclass
class NewsItem:
    title: str
    link: str
    source: str
    published: str = ""
    published_ts: float = 0.0
    is_emergency: bool = False
    resolved_url: str = ""
    summary_points: list[str] = field(default_factory=list)
    rss_summary: str = ""


@dataclass
class StockSnapshot:
    symbol: str
    name: str
    exchange: str
    price: float
    change_pct: float
    news: list[NewsItem]
    prev_close: float = 0.0
    day_high: float = 0.0
    day_low: float = 0.0
    day_open: float = 0.0
    move_reason: str = ""
    emergency_news: list[NewsItem] = field(default_factory=list)
    backup_news: list[NewsItem] = field(default_factory=list)


@dataclass
class UserConfig:
    stocks: list[str] = field(default_factory=lambda: list(DEFAULT_STOCKS))
    news_limit: int = 4
    alert_pct: float = 2.0
    keywords: dict[str, str] = field(default_factory=dict)  # {symbol: custom_query}


SNAPSHOT_CACHE: dict[int, dict[str, StockSnapshot]] = {}
ARTICLE_CACHE: dict[str, tuple[str, list[str]]] = {}
DECODE_CACHE: dict[str, str] = {}
CONFIG_CACHE: dict[tuple[str, int], UserConfig] = {}
NAME_CACHE: dict[str, str] = {}
ACTIVE_TASKS: dict[int, dict[str, asyncio.Task]] = {}
# Pending chat prompts: {user_id: {"mode": "ADD_NSE"|"ADD_BSE"|"SET_ALERT"|"SET_KW", "symbol": str|None}}
PENDING_INPUT: dict[int, dict[str, str | None]] = {}
_HTTP_CLIENTS: dict[int, httpx.AsyncClient] = {}


def _get_http_client() -> httpx.AsyncClient:
    loop = asyncio.get_running_loop()
    key = id(loop)
    client = _HTTP_CLIENTS.get(key)
    if client is None or client.is_closed:
        client = httpx.AsyncClient(
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=6.0,
            follow_redirects=True,
            transport=httpx.AsyncHTTPTransport(local_address="0.0.0.0", retries=1),
            limits=httpx.Limits(max_connections=30, max_keepalive_connections=15),
        )
        _HTTP_CLIENTS[key] = client
    return client


def _clone_cfg(cfg: UserConfig) -> UserConfig:
    return UserConfig(
        stocks=list(cfg.stocks),
        news_limit=cfg.news_limit,
        alert_pct=cfg.alert_pct,
        keywords=dict(cfg.keywords),
    )


# --- Storage (Local JSON + Optional Upstash Redis) ---
def _redis_ready() -> bool:
    return bool(UPSTASH_URL and UPSTASH_TOKEN)


def load_user_config(user_id: int) -> UserConfig:
    cache_key = (STATE_FILE, user_id)
    if cache_key in CONFIG_CACHE:
        return _clone_cfg(CONFIG_CACHE[cache_key])

    raw: dict | None = None
    if _redis_ready():
        try:
            r = httpx.get(
                f"{UPSTASH_URL}/get/cfg:{user_id}",
                headers={"Authorization": f"Bearer {UPSTASH_TOKEN}"},
                timeout=3.0,
            )
            res = r.json().get("result")
            if res:
                raw = json.loads(res)
        except Exception:
            raw = None

    if raw is None and os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                all_cfg = json.load(f)
                raw = all_cfg.get(str(user_id))
        except Exception:
            raw = None

    if not isinstance(raw, dict):
        cfg = UserConfig()
        CONFIG_CACHE[cache_key] = _clone_cfg(cfg)
        return cfg

    raw_stocks = raw.get("stocks")
    stocks = (
        list(dict.fromkeys(str(s).upper().strip() for s in raw_stocks if str(s).strip()))
        if isinstance(raw_stocks, list)
        else list(DEFAULT_STOCKS)
    )
    cfg = UserConfig(
        stocks=stocks,
        news_limit=max(1, min(6, int(raw.get("news_limit", 4)))),
        alert_pct=max(0.1, min(50.0, float(raw.get("alert_pct", 2.0)))),
        keywords={str(k).upper(): str(v).strip() for k, v in (raw.get("keywords") or {}).items() if str(v).strip()},
    )
    CONFIG_CACHE[cache_key] = _clone_cfg(cfg)
    return cfg


def save_user_config(user_id: int, cfg: UserConfig) -> None:
    CONFIG_CACHE[(STATE_FILE, user_id)] = _clone_cfg(cfg)
    payload = {
        "stocks": cfg.stocks,
        "news_limit": cfg.news_limit,
        "alert_pct": cfg.alert_pct,
        "keywords": cfg.keywords,
    }
    all_cfg: dict = {}
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                all_cfg = json.load(f)
        except Exception:
            all_cfg = {}
    all_cfg[str(user_id)] = payload
    try:
        with open(STATE_FILE, "w", encoding="utf-8") as f:
            json.dump(all_cfg, f, indent=2)
    except Exception:
        pass

    if _redis_ready():
        def _sync_redis() -> None:
            try:
                httpx.post(
                    f"{UPSTASH_URL}/set/cfg:{user_id}",
                    headers={"Authorization": f"Bearer {UPSTASH_TOKEN}"},
                    content=json.dumps(payload),
                    timeout=5.0,
                )
            except Exception:
                pass

        threading.Thread(target=_sync_redis, daemon=True).start()


# --- Stock Price & News Service ---
def normalize_ticker(raw: str, exchange: str) -> str:
    clean = raw.strip().upper().replace(" ", "")
    if clean.endswith(".NS") or clean.endswith(".BO"):
        return clean
    return f"{clean}{'.BO' if exchange.upper() == 'BSE' else '.NS'}"


def _is_valid_num(val: object) -> bool:
    return isinstance(val, (int, float)) and math.isfinite(val) and val > 0


def _pick_company_name(symbol: str, info: dict) -> str:
    base = symbol.split(".")[0]
    long_name = str(info.get("longName") or "").strip()
    if long_name:
        return long_name
    short_name = str(info.get("shortName") or "").strip()
    if short_name and f"{symbol}," not in short_name and ",0P" not in short_name:
        return short_name
    return base


def _fetch_quote_sync(symbol: str) -> tuple[str, float, float, float, float, float, float]:
    t = yf.Ticker(symbol)
    price = 0.0
    prev = 0.0
    day_high = 0.0
    day_low = 0.0
    day_open = 0.0

    # Prefer 5d close history so REITs/ETFs with stale fast_info quote metadata still get accurate prices.
    try:
        hist = t.history(period="5d")
        if not hist.empty and "Close" in hist:
            valid = hist.dropna(subset=["Close"])
            closes = [float(c) for c in valid["Close"].tolist() if _is_valid_num(float(c))]
            if closes:
                price = closes[-1]
                prev = closes[-2] if len(closes) > 1 else price
                last_row = valid.iloc[-1]
                if _is_valid_num(float(last_row.get("High", 0.0))):
                    day_high = float(last_row["High"])
                if _is_valid_num(float(last_row.get("Low", 0.0))):
                    day_low = float(last_row["Low"])
                if _is_valid_num(float(last_row.get("Open", 0.0))):
                    day_open = float(last_row["Open"])
    except Exception as exc:
        logger.debug("history() failed for %s: %s", symbol, exc)

    if price == 0.0:
        try:
            fast = getattr(t, "fast_info", None)
            if fast is not None:
                lp = getattr(fast, "last_price", None)
                pc = getattr(fast, "previous_close", None)
                if _is_valid_num(lp):
                    price = float(lp)
                if _is_valid_num(pc):
                    prev = float(pc)
        except Exception as exc:
            logger.debug("fast_info failed for %s: %s", symbol, exc)

    pct = ((price - prev) / prev * 100.0) if (price > 0 and prev > 0) else 0.0
    name = NAME_CACHE.get(symbol) or symbol.split(".")[0]
    if price > 0 and symbol not in NAME_CACHE:
        try:
            name = _pick_company_name(symbol, t.info or {})
            NAME_CACHE[symbol] = name
        except Exception as exc:
            logger.debug("info lookup failed for %s: %s", symbol, exc)
    return (
        name,
        round(price, 2),
        round(pct, 2),
        round(prev, 2),
        round(day_high, 2),
        round(day_low, 2),
        round(day_open, 2),
    )


async def _fetch_quote_http(symbol: str) -> tuple[str, float, float, float, float, float, float] | None:
    """Fast async Yahoo Finance v8 chart lookup; returns None to trigger yfinance fallback."""
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{urllib.parse.quote(symbol)}?range=5d&interval=1d"
    try:
        resp = await _get_http_client().get(url)
        if resp.status_code == 404:
            return symbol.split(".")[0], 0.0, 0.0, 0.0, 0.0, 0.0, 0.0
        if resp.status_code != 200:
            return None
        result = (resp.json().get("chart") or {}).get("result")
        if not result:
            return symbol.split(".")[0], 0.0, 0.0, 0.0, 0.0, 0.0, 0.0

        node = result[0]
        meta = node.get("meta") or {}
        quote = ((node.get("indicators") or {}).get("quote") or [{}])[0]
        closes_raw = quote.get("close") or []
        valid_idx = [i for i, c in enumerate(closes_raw) if _is_valid_num(c)]
        if not valid_idx:
            return None

        i_last = valid_idx[-1]
        price = float(closes_raw[i_last])
        prev = float(closes_raw[valid_idx[-2]]) if len(valid_idx) > 1 else price
        opens = quote.get("open") or []
        highs = quote.get("high") or []
        lows = quote.get("low") or []
        day_open = float(opens[i_last]) if i_last < len(opens) and _is_valid_num(opens[i_last]) else 0.0
        day_high = float(highs[i_last]) if i_last < len(highs) and _is_valid_num(highs[i_last]) else 0.0
        day_low = float(lows[i_last]) if i_last < len(lows) and _is_valid_num(lows[i_last]) else 0.0
        pct = ((price - prev) / prev * 100.0) if (price > 0 and prev > 0) else 0.0
        name = NAME_CACHE.get(symbol) or _pick_company_name(symbol, meta)
        NAME_CACHE[symbol] = name
        return (
            name,
            round(price, 2),
            round(pct, 2),
            round(prev, 2),
            round(day_high, 2),
            round(day_low, 2),
            round(day_open, 2),
        )
    except Exception as exc:
        logger.debug("chart HTTP lookup failed for %s: %s", symbol, exc)
        return None


async def _fetch_quote(symbol: str) -> tuple[str, float, float, float, float, float, float]:
    res = await _fetch_quote_http(symbol)
    if res is not None:
        return res
    return await asyncio.to_thread(_fetch_quote_sync, symbol)


def _fetch_price_sync(symbol: str) -> tuple[str, float, float]:
    name, price, pct, _, _, _, _ = _fetch_quote_sync(symbol)
    return name, price, pct


def _parse_pub_date(raw_date: str | None) -> tuple[str, float]:
    if not raw_date:
        return "", 0.0
    try:
        dt = parsedate_to_datetime(raw_date.strip())
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.strftime("%d %b"), dt.timestamp()
    except Exception:
        return "", 0.0


async def _fetch_bing_news_rss(query_text: str) -> list[NewsItem]:
    out: list[NewsItem] = []
    seen_urls: set[str] = set()
    now_ts = time.time()
    for suffix in ("India stock", "stock news"):
        encoded = urllib.parse.quote(f"{query_text} {suffix}")
        url = f"https://www.bing.com/news/search?q={encoded}&format=rss&mkt=en-IN"
        try:
            resp = await _get_http_client().get(url, timeout=5.0)
            resp.raise_for_status()
            root = ET.fromstring(resp.text)
            for item in root.findall("./channel/item")[:15]:
                raw_title = html.unescape(item.findtext("title") or "Untitled").strip()
                raw_link = (item.findtext("link") or "").strip()
                q_params = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(raw_link).query))
                direct_url = q_params.get("url") or raw_link
                if not direct_url.startswith("http") or direct_url in seen_urls:
                    continue
                if not _is_english_url(direct_url) or not _is_english_text(raw_title):
                    continue
                source = ""
                for child in item:
                    if child.tag.endswith("Source") and child.text:
                        source = child.text.strip()
                        break
                if not source:
                    source = urllib.parse.urlsplit(direct_url).netloc.removeprefix("www.") or "News"
                desc = _clean_sentence(html.unescape(item.findtext("description") or ""))
                if desc and not _is_english_text(desc):
                    continue
                published, published_ts = _parse_pub_date(item.findtext("pubDate"))
                if published_ts and (now_ts - published_ts) > 30 * 86400:
                    continue
                seen_urls.add(direct_url)
                out.append(
                    NewsItem(
                        title=raw_title[:160],
                        link=direct_url,
                        source=source,
                        published=published,
                        published_ts=published_ts,
                        resolved_url=direct_url,
                        rss_summary=desc,
                    )
                )
            if len(out) >= 5:
                break
        except Exception as exc:
            logger.debug("Bing RSS fetch failed for %r: %s", query_text, exc)
    return out


async def _fetch_google_news_rss(query_text: str) -> list[NewsItem]:
    items: list[NewsItem] = []
    for query in (f"{query_text} India stock when:7d", f"{query_text} India stock"):
        encoded = urllib.parse.quote(query)
        url = f"https://news.google.com/rss/search?q={encoded}&hl=en-IN&gl=IN&ceid=IN:en"
        try:
            resp = await _get_http_client().get(url, timeout=5.0)
            resp.raise_for_status()
            root = ET.fromstring(resp.text)
            for item in root.findall("./channel/item")[:15]:
                raw_title = html.unescape(item.findtext("title") or "Untitled")
                link = (item.findtext("link") or "").strip()
                src_el = item.find("source")
                source = src_el.text.strip() if src_el is not None and src_el.text else "News"
                if f" - {source}" in raw_title:
                    raw_title = raw_title.rsplit(f" - {source}", 1)[0]
                if not _is_english_text(raw_title) or not _is_english_url(link):
                    continue
                published, published_ts = _parse_pub_date(item.findtext("pubDate"))
                if link.startswith("http"):
                    items.append(
                        NewsItem(
                            title=raw_title[:160],
                            link=link,
                            source=source,
                            published=published,
                            published_ts=published_ts,
                        )
                    )
            if items:
                break
        except Exception as exc:
            logger.warning("Google RSS fetch failed for %r: %s", query, exc)
    return items


async def _fetch_news_rss(query_text: str, limit: int, bing_query: str | None = None) -> list[NewsItem]:
    bing_items, google_items = await asyncio.gather(
        _fetch_bing_news_rss(bing_query or query_text),
        _fetch_google_news_rss(query_text),
    )
    bing_items.sort(key=lambda x: x.published_ts, reverse=True)
    google_items.sort(key=lambda x: x.published_ts, reverse=True)

    # Prefer direct-URL Bing items first (works on cloud/Render IPs without Google 429), then Google items.
    merged: list[NewsItem] = []
    seen_titles: set[str] = set()
    for item in bing_items + google_items:
        key = re.sub(r"\W+", "", item.title.lower())[:45]
        if key and key not in seen_titles:
            seen_titles.add(key)
            merged.append(item)
    return merged[:limit]


def _stock_terms(symbol: str, name: str, custom_kw: str = "") -> list[str]:
    base = symbol.split(".")[0].lower()
    terms = {base}
    for word in re.findall(r"[a-z0-9]{3,}", f"{name} {custom_kw}".lower()):
        if word not in _STOP_NAME_WORDS:
            terms.add(word)
    return sorted(terms, key=len, reverse=True)


def _is_stock_relevant(title: str, terms: list[str], symbol: str) -> bool:
    low = title.lower()
    if symbol.startswith("EMBASSY") and ("ambassador" in low or "embassy calls" in low):
        return False
    return any(re.search(rf"\b{re.escape(term)}\b", low) for term in terms)


def _analyze_news_and_move(
    symbol: str,
    name: str,
    price: float,
    change_pct: float,
    prev_close: float,
    day_high: float,
    day_low: float,
    news_pool: list[NewsItem],
    news_limit: int,
    custom_kw: str = "",
) -> tuple[list[NewsItem], list[NewsItem], str]:
    now_ts = time.time()
    terms = _stock_terms(symbol, name, custom_kw)
    emergency_news: list[NewsItem] = []

    for item in news_pool:
        is_recent = item.published_ts > 0 and (now_ts - item.published_ts) <= 72 * 3600
        if (
            is_recent
            and not _SEO_NOISE_RE.search(item.title)
            and _is_stock_relevant(item.title, terms, symbol)
            and _EMERGENCY_RE.search(item.title)
        ):
            item.is_emergency = True
            emergency_news.append(item)

    if price <= 0:
        state_txt = "Price unavailable today"
    elif abs(change_pct) < 0.25:
        if prev_close > 0 and abs(price - prev_close) < 0.01:
            state_txt = f"Same as prev close (₹{prev_close:,.2f}, 0.00%)"
        else:
            state_txt = f"Flat / nearly same ({change_pct:+.2f}% vs prev ₹{prev_close:,.2f})"
    else:
        direction = "Up" if change_pct > 0 else "Down"
        edge = "high" if change_pct > 0 else "low"
        if day_high > day_low > 0:
            pos = (price - day_low) / (day_high - day_low)
            near = (pos >= 0.8) if change_pct > 0 else (pos <= 0.2)
            ref = day_high if change_pct > 0 else day_low
            pos_note = f"near day {edge} ₹{ref:,.2f}" if near else f"day {edge} ₹{ref:,.2f}"
            state_txt = f"{direction} {change_pct:+.2f}% ({pos_note})"
        else:
            state_txt = f"{direction} {change_pct:+.2f}%"

    best_item: NewsItem | None = None
    best_score = -1
    dir_re = _UP_REASON_RE if change_pct >= 0.25 else (_DOWN_REASON_RE if change_pct <= -0.25 else None)
    for item in news_pool:
        if _SEO_NOISE_RE.search(item.title):
            continue
        score = 0
        if _is_stock_relevant(item.title, terms, symbol):
            score += 4
        if dir_re and dir_re.search(item.title):
            score += 3
        if _CATALYST_RE.search(item.title):
            score += 2
        if item.published_ts > 0 and (now_ts - item.published_ts) <= 48 * 3600:
            score += 2
        elif item.published_ts > 0 and (now_ts - item.published_ts) <= 7 * 86400:
            score += 1
        if score > best_score:
            best_score = score
            best_item = item

    if price <= 0:
        move_reason = state_txt
    elif abs(change_pct) < 0.25:
        if best_item and best_score >= 4:
            move_reason = f"{state_txt} — No major swing; latest: {best_item.title} ({best_item.source})"
        else:
            move_reason = f"{state_txt} — Routine range-bound trading; no major catalyst."
    elif best_item and best_score >= 6:
        move_reason = f"{state_txt} — Driver: {best_item.title} ({best_item.source})"
    elif best_item and best_score >= 4:
        move_reason = f"{state_txt} — Recent news: {best_item.title} ({best_item.source})"
    else:
        move_reason = f"{state_txt} — No specific stock catalyst in recent RSS (broad market/routine move)."

    # Keep emergency items first, then stock-relevant non-SEO items (preferring full-HTML publishers over JS/403 sites).
    _LOW_EXTRACT_HOSTS = ("msn.com", "simplywall.st", "tipranks.com", "zeebiz.com")

    def _is_rich_host(it: NewsItem) -> bool:
        u = (it.resolved_url or it.link).lower()
        return not any(h in u for h in _LOW_EXTRACT_HOSTS)

    ranked: list[NewsItem] = list(emergency_news)
    for prefer_rich in (True, False):
        for item in news_pool:
            if item not in ranked and not _SEO_NOISE_RE.search(item.title) and _is_stock_relevant(item.title, terms, symbol):
                if not prefer_rich or _is_rich_host(item):
                    ranked.append(item)
    for item in news_pool:
        if item not in ranked and not _SEO_NOISE_RE.search(item.title):
            ranked.append(item)
    for item in news_pool:
        if item not in ranked:
            ranked.append(item)
    return ranked[:news_limit], ranked[news_limit:], emergency_news, move_reason


async def validate_ticker(symbol: str) -> bool:
    if not TICKER_RE.fullmatch(symbol):
        return False
    try:
        _, price, *_ = await _fetch_quote(symbol)
        return price > 0
    except Exception:
        return False


_ARTICLE_BOILERPLATE_RE = re.compile(
    r"(illustrative purposes|ai image|representative|cookie|subscribe|sign ?up|sign ?in|log ?in|"
    r"privacy policy|terms,? conditions|all rights reserved|copyright|also read|disclaimer|"
    r"follow us|download app|click here|bullion rates|explore the|read more|"
    r"registration no|registration number|sebi research analyst|depository participant|"
    r"views, analyses, and summaries|create your custom screeners|track .+ share price on)",
    re.IGNORECASE,
)


_SENT_SPLIT_RE = re.compile(
    r"(?<!\bRs\.)(?<!\bMr\.)(?<!\bMs\.)(?<!\bDr\.)(?<!\bNo\.)(?<!\bCo\.)(?<!\bvs\.)(?<!\bSt\.)"
    r"(?<!\bMrs\.)(?<!\bLtd\.)(?<!\bInc\.)(?<=[.!?])\s+(?=[A-Z₹\"0-9])"
)


def _clean_sentence(text: str) -> str:
    text = html.unescape(text).replace("\u200b", "").replace("\xa0", " ")
    text = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", text)
    text = re.sub(r"\*{1,3}|_{1,2}|`+", "", text)
    text = re.sub(r"(?m)^#+\s*", "", text)
    text = re.sub(r"^(?:[A-Z]{2,}(?:\s+[A-Z]{2,})?\s*:\s*)", "", text)
    return re.sub(r"\s+", " ", text).strip(" -•*")


def _expand_to_4_lines(sents: list[str]) -> list[str]:
    if len(sents) >= 4:
        return sents
    expanded: list[str] = []
    for s in sents:
        if len(expanded) + (len(sents) - sents.index(s)) < 4 and len(s) > 90:
            parts = [p.strip(" ,;") for p in re.split(r";\s+|,\s+(?:and|while|which|as)\s+", s) if len(p.strip()) >= 25]
            if len(parts) > 1:
                expanded.extend(parts)
                continue
        expanded.append(s)
    return expanded


def _format_display_url(url: str) -> str:
    try:
        parsed = urllib.parse.urlsplit(url)
        host = parsed.netloc.removeprefix("www.")
        return host or url
    except Exception:
        return url


def _clean_article_url(url: str) -> str:
    try:
        parsed = urllib.parse.urlsplit(url)
        if not parsed.query:
            return url
        kept = [(k, v) for k, v in urllib.parse.parse_qsl(parsed.query, keep_blank_values=True) if not k.lower().startswith("utm_")]
        return urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, parsed.path, urllib.parse.urlencode(kept), parsed.fragment))
    except Exception:
        return url


def _extract_4_points(html_text: str, title: str, source: str = "") -> list[str]:
    soup = BeautifulSoup(html_text, "lxml")
    ld_body = ""
    for sc in soup.find_all("script", type="application/ld+json"):
        try:
            data = json.loads(sc.string or "")
            items = data if isinstance(data, list) else [data]
            for obj in items:
                if isinstance(obj, dict) and obj.get("articleBody"):
                    ld_body = str(obj["articleBody"])
                    break
            if ld_body:
                break
        except Exception:
            pass

    md = soup.find("meta", attrs={"name": "description"}) or soup.find("meta", attrs={"property": "og:description"})
    meta_desc = md.get("content", "").strip() if md and md.get("content") else ""

    for tag in soup(["script", "style", "nav", "header", "footer", "aside", "noscript", "figcaption", "form"]):
        tag.decompose()
    art = (
        soup.find("article")
        or soup.select_one(
            "[class*=article-content], [class*=artText], [class*=story-content], [class*=article_body], [class*=post-content]"
        )
        or soup.find("main")
        or soup.body
    )
    chunks: list[str] = []
    if ld_body:
        chunks.append(ld_body)
    if art:
        p_texts = [p.get_text(" ", strip=True) for p in art.find_all("p")]
        if len(p_texts) >= 2:
            chunks.extend(p_texts)
        else:
            chunks.append(art.get_text(" ", strip=True))
    if meta_desc:
        chunks.append(meta_desc)

    title_key = re.sub(r"\W+", "", title.lower())[:45]
    sents: list[str] = []
    seen: set[str] = set()
    for ch in chunks:
        for raw_s in _SENT_SPLIT_RE.split(ch):
            s = _clean_sentence(raw_s)
            if not (35 <= len(s) <= 450) or s.endswith("?") or s.endswith("..."):
                continue
            if not _is_english_text(s) or _ARTICLE_BOILERPLATE_RE.search(s):
                continue
            key = re.sub(r"\W+", "", s.lower())[:45]
            if not key or key in seen or key == title_key:
                continue
            seen.add(key)
            sents.append(s)

    if not sents and meta_desc:
        cleaned_meta = _clean_sentence(meta_desc)
        if cleaned_meta:
            sents = [cleaned_meta]

    sents = _expand_to_4_lines(sents)
    if len(sents) <= 4:
        return sents

    # Pick 1 high-signal sentence from each quarter (4 lines), plus a 5th key numeric/catalyst point if available.
    n = len(sents)
    picked: list[str] = []
    for q in range(4):
        lo = (q * n) // 4
        hi = max(lo + 1, ((q + 1) * n) // 4)
        cand = max(
            sents[lo:hi],
            key=lambda x: (2.0 if re.search(r"[₹%0-9]", x) else 0.0) + (1.5 if len(x) <= 200 else 0.0) - len(x) / 500.0,
        )
        picked.append(cand)
    extra = [s for s in sents if s not in picked and re.search(r"[₹%0-9]", s) and len(s) <= 200]
    if extra:
        picked.append(extra[0])
    return picked[:5]


_GN_SEM = asyncio.Semaphore(1)


async def _decode_google_news_url(gn_url: str) -> str:
    if "news.google.com/" not in gn_url:
        return gn_url
    if gn_url in DECODE_CACHE:
        return DECODE_CACHE[gn_url]
    client = _get_http_client()
    try:
        async with _GN_SEM:
            if gn_url in DECODE_CACHE:
                return DECODE_CACHE[gn_url]
            for attempt in range(2):
                resp = await client.get(gn_url, timeout=4.5)
                if resp.status_code == 429 and attempt == 0:
                    await asyncio.sleep(0.5)
                    continue
                break
            if resp.status_code != 200 or "google.com/sorry" in str(resp.url):
                return gn_url
            if "news.google.com/" not in str(resp.url):
                DECODE_CACHE[gn_url] = str(resp.url)
                return DECODE_CACHE[gn_url]
            soup = BeautifulSoup(resp.text, "lxml")
            wiz = soup.select_one("c-wiz[data-p]")
            if not wiz or not wiz.get("data-p"):
                return gn_url
            obj = json.loads(str(wiz["data-p"]).replace("%.@.", '["garturlreq",'))
            payload = {"f.req": json.dumps([[["Fbv4je", json.dumps(obj[:-6] + obj[-2:]), "null", "generic"]]])}
            dec = await client.post("https://news.google.com/_/DotsSplashUi/data/batchexecute", data=payload, timeout=4.5)
            if dec.status_code != 200 or "google.com/sorry" in str(dec.url):
                return gn_url
            for line in dec.text.splitlines():
                if "garturlres" in line:
                    inner = json.loads(json.loads(line)[0][2])
                    if len(inner) > 1 and str(inner[1]).startswith("http"):
                        DECODE_CACHE[gn_url] = str(inner[1])
                        return DECODE_CACHE[gn_url]
    except Exception as exc:
        logger.debug("GN decode failed for %s: %s", gn_url, exc)
    return gn_url


async def _enrich_article(item: NewsItem) -> None:
    if len(item.summary_points) > 1:
        return
    cached = ARTICLE_CACHE.get(item.link)
    if cached:
        item.resolved_url, item.summary_points = cached[0], list(cached[1])
        return

    resolved = item.resolved_url or await _decode_google_news_url(item.link)
    points: list[str] = []
    fetched_ok = False
    if resolved and "news.google.com/" not in resolved:
        try:
            resp = await _get_http_client().get(
                resolved,
                headers={
                    "User-Agent": (
                        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                        "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
                    )
                },
                timeout=5.0,
            )
            if resp.status_code == 200 and resp.text:
                fetched_ok = True
                points = _extract_4_points(resp.text, item.title, item.source)
        except Exception as exc:
            logger.debug("Article fetch failed for %s: %s", resolved, exc)

    if not points:
        fallback_src = [_clean_sentence(item.rss_summary)] if item.rss_summary else [_clean_sentence(item.title)]
        points = _expand_to_4_lines([p for p in fallback_src if p]) or [_clean_sentence(item.title)]
    item.resolved_url = resolved or item.link
    item.summary_points = points[:5]
    if fetched_ok and "news.google.com/" not in item.resolved_url:
        ARTICLE_CACHE[item.link] = (item.resolved_url, list(item.summary_points))


async def ensure_article_summaries(snap: StockSnapshot) -> None:
    if not snap.news:
        return
    await asyncio.gather(*(_enrich_article(item) for item in snap.news), return_exceptions=True)

    # Promote working backup articles if any primary article failed extraction (< 4 points).
    weak_idx = [i for i, it in enumerate(snap.news) if len(it.summary_points) < 4]
    if weak_idx and snap.backup_news:
        candidates = snap.backup_news[: max(4, len(weak_idx) * 2)]
        await asyncio.gather(*(_enrich_article(item) for item in candidates), return_exceptions=True)
        strong = [it for it in candidates if len(it.summary_points) >= 4]
        for idx in weak_idx:
            if not strong:
                break
            snap.news[idx] = strong.pop(0)


async def fetch_snapshot(symbol: str, cfg: UserConfig) -> StockSnapshot:
    exchange = "BSE" if symbol.endswith(".BO") else "NSE"
    base = symbol.split(".")[0]
    custom_kw = cfg.keywords.get(symbol, "")
    query_str = custom_kw or base
    cached_name = NAME_CACHE.get(symbol, "")
    bing_q = custom_kw or (re.sub(r"\b(The|Limited|Ltd\.?)\b", "", cached_name, flags=re.I).strip() if cached_name else base)
    quote_res, news_pool = await asyncio.gather(
        _fetch_quote(symbol),
        _fetch_news_rss(query_str, max(cfg.news_limit, 15), bing_query=bing_q),
    )
    name, price, pct, prev_close, day_high, day_low, day_open = quote_res
    news, backup_news, emergency_news, move_reason = _analyze_news_and_move(
        symbol=symbol,
        name=name,
        price=price,
        change_pct=pct,
        prev_close=prev_close,
        day_high=day_high,
        day_low=day_low,
        news_pool=news_pool,
        news_limit=cfg.news_limit,
        custom_kw=custom_kw,
    )
    return StockSnapshot(
        symbol=symbol,
        name=name,
        exchange=exchange,
        price=price,
        change_pct=pct,
        news=news,
        prev_close=prev_close,
        day_high=day_high,
        day_low=day_low,
        day_open=day_open,
        move_reason=move_reason,
        emergency_news=emergency_news,
        backup_news=backup_news,
    )


async def refresh_snapshots(user_id: int, cfg: UserConfig, force: bool = False) -> list[StockSnapshot]:
    cache = SNAPSHOT_CACHE.setdefault(user_id, {})
    if not cfg.stocks:
        cache.clear()
        return []
    if force or any(s not in cache for s in cfg.stocks):
        results = await asyncio.gather(
            *(fetch_snapshot(s, cfg) for s in cfg.stocks),
            return_exceptions=True,
        )
        new_cache: dict[str, StockSnapshot] = {}
        for sym, res in zip(cfg.stocks, results):
            if isinstance(res, Exception):
                logger.warning("Snapshot fetch failed for %s: %s", sym, res)
                if sym in cache:
                    new_cache[sym] = cache[sym]
                else:
                    exch = "BSE" if sym.endswith(".BO") else "NSE"
                    new_cache[sym] = StockSnapshot(symbol=sym, name=sym.split(".")[0], exchange=exch, price=0.0, change_pct=0.0, news=[])
            else:
                new_cache[sym] = res
        cache.clear()
        cache.update(new_cache)
    return [cache[s] for s in cfg.stocks if s in cache]


# --- Placeholder Custom Functions (Fill Later) ---
ProgressFn = Callable[[str], Awaitable[None]]


async def fun1(args: list[str], send: ProgressFn) -> str:
    await send(f"fun1 started ({args or ['default']})")
    await asyncio.sleep(2)
    return "fun1 finished."


async def fun2(args: list[str], send: ProgressFn) -> str:
    await send("fun2 running...")
    await asyncio.sleep(2)
    return "fun2 finished."


async def fun3(args: list[str], send: ProgressFn) -> str:
    await send("fun3 running...")
    await asyncio.sleep(2)
    return "fun3 finished."


CUSTOM_FUNCS: dict[str, Callable[[list[str], ProgressFn], Awaitable[str]]] = {
    "fun1": fun1,
    "fun2": fun2,
    "fun3": fun3,
}


# --- UI Builders ---
def _fmt_pct(pct: float) -> str:
    return f"{pct:+.2f}%"


def _fmt_news_line(idx: int, item: NewsItem, max_title: int = 120) -> str:
    meta = f"{item.source} · {item.published}" if item.published else item.source
    safe_url = html.escape(_clean_article_url(item.link), quote=True)
    prefix = "🚨 " if item.is_emergency else ""
    title = item.title if len(item.title) <= max_title else item.title[: max_title - 1].rsplit(" ", 1)[0] + "…"
    return f'  {idx}. {prefix}<a href="{safe_url}">{html.escape(title)}</a> <i>({html.escape(meta)})</i>'


def _market_status_line(now_ist: datetime | None = None) -> str:
    now = now_ist or datetime.now(ZoneInfo("Asia/Kolkata"))
    if now.weekday() >= 5:
        return f"\n🔴 <b>Market Status: <u>HOLIDAY / CLOSED</u></b> <i>(Weekend · {now.strftime('%a, %d %b %I:%M %p IST')})</i>"
    hhmm = now.hour * 100 + now.minute
    if 915 <= hhmm <= 1530:
        return f"\n🟢 <b>Market Status: <u>ACTIVE</u></b> <i>(NSE/BSE Live · {now.strftime('%I:%M %p IST')})</i>"
    note = "Opens at 09:15 IST" if hhmm < 915 else "Closed at 15:30 IST"
    return f"\n🔴 <b>Market Status: <u>CLOSED</u></b> <i>({note} · {now.strftime('%I:%M %p IST')})</i>"


def _render_stock_card(s: StockSnapshot, news_per_stock: int, compact: bool = False) -> str:
    card: list[str] = []
    if not compact:
        card.append("━━━━━━━━━━━━━━━━━━")
    card.append(f"📌 <b>{html.escape(s.name)}</b> (<code>{html.escape(s.symbol)}</code> · {s.exchange})")
    if s.price > 0:
        prev_txt = f" | Prev: ₹{s.prev_close:,.2f}" if s.prev_close > 0 else ""
        range_txt = ""
        if compact and s.day_low > 0 and s.day_high > 0:
            range_txt = f" | ₹{s.day_low:,.2f}–₹{s.day_high:,.2f}"
        card.append(f"💰 <b>₹{s.price:,.2f}</b> ({_fmt_pct(s.change_pct)}{prev_txt}{range_txt})")
        if not compact and s.day_low > 0 and s.day_high > 0:
            open_txt = f" | Open: ₹{s.day_open:,.2f}" if s.day_open > 0 else ""
            card.append(f"📊 Range: ₹{s.day_low:,.2f} – ₹{s.day_high:,.2f}{open_txt}")
    else:
        card.append("💰 Price: ⚠️ Unavailable")

    if s.move_reason:
        reason = s.move_reason
        if compact and len(reason) > 125:
            reason = reason[:124].rsplit(" ", 1)[0] + "…"
        card.append(f"🧭 <b>Today:</b> {html.escape(reason)}")

    if s.news and news_per_stock > 0:
        if not compact:
            card.append("🗞 <b>News:</b>")
        for idx, item in enumerate(s.news[:news_per_stock], start=1):
            card.append(_fmt_news_line(idx, item, max_title=95 if compact else 140))
    elif s.emergency_news:
        for item in s.emergency_news[:1]:
            meta = f"{item.source} · {item.published}" if item.published else item.source
            safe_url = html.escape(_clean_article_url(item.link), quote=True)
            card.append(f'🚨 <b>Emergency:</b> <a href="{safe_url}">{html.escape(item.title)}</a> <i>({html.escape(meta)})</i>')
    elif news_per_stock > 0 and not compact:
        card.append("🗞 <i>No recent news found.</i>")
    return "\n".join(card)


def _render_large_summary(snaps: list[StockSnapshot], cfg: UserConfig, news_per_stock: int, compact: bool = False) -> str:
    alerts = [s for s in snaps if abs(s.change_pct) >= cfg.alert_pct]
    emergencies = [(s.symbol, item) for s in snaps for item in s.emergency_news]
    lines = [
        "📊 <b>Invested Stocks — Detailed Summary</b>",
        f"Tracked: <b>{len(snaps)}</b> | News/stock: <b>{cfg.news_limit}</b> | Alert: <b>±{cfg.alert_pct}%</b>",
    ]
    if emergencies:
        lines.append("\n🚨 <b>Emergency News:</b>")
        for sym, item in emergencies:
            meta = f"{item.source} · {item.published}" if item.published else item.source
            safe_url = html.escape(_clean_article_url(item.link), quote=True)
            lines.append(f'• <b>{html.escape(sym)}</b>: <a href="{safe_url}">{html.escape(item.title)}</a> <i>({html.escape(meta)})</i>')
    if alerts:
        lines.append("⚡ Big movers: " + ", ".join(f"<b>{s.symbol.split('.')[0]}</b> ({s.change_pct:+.2f}%)" for s in alerts))

    for s in snaps:
        lines.append("")
        lines.append(_render_stock_card(s, news_per_stock, compact=compact))

    lines.append(_market_status_line())
    return "\n".join(lines)


async def summary_pages(user_id: int, force: bool = False) -> list[tuple[str, InlineKeyboardMarkup | None]]:
    cfg = load_user_config(user_id)
    snaps = await refresh_snapshots(user_id, cfg, force=force)
    if not snaps:
        kb = InlineKeyboardMarkup([[InlineKeyboardButton("⚙️ Settings", callback_data="cfg:home")]])
        return [("📊 <b>Portfolio Summary</b>\n\nNo stocks added yet. Open <b>Settings</b> to add NSE/BSE stocks.", kb)]

    stock_btns = [
        InlineKeyboardButton(
            f"{s.symbol.split('.')[0]} ({s.change_pct:+.1f}%)" if s.price > 0 else f"{s.symbol.split('.')[0]} (N/A)",
            callback_data=f"stk:{s.symbol}",
        )
        for s in snaps
    ]
    rows = [stock_btns[i : i + 2] for i in range(0, len(stock_btns), 2)]
    rows.append([
        InlineKeyboardButton("🔄 Refresh", callback_data="menu:refresh"),
        InlineKeyboardButton("⚙️ Settings", callback_data="cfg:home"),
    ])
    kb = InlineKeyboardMarkup(rows)

    # First try fitting everything cleanly in 1 message (full layout, then compact layout).
    attempts: list[tuple[int, bool]] = [(lim, False) for lim in range(cfg.news_limit, 0, -1)]
    attempts.append((0, False))
    attempts.extend((lim, True) for lim in (min(cfg.news_limit, 2), 1, 0))
    for limit, compact in attempts:
        candidate = _render_large_summary(snaps, cfg, limit, compact=compact)
        if len(candidate) <= 4000:
            return [(candidate, kb)]

    # If portfolio is very large, split cleanly at stock card boundaries (never chop HTML tags mid-card).
    alerts = [s for s in snaps if abs(s.change_pct) >= cfg.alert_pct]
    header_lines = [
        "📊 <b>Invested Stocks — Detailed Summary</b>",
        f"Tracked: <b>{len(snaps)}</b> | News/stock: <b>{cfg.news_limit}</b> | Alert: <b>±{cfg.alert_pct}%</b>",
    ]
    if alerts:
        header_lines.append("⚡ Big movers: " + ", ".join(f"<b>{s.symbol.split('.')[0]}</b> ({s.change_pct:+.2f}%)" for s in alerts))
    header = "\n".join(header_lines)
    footer = _market_status_line()
    cards = [_render_stock_card(s, 1 if len(snaps) <= 10 else 0, compact=True) for s in snaps]

    pages: list[str] = []
    cur = header
    for card in cards:
        nxt = f"{cur}\n\n{card}" if cur else card
        if len(nxt) <= 3900:
            cur = nxt
        else:
            if cur:
                pages.append(cur)
            cur = card
    if cur:
        pages.append(cur)
    pages[-1] = f"{pages[-1]}\n{footer}"
    return [(txt, kb if i == len(pages) - 1 else None) for i, txt in enumerate(pages)]


async def summary_ui(user_id: int, force: bool = False) -> tuple[str, InlineKeyboardMarkup]:
    pages = await summary_pages(user_id, force=force)
    txt, kb = pages[0]
    if kb is None:
        kb = pages[-1][1]
    return txt, kb


def _format_article_block(idx: int, item: NewsItem, pts_limit: int = 4) -> str:
    meta = f"{item.source} · {item.published}" if item.published else item.source
    prefix = "🚨 " if item.is_emergency else ""
    url = _clean_article_url(item.resolved_url or item.link)
    safe_url = html.escape(url, quote=True)
    display_host = _format_display_url(url)
    lines = [f"<b>{idx}. {prefix}{html.escape(item.title)}</b> <i>({html.escape(meta)})</i>"]
    pts = (item.summary_points or [item.title])[:pts_limit]
    for pt in pts:
        lines.append(f"  • {html.escape(pt)}")
    lines.append(f'  🔗 <a href="{safe_url}">{html.escape(display_host)}</a>')
    return "\n".join(lines)


def stock_detail_ui(user_id: int, symbol: str) -> tuple[str, InlineKeyboardMarkup]:
    snap = SNAPSHOT_CACHE.get(user_id, {}).get(symbol)
    back_kb = InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Summary", callback_data="menu:home")]])
    if not snap:
        return "⚠️ Cache cleared. Tap Back and Refresh.", back_kb

    header_lines = [
        f"📌 <b>{html.escape(snap.name)}</b> (<code>{html.escape(snap.symbol)}</code>)",
        f"<b>{snap.exchange}</b> | ₹{snap.price:,.2f} ({_fmt_pct(snap.change_pct)})",
    ]
    if snap.prev_close > 0:
        header_lines.append(
            f"Prev Close: ₹{snap.prev_close:,.2f}" + (f" | Open: ₹{snap.day_open:,.2f}" if snap.day_open > 0 else "")
        )
    if snap.day_low > 0 and snap.day_high > 0:
        header_lines.append(f"Day Range: ₹{snap.day_low:,.2f} – ₹{snap.day_high:,.2f}")
    if snap.move_reason:
        header_lines.append(f"🧭 <b>Today:</b> {html.escape(snap.move_reason)}")
    if snap.emergency_news:
        header_lines.append("\n🚨 <b>Emergency News:</b>")
        for item in snap.emergency_news:
            meta = f"{item.source} · {item.published}" if item.published else item.source
            safe_url = html.escape(item.resolved_url or item.link, quote=True)
            header_lines.append(f'• <a href="{safe_url}">{html.escape(item.title)}</a> <i>({html.escape(meta)})</i>')
    header_lines.append("\n🗞 <b>Article Breakdowns:</b>")
    header = "\n".join(header_lines)
    footer = _market_status_line()

    if not snap.news:
        return f"{header}\n<i>No headlines found.</i>\n{footer}", back_kb

    # Fit in one Telegram message (<= 4096 chars), keeping at least 4 points per shown article.
    for pts_limit in (5, 4):
        blocks = [_format_article_block(idx, item, pts_limit) for idx, item in enumerate(snap.news, start=1)]
        candidate = f"{header}\n\n" + "\n\n".join(blocks) + f"\n{footer}"
        if len(candidate) <= 4090:
            return candidate, back_kb

    blocks = [_format_article_block(idx, item, 4) for idx, item in enumerate(snap.news, start=1)]
    cur = header
    for blk in blocks:
        nxt = f"{cur}\n\n{blk}"
        if len(nxt) + len(footer) + 2 <= 4090:
            cur = nxt
        else:
            break
    if cur == header and blocks:
        cur = f"{header}\n\n{blocks[0][: 4080 - len(header) - len(footer)]}"
    return f"{cur}\n{footer}", back_kb


def stock_detail_pages(user_id: int, symbol: str) -> list[tuple[str, InlineKeyboardMarkup | None]]:
    return [stock_detail_ui(user_id, symbol)]


def settings_ui(user_id: int) -> tuple[str, InlineKeyboardMarkup]:
    cfg = load_user_config(user_id)
    lines = [
        "⚙️ <b>Settings (Customizable in Telegram)</b>",
        f"• Headlines/stock: <b>{cfg.news_limit}</b>",
        f"• Move alert threshold: <b>±{cfg.alert_pct}%</b>",
        f"• Tracked stocks: <b>{len(cfg.stocks)}</b>",
    ]
    rows: list[list[InlineKeyboardButton]] = [
        [
            InlineKeyboardButton("➕ Add NSE (.NS)", callback_data="cfg:add:NSE"),
            InlineKeyboardButton("➕ Add BSE (.BO)", callback_data="cfg:add:BSE"),
        ],
        [
            InlineKeyboardButton(f"📰 News: {cfg.news_limit} (Cycle)", callback_data="cfg:news_cycle"),
            InlineKeyboardButton(f"🔔 Alert ±{cfg.alert_pct}%", callback_data="cfg:set_alert"),
        ],
    ]
    if cfg.stocks:
        lines.append("\n<b>Stocks (❌ Remove | 🔎 Custom News Query):</b>")
        for sym in cfg.stocks:
            kw = cfg.keywords.get(sym, "default")
            lines.append(f"• <code>{sym}</code> — query: <i>{html.escape(kw)}</i>")
            rows.append([
                InlineKeyboardButton(f"❌ {sym}", callback_data=f"cfg:del:{sym}"),
                InlineKeyboardButton(f"🔎 Keyword {sym.split('.')[0]}", callback_data=f"cfg:kw:{sym}"),
            ])

    rows.append([
        InlineKeyboardButton("📋 Logs", callback_data="cfg:logs"),
        InlineKeyboardButton("⬅️ Back to Summary", callback_data="menu:home"),
    ])
    return "\n".join(lines), InlineKeyboardMarkup(rows)


def logs_ui() -> tuple[str, InlineKeyboardMarkup]:
    recent = list(_LOG_BUFFER)[-25:]
    body = html.escape("\n".join(recent)) if recent else "No logs captured yet."
    if len(body) > 3700:
        body = body[-3700:]
    kb = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🔄 Refresh Logs", callback_data="cfg:logs"),
            InlineKeyboardButton("⬅️ Back to Settings", callback_data="cfg:home"),
        ]
    ])
    return f"📋 <b>Recent Bot Logs</b>\n<pre>{body}</pre>", kb


# --- Handlers ---
def _auth(update: Update) -> bool:
    u = update.effective_user
    return bool(u) and (ALLOWED_USER_ID is None or u.id == ALLOWED_USER_ID)


async def _safe_edit(q, text: str, **kwargs) -> None:
    try:
        await q.edit_message_text(text, **kwargs)
    except BadRequest as exc:
        if "message is not modified" not in str(exc).lower():
            raise


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not _auth(update):
        return
    uid = update.effective_user.id
    PENDING_INPUT.pop(uid, None)
    pages = await summary_pages(uid, force=True)
    for txt, kb in pages:
        await update.message.reply_text(txt, reply_markup=kb, parse_mode=ParseMode.HTML, disable_web_page_preview=True)


async def cmd_custom_func(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not _auth(update):
        return
    name = update.message.text.lstrip("/").split()[0].split("@")[0].lower()
    fn = CUSTOM_FUNCS.get(name)
    if not fn:
        return
    uid = update.effective_user.id
    tasks = ACTIVE_TASKS.setdefault(uid, {})
    if tasks.get(name) and not tasks[name].done():
        await update.message.reply_text(f"<code>/{html.escape(name)}</code> already running.", parse_mode=ParseMode.HTML)
        return

    async def _runner() -> None:
        async def send(t: str) -> None:
            await context.bot.send_message(
                chat_id=update.effective_chat.id,
                text=html.escape(t),
                parse_mode=ParseMode.HTML,
            )

        async def send_html(t: str) -> None:
            await context.bot.send_message(
                chat_id=update.effective_chat.id,
                text=t,
                parse_mode=ParseMode.HTML,
            )

        try:
            res = await fn(context.args or [], send)
            await send_html(f"<b>[/{html.escape(name)}]</b> {html.escape(res)}")
        except asyncio.CancelledError:
            await send_html(f"<b>[/{html.escape(name)}]</b> Cancelled.")
            raise
        except Exception as exc:
            await send_html(f"<b>[/{html.escape(name)}]</b> Error: <code>{html.escape(str(exc))}</code>")
        finally:
            tasks.pop(name, None)

    tasks[name] = asyncio.create_task(_runner())


async def cmd_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not _auth(update):
        return
    tasks = ACTIVE_TASKS.get(update.effective_user.id, {})
    target = (context.args[0] if context.args else "").lstrip("/").lower()
    if target and tasks.get(target) and not tasks[target].done():
        tasks[target].cancel()
        await update.message.reply_text(f"Cancelled <code>/{html.escape(target)}</code>.", parse_mode=ParseMode.HTML)
    else:
        await update.message.reply_text("Usage: <code>/cancel fun1</code>", parse_mode=ParseMode.HTML)


async def on_button(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    q = update.callback_query
    if not _auth(update):
        await q.answer()
        return
    uid = update.effective_user.id
    data = q.data or ""
    await q.answer()

    if data == "menu:home":
        PENDING_INPUT.pop(uid, None)
        pages = await summary_pages(uid, force=False)
        first_txt, first_kb = pages[0]
        await _safe_edit(q, first_txt, reply_markup=first_kb, parse_mode=ParseMode.HTML, disable_web_page_preview=True)
        for extra_txt, extra_kb in pages[1:]:
            await context.bot.send_message(
                chat_id=update.effective_chat.id,
                text=extra_txt,
                reply_markup=extra_kb,
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
            )
    elif data == "menu:refresh":
        PENDING_INPUT.pop(uid, None)
        pages = await summary_pages(uid, force=True)
        first_txt, first_kb = pages[0]
        await _safe_edit(q, first_txt, reply_markup=first_kb, parse_mode=ParseMode.HTML, disable_web_page_preview=True)
        for extra_txt, extra_kb in pages[1:]:
            await context.bot.send_message(
                chat_id=update.effective_chat.id,
                text=extra_txt,
                reply_markup=extra_kb,
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
            )
    elif data.startswith("stk:"):
        sym = data.split(":", 1)[1]
        if sym not in SNAPSHOT_CACHE.get(uid, {}):
            cfg = load_user_config(uid)
            if sym in cfg.stocks:
                try:
                    SNAPSHOT_CACHE.setdefault(uid, {})[sym] = await fetch_snapshot(sym, cfg)
                except Exception as exc:
                    logger.warning("On-demand snapshot failed for %s: %s", sym, exc)
        snap = SNAPSHOT_CACHE.get(uid, {}).get(sym)
        if snap:
            await ensure_article_summaries(snap)
        pages = stock_detail_pages(uid, sym)
        first_txt, first_kb = pages[0]
        await _safe_edit(q, first_txt, reply_markup=first_kb, parse_mode=ParseMode.HTML, disable_web_page_preview=True)
        for extra_txt, extra_kb in pages[1:]:
            await context.bot.send_message(
                chat_id=update.effective_chat.id,
                text=extra_txt,
                reply_markup=extra_kb,
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
            )
    elif data == "cfg:home":
        PENDING_INPUT.pop(uid, None)
        text, kb = settings_ui(uid)
        await _safe_edit(q, text, reply_markup=kb, parse_mode=ParseMode.HTML)
    elif data == "cfg:logs":
        PENDING_INPUT.pop(uid, None)
        text, kb = logs_ui()
        await _safe_edit(q, text, reply_markup=kb, parse_mode=ParseMode.HTML)
    elif data.startswith("cfg:add:"):
        exch = data.split(":", 2)[2]
        PENDING_INPUT[uid] = {"mode": f"ADD_{exch}", "symbol": None}
        await _safe_edit(
            q,
            f"Send <b>{exch}</b> ticker symbol (e.g. <code>RELIANCE</code> or <code>INFY</code>):",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Cancel", callback_data="cfg:home")]]),
            parse_mode=ParseMode.HTML,
        )
    elif data.startswith("cfg:del:"):
        sym = data.split(":", 2)[2]
        cfg = load_user_config(uid)
        if sym in cfg.stocks:
            cfg.stocks.remove(sym)
            cfg.keywords.pop(sym, None)
            save_user_config(uid, cfg)
            SNAPSHOT_CACHE.get(uid, {}).pop(sym, None)
        text, kb = settings_ui(uid)
        await _safe_edit(q, text, reply_markup=kb, parse_mode=ParseMode.HTML)
    elif data == "cfg:news_cycle":
        cfg = load_user_config(uid)
        cfg.news_limit = 2 if cfg.news_limit >= 6 else cfg.news_limit + 2
        save_user_config(uid, cfg)
        SNAPSHOT_CACHE.pop(uid, None)
        text, kb = settings_ui(uid)
        await _safe_edit(q, text, reply_markup=kb, parse_mode=ParseMode.HTML)
    elif data == "cfg:set_alert":
        PENDING_INPUT[uid] = {"mode": "SET_ALERT", "symbol": None}
        await _safe_edit(
            q,
            "Send alert threshold % (e.g. <code>2.5</code> for ±2.5%):",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Cancel", callback_data="cfg:home")]]),
            parse_mode=ParseMode.HTML,
        )
    elif data.startswith("cfg:kw:"):
        sym = data.split(":", 2)[2]
        PENDING_INPUT[uid] = {"mode": "SET_KW", "symbol": sym}
        await _safe_edit(
            q,
            f"Send custom news search keywords for <code>{html.escape(sym)}</code> (or send <code>reset</code>):",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Cancel", callback_data="cfg:home")]]),
            parse_mode=ParseMode.HTML,
        )


async def on_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not _auth(update) or not update.message or not update.message.text:
        return
    uid = update.effective_user.id
    pending = PENDING_INPUT.get(uid)
    if not pending:
        return

    raw = update.message.text.strip()
    mode = pending["mode"]
    cfg = load_user_config(uid)
    back_kb = InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Settings", callback_data="cfg:home")]])

    if mode in ("ADD_NSE", "ADD_BSE"):
        exch = "BSE" if mode == "ADD_BSE" else "NSE"
        sym = normalize_ticker(raw, exch)
        if sym in cfg.stocks:
            PENDING_INPUT.pop(uid, None)
            text, kb = settings_ui(uid)
            await update.message.reply_text(
                f"ℹ️ <code>{html.escape(sym)}</code> is already tracked.\n\n{text}",
                reply_markup=kb,
                parse_mode=ParseMode.HTML,
            )
            return
        m = await update.message.reply_text(f"🔍 Validating <code>{html.escape(sym)}</code>...", parse_mode=ParseMode.HTML)
        if not await validate_ticker(sym):
            await m.edit_text(
                f"❌ Invalid or unreachable ticker <code>{html.escape(sym)}</code>.",
                reply_markup=back_kb,
                parse_mode=ParseMode.HTML,
            )
            return
        PENDING_INPUT.pop(uid, None)
        cfg.stocks.append(sym)
        save_user_config(uid, cfg)
        SNAPSHOT_CACHE.get(uid, {}).pop(sym, None)
        text, kb = settings_ui(uid)
        await m.edit_text(f"✅ Added <code>{html.escape(sym)}</code>\n\n{text}", reply_markup=kb, parse_mode=ParseMode.HTML)

    elif mode == "SET_ALERT":
        try:
            val = float(raw.replace("%", ""))
            if not math.isfinite(val) or not (0.1 <= val <= 50.0):
                raise ValueError
            cfg.alert_pct = round(val, 2)
            save_user_config(uid, cfg)
            PENDING_INPUT.pop(uid, None)
            text, kb = settings_ui(uid)
            await update.message.reply_text(f"✅ Alert set to ±{cfg.alert_pct}%\n\n{text}", reply_markup=kb, parse_mode=ParseMode.HTML)
        except ValueError:
            await update.message.reply_text("❌ Enter a number between 0.1 and 50 (e.g. <code>2.5</code>).", reply_markup=back_kb, parse_mode=ParseMode.HTML)

    elif mode == "SET_KW":
        sym = pending["symbol"] or ""
        if raw.lower() == "reset":
            cfg.keywords.pop(sym, None)
        else:
            cfg.keywords[sym] = raw
        save_user_config(uid, cfg)
        SNAPSHOT_CACHE.get(uid, {}).pop(sym, None)
        PENDING_INPUT.pop(uid, None)
        text, kb = settings_ui(uid)
        await update.message.reply_text(f"✅ Updated keyword for <code>{html.escape(sym)}</code>\n\n{text}", reply_markup=kb, parse_mode=ParseMode.HTML)


async def _on_error(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    logger.warning("Telegram handler error: %s", context.error)


def _resolved_ping_url() -> str:
    if not SELF_PING_URL:
        return ""
    base = SELF_PING_URL.rstrip("/")
    return base if base.endswith("/health") else f"{base}/health"


async def _self_ping_loop() -> None:
    url = _resolved_ping_url()
    if not url:
        return
    logger.info("Self-ping enabled: %s every %ss", url, SELF_PING_INTERVAL)
    while True:
        await asyncio.sleep(SELF_PING_INTERVAL)
        try:
            resp = await _get_http_client().get(url, timeout=8.0)
            logger.debug("Self-ping %s -> %s", url, resp.status_code)
        except Exception as exc:
            logger.warning("Self-ping failed for %s: %s", url, exc)


async def _bot_loop() -> None:
    if not BOT_TOKEN:
        raise RuntimeError("Set BOT_TOKEN environment variable.")
    ping_task: asyncio.Task | None = None
    while True:
        req = HTTPXRequest(
            connection_pool_size=8,
            connect_timeout=15.0,
            read_timeout=20.0,
            write_timeout=20.0,
            pool_timeout=10.0,
            httpx_kwargs={"transport": httpx.AsyncHTTPTransport(local_address="0.0.0.0", retries=2)},
        )
        app = ApplicationBuilder().token(BOT_TOKEN).request(req).build()
        app.add_handler(CommandHandler(["start", "stocks"], cmd_start))
        app.add_handler(CommandHandler(["fun1", "fun2", "fun3"], cmd_custom_func))
        app.add_handler(CommandHandler("cancel", cmd_cancel))
        app.add_handler(CallbackQueryHandler(on_button))
        app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_text))
        app.add_error_handler(_on_error)

        try:
            await app.initialize()
            await app.start()
            await app.updater.start_polling(drop_pending_updates=True)
            if ALLOWED_USER_ID is not None:
                asyncio.create_task(summary_ui(ALLOWED_USER_ID, force=True))
            if ping_task is None or ping_task.done():
                ping_task = asyncio.create_task(_self_ping_loop())
            while app.updater.running and app.running:
                await asyncio.sleep(5)
            logger.warning("Bot polling stopped; restarting loop...")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("Bot loop error (%s); retrying in 3s...", exc)
            await asyncio.sleep(3)
        finally:
            try:
                if app.updater.running:
                    await app.updater.stop()
                if app.running:
                    await app.stop()
                await app.shutdown()
            except Exception:
                pass


flask_app = Flask(__name__)


@flask_app.route("/")
@flask_app.route("/health")
def health() -> tuple[str, int]:
    return "OK", 200


_started = False
_lock = threading.Lock()


def start_bot_thread() -> bool:
    global _started
    if not BOT_TOKEN or os.environ.get("DISABLE_BOT") == "1":
        return False
    with _lock:
        if not _started:
            threading.Thread(
                target=lambda: asyncio.run(_bot_loop()),
                daemon=True,
                name="tg-bot-loop",
            ).start()
            _started = True
            return True
    return False


async def _local_debug_check(symbols: list[str]) -> int:
    test_syms = symbols or list(DEFAULT_STOCKS)
    cfg = UserConfig(stocks=test_syms, news_limit=3, alert_pct=2.0)
    print(f"Checking stocks: {test_syms}")
    snaps = await asyncio.gather(*(fetch_snapshot(sym, cfg) for sym in test_syms))
    failures = 0
    for snap in snaps:
        status = "OK" if snap.price > 0 else "FAIL"
        if snap.price <= 0:
            failures += 1
        print(f"  [{status}] {snap.symbol} | {snap.name} | {snap.exchange} | INR {snap.price:.2f} ({snap.change_pct:+.2f}%) | news={len(snap.news)} | emergency={len(snap.emergency_news)}")
        if snap.move_reason:
            print(f"      Today: {snap.move_reason}")
        for i, n in enumerate(snap.news, 1):
            tag = "[EMERGENCY] " if n.is_emergency else ""
            print(f"      {i}. {tag}{n.title} ({n.source} · {n.published})")
    return 1 if failures else 0


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--check":
        sys.exit(asyncio.run(_local_debug_check(sys.argv[2:])))
    if not start_bot_thread():
        logger.warning("BOT_TOKEN not set (or DISABLE_BOT=1); running Flask health server only.")
    flask_app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 10000)))
else:
    start_bot_thread()
