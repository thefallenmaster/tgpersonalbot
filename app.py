import asyncio
import html
import json
import os
import threading
import urllib.parse
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from typing import Awaitable, Callable

import httpx
import yfinance as yf
from flask import Flask
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ParseMode
from telegram.ext import (
    ApplicationBuilder,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

# --- Config ---
BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
ALLOWED_USER_ID_RAW = os.environ.get("ALLOWED_USER_ID", "").strip()
ALLOWED_USER_ID = int(ALLOWED_USER_ID_RAW) if ALLOWED_USER_ID_RAW.isdigit() else None

UPSTASH_URL = os.environ.get("UPSTASH_REDIS_REST_URL", "").strip()
UPSTASH_TOKEN = os.environ.get("UPSTASH_REDIS_REST_TOKEN", "").strip()
STATE_FILE = "bot_state.json"

DEFAULT_STOCKS = ["EMBASSY.NS", "MINDSPACE.NS", "TCS.NS"]


@dataclass
class NewsItem:
    title: str
    link: str
    source: str


@dataclass
class StockSnapshot:
    symbol: str
    name: str
    exchange: str
    price: float
    change_pct: float
    news: list[NewsItem]


@dataclass
class UserConfig:
    stocks: list[str] = field(default_factory=lambda: list(DEFAULT_STOCKS))
    news_limit: int = 4
    alert_pct: float = 2.0
    keywords: dict[str, str] = field(default_factory=dict)  # {symbol: custom_query}


SNAPSHOT_CACHE: dict[int, dict[str, StockSnapshot]] = {}
ACTIVE_TASKS: dict[int, dict[str, asyncio.Task]] = {}
# Pending chat prompts: {user_id: {"mode": "ADD_NSE"|"ADD_BSE"|"SET_ALERT"|"SET_KW", "symbol": str|None}}
PENDING_INPUT: dict[int, dict[str, str | None]] = {}


# --- Storage (Local JSON + Optional Upstash Redis) ---
def _redis_ready() -> bool:
    return bool(UPSTASH_URL and UPSTASH_TOKEN)


def load_user_config(user_id: int) -> UserConfig:
    raw: dict | None = None
    if _redis_ready():
        try:
            r = httpx.get(
                f"{UPSTASH_URL}/get/cfg:{user_id}",
                headers={"Authorization": f"Bearer {UPSTASH_TOKEN}"},
                timeout=5.0,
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
        return UserConfig()

    return UserConfig(
        stocks=list(dict.fromkeys(s.upper().strip() for s in raw.get("stocks", DEFAULT_STOCKS) if s.strip())),
        news_limit=max(1, min(6, int(raw.get("news_limit", 4)))),
        alert_pct=max(0.5, float(raw.get("alert_pct", 2.0))),
        keywords={k.upper(): str(v).strip() for k, v in (raw.get("keywords") or {}).items() if str(v).strip()},
    )


def save_user_config(user_id: int, cfg: UserConfig) -> None:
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
        try:
            httpx.post(
                f"{UPSTASH_URL}/set/cfg:{user_id}",
                headers={"Authorization": f"Bearer {UPSTASH_TOKEN}"},
                content=json.dumps(payload),
                timeout=5.0,
            )
        except Exception:
            pass


# --- Stock Price & News Service ---
def normalize_ticker(raw: str, exchange: str) -> str:
    clean = raw.strip().upper().replace(" ", "")
    if clean.endswith(".NS") or clean.endswith(".BO"):
        return clean
    return f"{clean}{'.BO' if exchange.upper() == 'BSE' else '.NS'}"


def _fetch_price_sync(symbol: str) -> tuple[str, float, float]:
    t = yf.Ticker(symbol)
    fast = getattr(t, "fast_info", None)
    price = float(getattr(fast, "last_price", 0.0) or 0.0) if fast else 0.0
    prev = float(getattr(fast, "previous_close", 0.0) or 0.0) if fast else 0.0

    if price == 0.0:
        hist = t.history(period="2d")
        if not hist.empty:
            price = float(hist["Close"].iloc[-1])
            prev = float(hist["Close"].iloc[-2]) if len(hist) > 1 else price

    pct = ((price - prev) / prev * 100.0) if prev else 0.0
    name = symbol.split(".")[0]
    try:
        short = t.info.get("shortName")
        if short:
            name = short
    except Exception:
        pass
    return name, round(price, 2), round(pct, 2)


async def _fetch_news_rss(query_text: str, limit: int) -> list[NewsItem]:
    encoded = urllib.parse.quote(f"{query_text} India stock")
    url = f"https://news.google.com/rss/search?q={encoded}&hl=en-IN&gl=IN&ceid=IN:en"
    out: list[NewsItem] = []
    try:
        async with httpx.AsyncClient(timeout=8.0, follow_redirects=True) as client:
            resp = await client.get(url)
            resp.raise_for_status()
            root = ET.fromstring(resp.text)

        for item in root.findall("./channel/item")[:limit]:
            raw_title = html.unescape(item.findtext("title") or "Untitled")
            link = (item.findtext("link") or "").strip()
            src_el = item.find("source")
            source = src_el.text.strip() if src_el is not None and src_el.text else "News"
            if f" - {source}" in raw_title:
                raw_title = raw_title.rsplit(f" - {source}", 1)[0]
            if link.startswith("http"):
                out.append(NewsItem(title=raw_title[:95], link=link, source=source))
    except Exception:
        pass
    return out


async def validate_ticker(symbol: str) -> bool:
    try:
        _, price, _ = await asyncio.to_thread(_fetch_price_sync, symbol)
        return price > 0
    except Exception:
        return False


async def fetch_snapshot(symbol: str, cfg: UserConfig) -> StockSnapshot:
    exchange = "BSE" if symbol.endswith(".BO") else "NSE"
    base = symbol.split(".")[0]
    query_str = cfg.keywords.get(symbol) or f"{base} {exchange}"
    name, price, pct = await asyncio.to_thread(_fetch_price_sync, symbol)
    news = await _fetch_news_rss(query_str, cfg.news_limit)
    return StockSnapshot(symbol=symbol, name=name, exchange=exchange, price=price, change_pct=pct, news=news)


async def refresh_snapshots(user_id: int, cfg: UserConfig, force: bool = False) -> list[StockSnapshot]:
    cache = SNAPSHOT_CACHE.setdefault(user_id, {})
    if not cfg.stocks:
        cache.clear()
        return []
    if force or any(s not in cache for s in cfg.stocks):
        snaps = await asyncio.gather(*(fetch_snapshot(s, cfg) for s in cfg.stocks))
        cache.clear()
        for sn in snaps:
            cache[sn.symbol] = sn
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
    return f"{'🟢 ▲' if pct >= 0 else '🔴 ▼'} {abs(pct):.2f}%"


async def summary_ui(user_id: int, force: bool = False) -> tuple[str, InlineKeyboardMarkup]:
    cfg = load_user_config(user_id)
    snaps = await refresh_snapshots(user_id, cfg, force=force)
    if not snaps:
        kb = InlineKeyboardMarkup([[InlineKeyboardButton("⚙️ Settings", callback_data="cfg:home")]])
        return "📊 <b>Portfolio Summary</b>\n\nNo stocks added yet. Open <b>Settings</b> to add NSE/BSE stocks.", kb

    ups = sum(1 for s in snaps if s.change_pct >= 0)
    alerts = [s for s in snaps if abs(s.change_pct) >= cfg.alert_pct]

    lines = [
        "📊 <b>Invested Stocks — Summary</b>",
        f"Count: <b>{len(snaps)}</b> | 🟢 Up: <b>{ups}</b> | 🔴 Down: <b>{len(snaps) - ups}</b> | Alert: <b>±{cfg.alert_pct}%</b>",
    ]
    if alerts:
        lines.append("🚨 Big movers: " + ", ".join(f"<b>{s.symbol.split('.')[0]}</b> ({s.change_pct:+.1f}%)" for s in alerts))

    stock_btns: list[InlineKeyboardButton] = []
    for s in snaps:
        top_news = html.escape(s.news[0].title) if s.news else "No recent news"
        lines.append(f"\n• <b>{html.escape(s.symbol)}</b> ₹{s.price:,.2f} ({_fmt_pct(s.change_pct)})\n  📰 <i>{top_news}</i>")
        stock_btns.append(InlineKeyboardButton(f"{s.symbol.split('.')[0]} ({s.change_pct:+.1f}%)", callback_data=f"stk:{s.symbol}"))

    rows = [stock_btns[i : i + 2] for i in range(0, len(stock_btns), 2)]
    rows.append([
        InlineKeyboardButton("🔄 Refresh", callback_data="menu:refresh"),
        InlineKeyboardButton("⚙️ Settings", callback_data="cfg:home"),
    ])
    return "\n".join(lines), InlineKeyboardMarkup(rows)


def stock_detail_ui(user_id: int, symbol: str) -> tuple[str, InlineKeyboardMarkup]:
    snap = SNAPSHOT_CACHE.get(user_id, {}).get(symbol)
    back_kb = InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Summary", callback_data="menu:home")]])
    if not snap:
        return "⚠️ Cache cleared. Tap Back and Refresh.", back_kb

    lines = [
        f"📌 <b>{html.escape(snap.name)}</b> (<code>{html.escape(snap.symbol)}</code>)",
        f"<b>{snap.exchange}</b> | ₹{snap.price:,.2f} ({_fmt_pct(snap.change_pct)})\n",
        "🗞 <b>News:</b>",
    ]
    rows: list[list[InlineKeyboardButton]] = []
    if not snap.news:
        lines.append("<i>No headlines found.</i>")
    else:
        for idx, item in enumerate(snap.news, start=1):
            lines.append(f"\n<b>{idx}.</b> {html.escape(item.title)} <i>({html.escape(item.source)})</i>")
            rows.append([InlineKeyboardButton(f"🔗 Open {idx} · {item.source[:16]}", url=item.link)])

    rows.append([InlineKeyboardButton("⬅️ Back to Summary", callback_data="menu:home")])
    return "\n".join(lines), InlineKeyboardMarkup(rows)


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
            InlineKeyboardButton(f"🚨 Alert ±{cfg.alert_pct}%", callback_data="cfg:set_alert"),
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

    rows.append([InlineKeyboardButton("⬅️ Back to Summary", callback_data="menu:home")])
    return "\n".join(lines), InlineKeyboardMarkup(rows)


# --- Handlers ---
def _auth(update: Update) -> bool:
    u = update.effective_user
    return bool(u) and (ALLOWED_USER_ID is None or u.id == ALLOWED_USER_ID)


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not _auth(update):
        return
    PENDING_INPUT.pop(update.effective_user.id, None)
    msg = await update.message.reply_text("⏳ Loading summary...")
    text, kb = await summary_ui(update.effective_user.id, force=True)
    await msg.edit_text(text, reply_markup=kb, parse_mode=ParseMode.HTML, disable_web_page_preview=True)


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
        await update.message.reply_text(f"`/{name}` already running.", parse_mode=ParseMode.MARKDOWN)
        return

    async def _runner() -> None:
        async def send(t: str) -> None:
            await context.bot.send_message(chat_id=update.effective_chat.id, text=t, parse_mode=ParseMode.MARKDOWN)

        try:
            res = await fn(context.args or [], send)
            await send(f"*[/{name}]* {res}")
        except asyncio.CancelledError:
            await send(f"*[/{name}]* Cancelled.")
            raise
        except Exception as exc:
            await send(f"*[/{name}]* Error: `{exc}`")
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
        await update.message.reply_text(f"Cancelled `/{target}`.", parse_mode=ParseMode.MARKDOWN)
    else:
        await update.message.reply_text("Usage: `/cancel fun1`", parse_mode=ParseMode.MARKDOWN)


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
        text, kb = await summary_ui(uid, force=False)
        await q.edit_message_text(text, reply_markup=kb, parse_mode=ParseMode.HTML, disable_web_page_preview=True)
    elif data == "menu:refresh":
        PENDING_INPUT.pop(uid, None)
        await q.edit_message_text("⏳ Refreshing...")
        text, kb = await summary_ui(uid, force=True)
        await q.edit_message_text(text, reply_markup=kb, parse_mode=ParseMode.HTML, disable_web_page_preview=True)
    elif data.startswith("stk:"):
        text, kb = stock_detail_ui(uid, data.split(":", 1)[1])
        await q.edit_message_text(text, reply_markup=kb, parse_mode=ParseMode.HTML, disable_web_page_preview=True)
    elif data == "cfg:home":
        PENDING_INPUT.pop(uid, None)
        text, kb = settings_ui(uid)
        await q.edit_message_text(text, reply_markup=kb, parse_mode=ParseMode.HTML)
    elif data.startswith("cfg:add:"):
        exch = data.split(":", 2)[2]
        PENDING_INPUT[uid] = {"mode": f"ADD_{exch}", "symbol": None}
        await q.edit_message_text(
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
        await q.edit_message_text(text, reply_markup=kb, parse_mode=ParseMode.HTML)
    elif data == "cfg:news_cycle":
        cfg = load_user_config(uid)
        cfg.news_limit = 2 if cfg.news_limit >= 6 else cfg.news_limit + 2
        save_user_config(uid, cfg)
        SNAPSHOT_CACHE.pop(uid, None)
        text, kb = settings_ui(uid)
        await q.edit_message_text(text, reply_markup=kb, parse_mode=ParseMode.HTML)
    elif data == "cfg:set_alert":
        PENDING_INPUT[uid] = {"mode": "SET_ALERT", "symbol": None}
        await q.edit_message_text(
            "Send alert threshold % (e.g. <code>2.5</code> for ±2.5%):",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Cancel", callback_data="cfg:home")]]),
            parse_mode=ParseMode.HTML,
        )
    elif data.startswith("cfg:kw:"):
        sym = data.split(":", 2)[2]
        PENDING_INPUT[uid] = {"mode": "SET_KW", "symbol": sym}
        await q.edit_message_text(
            f"Send custom news search keywords for <code>{sym}</code> (or send <code>reset</code>):",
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
        m = await update.message.reply_text(f"🔍 Validating <code>{sym}</code>...", parse_mode=ParseMode.HTML)
        if not await validate_ticker(sym):
            await m.edit_text(f"❌ Invalid or unreachable ticker <code>{sym}</code>.", reply_markup=back_kb, parse_mode=ParseMode.HTML)
            return
        PENDING_INPUT.pop(uid, None)
        if sym not in cfg.stocks:
            cfg.stocks.append(sym)
            save_user_config(uid, cfg)
        SNAPSHOT_CACHE.get(uid, {}).pop(sym, None)
        text, kb = settings_ui(uid)
        await m.edit_text(f"✅ Added <code>{sym}</code>\n\n{text}", reply_markup=kb, parse_mode=ParseMode.HTML)

    elif mode == "SET_ALERT":
        try:
            val = float(raw.replace("%", ""))
            if not (0.1 <= val <= 50.0):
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
        await update.message.reply_text(f"✅ Updated keyword for <code>{sym}</code>\n\n{text}", reply_markup=kb, parse_mode=ParseMode.HTML)


async def _bot_loop() -> None:
    if not BOT_TOKEN:
        raise RuntimeError("Set BOT_TOKEN environment variable.")
    app = ApplicationBuilder().token(BOT_TOKEN).build()
    app.add_handler(CommandHandler(["start", "stocks"], cmd_start))
    app.add_handler(CommandHandler(["fun1", "fun2", "fun3"], cmd_custom_func))
    app.add_handler(CommandHandler("cancel", cmd_cancel))
    app.add_handler(CallbackQueryHandler(on_button))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_text))

    await app.initialize()
    await app.start()
    await app.updater.start_polling(drop_pending_updates=True)
    try:
        while True:
            await asyncio.sleep(3600)
    finally:
        await app.updater.stop()
        await app.stop()
        await app.shutdown()


flask_app = Flask(__name__)


@flask_app.route("/")
@flask_app.route("/health")
def health() -> tuple[str, int]:
    return "OK", 200


_started = False
_lock = threading.Lock()
with _lock:
    if not _started:
        threading.Thread(
            target=lambda: asyncio.run(_bot_loop()),
            daemon=True,
        ).start()
        _started = True

if __name__ == "__main__":
    flask_app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 10000)))
