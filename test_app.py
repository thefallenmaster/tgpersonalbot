import asyncio
import os
import tempfile
import time
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

os.environ["DISABLE_BOT"] = "1"

import app  # noqa: E402


def _make_message(text: str = ""):
    msg = MagicMock()
    msg.text = text
    sent = MagicMock()
    sent.edit_text = AsyncMock()
    msg.reply_text = AsyncMock(return_value=sent)
    return msg, sent


def _make_update(user_id: int = 1001, text: str = "", data: str | None = None):
    user = SimpleNamespace(id=user_id)
    chat = SimpleNamespace(id=user_id)
    if data is not None:
        q = MagicMock()
        q.data = data
        q.answer = AsyncMock()
        q.edit_message_text = AsyncMock()
        return SimpleNamespace(effective_user=user, effective_chat=chat, callback_query=q, message=None), q
    msg, sent = _make_message(text)
    return SimpleNamespace(effective_user=user, effective_chat=chat, message=msg, callback_query=None), (msg, sent)


class BotLocalTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self._orig_state_file = app.STATE_FILE
        self._orig_allowed = app.ALLOWED_USER_ID
        app.STATE_FILE = os.path.join(self._tmpdir.name, "test_state.json")
        app.ALLOWED_USER_ID = None
        app.SNAPSHOT_CACHE.clear()
        app.ARTICLE_CACHE.clear()
        app.PENDING_INPUT.clear()
        app.ACTIVE_TASKS.clear()

    def tearDown(self):
        app.STATE_FILE = self._orig_state_file
        app.ALLOWED_USER_ID = self._orig_allowed
        self._tmpdir.cleanup()

    def test_normalize_ticker(self):
        self.assertEqual(app.normalize_ticker("tcs", "NSE"), "TCS.NS")
        self.assertEqual(app.normalize_ticker("reliance ", "BSE"), "RELIANCE.BO")
        self.assertEqual(app.normalize_ticker("infy.bo", "NSE"), "INFY.BO")
        self.assertEqual(app.normalize_ticker("m&m", "NSE"), "M&M.NS")

    def test_config_roundtrip_and_alert_bounds(self):
        cfg = app.UserConfig(stocks=["TCS.NS", "RELIANCE.NS"], news_limit=6, alert_pct=0.2, keywords={"TCS.NS": "Tata Consultancy"})
        app.save_user_config(42, cfg)
        loaded = app.load_user_config(42)
        self.assertEqual(loaded.stocks, ["TCS.NS", "RELIANCE.NS"])
        self.assertEqual(loaded.news_limit, 6)
        self.assertEqual(loaded.alert_pct, 0.2)
        self.assertEqual(loaded.keywords, {"TCS.NS": "Tata Consultancy"})

    def test_flask_health(self):
        client = app.flask_app.test_client()
        for path in ("/", "/health"):
            res = client.get(path)
            self.assertEqual(res.status_code, 200)
            self.assertEqual(res.data, b"OK")

    def test_auth_restriction(self):
        app.ALLOWED_USER_ID = 999
        u_ok, _ = _make_update(user_id=999)
        u_bad, _ = _make_update(user_id=100)
        self.assertTrue(app._auth(u_ok))
        self.assertFalse(app._auth(u_bad))

    async def test_start_and_button_flows(self):
        app.save_user_config(1001, app.UserConfig(stocks=["EMBASSY.NS", "MINDSPACE.NS", "TCS.NS"]))
        fake_snaps = {
            "EMBASSY.NS": app.StockSnapshot(
                "EMBASSY.NS",
                "Embassy Office Parks REIT",
                "NSE",
                420.12,
                -1.02,
                [
                    app.NewsItem(
                        "Embassy Q3 update",
                        "https://example.com/1",
                        "Mint",
                        "01 Dec",
                        summary_points=[
                            "Embassy REIT reported Q3 distribution growth.",
                            "Occupancy improved across Bengaluru parks.",
                            "Net debt remained conservative under 30%.",
                            "Management guided for steady leasing demand.",
                        ],
                    ),
                    app.NewsItem(
                        "Embassy occupancy rises",
                        "https://example.com/1b",
                        "ET",
                        "30 Nov",
                        summary_points=["Leasing crossed 1.5 msf in Q3."],
                    ),
                ],
                prev_close=424.46,
                day_high=426.40,
                day_low=417.00,
                day_open=426.29,
            ),
            "MINDSPACE.NS": app.StockSnapshot(
                "MINDSPACE.NS",
                "Mindspace Business Parks REIT",
                "NSE",
                493.30,
                -0.74,
                [],
                prev_close=496.99,
                day_high=499.99,
                day_low=491.02,
                day_open=499.79,
            ),
            "TCS.NS": app.StockSnapshot(
                "TCS.NS",
                "Tata Consultancy Services Limited",
                "NSE",
                2625.10,
                2.50,
                [app.NewsItem("TCS wins deal", "https://example.com/2", "ET", "01 Dec")],
                prev_close=2600.20,
                day_high=2627.00,
                day_low=2556.80,
                day_open=2590.00,
            ),
        }

        async def mock_fetch(sym: str, cfg: app.UserConfig):
            return fake_snaps[sym]

        with patch.object(app, "fetch_snapshot", side_effect=mock_fetch):
            upd, (msg, _) = _make_update(user_id=1001, text="/start")
            await app.cmd_start(upd, MagicMock())
            msg.reply_text.assert_awaited_once()
            summary_text = msg.reply_text.call_args.args[0]
            self.assertIn("Detailed Summary", summary_text)
            self.assertNotIn("Up:", summary_text)
            self.assertNotIn("Down:", summary_text)
            self.assertIn("Embassy Office Parks REIT", summary_text)
            self.assertIn("Embassy occupancy rises", summary_text)
            self.assertIn("Range: ₹417.00 – ₹426.40", summary_text)
            self.assertIn("Prev: ₹424.46", summary_text)
            self.assertIn("Big movers", summary_text)
            self.assertNotIn("🚨", summary_text)
            self.assertIn("TCS", summary_text)
            self.assertLessEqual(len(summary_text), 4096)

            # Tap stock detail
            upd_stk, q_stk = _make_update(user_id=1001, data="stk:EMBASSY.NS")
            await app.on_button(upd_stk, MagicMock())
            detail_text = q_stk.edit_message_text.call_args.args[0]
            self.assertIn("Embassy Office Parks REIT", detail_text)
            self.assertIn("Embassy Q3 update", detail_text)
            self.assertIn("Occupancy improved across Bengaluru parks.", detail_text)
            self.assertIn("Management guided for steady leasing demand.", detail_text)
            self.assertIn('🔗 <a href="https://example.com/1">example.com</a>', detail_text)

            # Open settings, cycle news limit, set alert, add stock, set keyword, delete stock
            upd_cfg, q_cfg = _make_update(user_id=1001, data="cfg:home")
            await app.on_button(upd_cfg, MagicMock())
            cfg_text, cfg_kb = q_cfg.edit_message_text.call_args.args[0], q_cfg.edit_message_text.call_args.kwargs["reply_markup"]
            self.assertIn("Settings", cfg_text)
            self.assertNotIn("🚨", cfg_text)
            self.assertNotIn("🚨", str(cfg_kb))

            upd_nc, _ = _make_update(user_id=1001, data="cfg:news_cycle")
            await app.on_button(upd_nc, MagicMock())
            self.assertEqual(app.load_user_config(1001).news_limit, 6)

            upd_al, _ = _make_update(user_id=1001, data="cfg:set_alert")
            await app.on_button(upd_al, MagicMock())
            upd_al_txt, (al_msg, _) = _make_update(user_id=1001, text="1.5")
            await app.on_text(upd_al_txt, MagicMock())
            self.assertEqual(app.load_user_config(1001).alert_pct, 1.5)
            self.assertIn("Alert set to ±1.5%", al_msg.reply_text.call_args.args[0])

            upd_add, _ = _make_update(user_id=1001, data="cfg:add:NSE")
            await app.on_button(upd_add, MagicMock())
            with patch.object(app, "validate_ticker", new=AsyncMock(return_value=True)):
                upd_add_txt, (_, add_sent) = _make_update(user_id=1001, text="INFY")
                await app.on_text(upd_add_txt, MagicMock())
            self.assertIn("INFY.NS", app.load_user_config(1001).stocks)
            self.assertIn("Added <code>INFY.NS</code>", add_sent.edit_text.call_args.args[0])

            upd_kw, _ = _make_update(user_id=1001, data="cfg:kw:INFY.NS")
            await app.on_button(upd_kw, MagicMock())
            upd_kw_txt, _ = _make_update(user_id=1001, text="Infosys earnings")
            await app.on_text(upd_kw_txt, MagicMock())
            self.assertEqual(app.load_user_config(1001).keywords.get("INFY.NS"), "Infosys earnings")

            upd_del, _ = _make_update(user_id=1001, data="cfg:del:INFY.NS")
            await app.on_button(upd_del, MagicMock())
            self.assertNotIn("INFY.NS", app.load_user_config(1001).stocks)

    def test_move_reason_and_emergency_news(self):
        now = time.time()
        # 1) Same / flat price + stale emergency (>72h) + non-stock emergency -> NO alarm emoji
        pool_flat = [
            app.NewsItem("TCS crash 6 months ago", "https://example.com/old", "News", "03 Jun", now - 10 * 86400),
            app.NewsItem("SEBI fines unrelated firm XYZ", "https://example.com/other", "ET", "05 Dec", now - 3600),
            app.NewsItem("TCS announces routine cloud partnership", "https://example.com/tcs", "Mint", "05 Dec", now - 7200),
        ]
        news, _, emerg, reason = app._analyze_news_and_move(
            "TCS.NS", "Tata Consultancy Services Limited", 2500.0, 0.0, 2500.0, 2510.0, 2495.0, pool_flat, 4
        )
        self.assertEqual(emerg, [])
        self.assertIn("Same as prev close", reason)
        self.assertFalse(any(n.is_emergency for n in news))

        # 2) Recent stock-relevant major emergency news + down move -> triggers 🚨 ONLY for emergency
        pool_emerg = [
            app.NewsItem("SEBI imposes penalty on Infosys over disclosure lapse", "https://example.com/e1", "Reuters", "05 Dec", now - 1800),
            app.NewsItem("Infosys shares slump 4% after SEBI notice", "https://example.com/e2", "Mint", "05 Dec", now - 1200),
        ]
        news2, _, emerg2, reason2 = app._analyze_news_and_move(
            "INFY.NS", "Infosys Limited", 1500.0, -4.0, 1562.5, 1550.0, 1495.0, pool_emerg, 4
        )
        self.assertEqual(len(emerg2), 2)
        self.assertTrue(all(n.is_emergency for n in emerg2))
        self.assertIn("Down -4.00%", reason2)
        self.assertIn("near day low", reason2)

        snap = app.StockSnapshot(
            "INFY.NS", "Infosys Limited", "NSE", 1500.0, -4.0, news2,
            prev_close=1562.5, day_high=1550.0, day_low=1495.0, day_open=1545.0,
            move_reason=reason2, emergency_news=emerg2,
        )
        rendered = app._render_large_summary([snap], app.UserConfig(stocks=["INFY.NS"]), 4)
        self.assertIn("🚨 <b>Emergency News:</b>", rendered)
        self.assertIn("🧭 <b>Today:</b>", rendered)
        self.assertIn("⚡ Big movers:", rendered)

    def test_extract_4_points_covers_article(self):
        long_s1 = "In this South Indian Bank share price update, the decline was visible early in the session as the stock opened at Rs. 58.32, touched a high of Rs. 59.10, and slipped below Rs. 57.50 on broad banking weakness."
        sample_html = f"""
        <html><head><title>Mindspace NCD</title></head><body>
        <article>
          <p>{long_s1}</p>
          <p>Subscribe now for unlimited access and accept cookies.</p>
          <p>The debentures carry a seven-year tenure linked to the three-month MIBOR OIS rate plus 160 bps.</p>
          <p>Proceeds will refinance existing debt and keep consolidated borrowings below 33% of asset value.</p>
          <p>Final redemption is scheduled for December 2033 with quarterly coupon payouts for investors.</p>
        </article>
        </body></html>
        """
        pts = app._extract_4_points(sample_html, "Mindspace raises Rs 500 crore")
        self.assertEqual(len(pts), 4)
        self.assertEqual(pts[0], long_s1)
        self.assertFalse(any(p.endswith("…") for p in pts))
        self.assertTrue(any("MIBOR OIS" in p for p in pts))
        self.assertTrue(any("December 2033" in p for p in pts))
        self.assertFalse(any("cookies" in p.lower() for p in pts))

    async def test_summary_pages_handles_eight_stocks_without_cutting_html(self):
        syms = app.DEFAULT_STOCKS
        app.save_user_config(2026, app.UserConfig(stocks=syms, news_limit=4))
        fake = {
            s: app.StockSnapshot(
                s,
                f"Very Long Company Name For {s}",
                "NSE",
                123.45,
                1.25,
                [app.NewsItem(f"Headline for {s} about quarterly earnings and growth", f"https://example.com/{s}?utm_source=x", "Mint", "05 Dec")],
                prev_close=121.90,
                day_high=125.00,
                day_low=120.00,
                day_open=121.00,
                move_reason=f"Up +1.25% (day high ₹125.00) — Driver: Headline for {s} about quarterly earnings and growth (Mint)",
            )
            for s in syms
        }

        async def mock_fetch(sym: str, cfg: app.UserConfig):
            return fake[sym]

        with patch.object(app, "fetch_snapshot", side_effect=mock_fetch):
            pages = await app.summary_pages(2026, force=True)
        self.assertGreaterEqual(len(pages), 1)
        for txt, _ in pages:
            self.assertLessEqual(len(txt), 4096)
        combined = "\n".join(txt for txt, _ in pages)
        for s in syms:
            self.assertIn(s, combined)
        self.assertIn("Market Status:", combined)
        self.assertIsNotNone(pages[-1][1])

    def test_resolved_ping_url(self):
        orig = app.SELF_PING_URL
        try:
            app.SELF_PING_URL = ""
            self.assertEqual(app._resolved_ping_url(), "")
            app.SELF_PING_URL = "https://tgpersonalbot.onrender.com/"
            self.assertEqual(app._resolved_ping_url(), "https://tgpersonalbot.onrender.com/health")
            app.SELF_PING_URL = "https://tgpersonalbot.onrender.com/health"
            self.assertEqual(app._resolved_ping_url(), "https://tgpersonalbot.onrender.com/health")
        finally:
            app.SELF_PING_URL = orig

    def test_logs_ui_redacts_bot_token(self):
        orig_tok = app.BOT_TOKEN
        try:
            app.BOT_TOKEN = "999999:SECRET_TOKEN_ABC"
            app._LOG_BUFFER.clear()
            app.logger.info("Polling https://api.telegram.org/bot999999:SECRET_TOKEN_ABC/getUpdates")
            text, kb = app.logs_ui()
            self.assertIn("Recent Bot Logs", text)
            self.assertIn("***", text)
            self.assertNotIn("SECRET_TOKEN_ABC", text)
            self.assertIn("cfg:logs", str(kb))
        finally:
            app.BOT_TOKEN = orig_tok

    def test_english_only_filters_hindi_and_foreign_text(self):
        self.assertFalse(app._is_english_text("ज्योती लैब्स शेयर प्राइस आज"))
        self.assertFalse(app._is_english_url("https://www.aajtak.in/business/stock/xyz"))
        self.assertTrue(app._is_english_text("Jyothy Labs completes Rs 147 crore buyback."))
        self.assertTrue(app._is_english_url("https://www.livemint.com/market/jyothy-labs"))

    def test_clean_sentence_strips_markdown_artifacts(self):
        raw = "## **ITC** announced __major__ deal with [Vahdam](https://example.com) and **expanded** retail."
        cleaned = app._clean_sentence(raw)
        self.assertNotIn("**", cleaned)
        self.assertNotIn("__", cleaned)
        self.assertNotIn("##", cleaned)
        self.assertNotIn("https://example.com", cleaned)
        self.assertIn("ITC announced major deal with Vahdam and expanded retail.", cleaned)

    def test_stock_detail_pages_fits_in_single_message(self):
        long_pt = "A" * 240 + "."
        items = [
            app.NewsItem(
                f"Article {i}",
                f"https://news.google.com/rss/articles/{i}",
                "Mint",
                "05 Dec",
                resolved_url=f"https://example.com/news/{i}?utm_source=gn",
                summary_points=[long_pt, long_pt, long_pt, long_pt],
            )
            for i in range(1, 7)
        ]
        app.SNAPSHOT_CACHE[1001] = {
            "TCS.NS": app.StockSnapshot("TCS.NS", "Tata Consultancy Services Limited", "NSE", 2546.0, 1.84, items)
        }
        pages = app.stock_detail_pages(1001, "TCS.NS")
        self.assertEqual(len(pages), 1)
        txt, kb = pages[0]
        self.assertLessEqual(len(txt), 4096)
        self.assertIsNotNone(kb)
        self.assertIn("https://example.com/news/1", txt)
        self.assertNotIn("utm_source", txt)

    def test_market_status_line(self):
        from datetime import datetime
        from zoneinfo import ZoneInfo

        ist = ZoneInfo("Asia/Kolkata")
        active = app._market_status_line(datetime(2026, 12, 4, 11, 0, tzinfo=ist))
        weekend = app._market_status_line(datetime(2026, 12, 5, 14, 15, tzinfo=ist))
        closed = app._market_status_line(datetime(2026, 12, 4, 18, 0, tzinfo=ist))
        self.assertIn("<u>ACTIVE</u>", active)
        self.assertIn("<u>HOLIDAY / CLOSED</u>", weekend)
        self.assertIn("<u>CLOSED</u>", closed)

    async def test_custom_func_and_cancel(self):
        ctx = MagicMock()
        ctx.args = ["arg_with_underscore"]
        ctx.bot.send_message = AsyncMock()
        upd, _ = _make_update(user_id=1001, text="/fun1 arg_with_underscore")
        await app.cmd_custom_func(upd, ctx)
        await asyncio.sleep(0.05)
        upd_cancel, (cancel_msg, _) = _make_update(user_id=1001, text="/cancel fun1")
        ctx_cancel = MagicMock()
        ctx_cancel.args = ["fun1"]
        await app.cmd_cancel(upd_cancel, ctx_cancel)
        await asyncio.sleep(0.05)
        self.assertIn("Cancelled", cancel_msg.reply_text.call_args.args[0])


if __name__ == "__main__":
    unittest.main()
