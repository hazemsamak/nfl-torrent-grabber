import json
import os
import tempfile
import unittest
from unittest.mock import MagicMock, patch
from bs4 import BeautifulSoup

from src.config import Config
from src.notifier import Notifier
from src.qbittorrent import QBittorrentClient
from src.scraper import PierScraper
from src.state import StateManager


class TestNFLGrabber(unittest.TestCase):

    def tearDown(self):
        from src.web import _service_context
        _service_context.clear()

    def test_state_manager(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            state_path = os.path.join(tmpdir, "state.json")
            mgr = StateManager(state_path)

            self.assertFalse(mgr.is_torrent_processed("https://720pier.ru/download/file.php?id=101"))
            self.assertEqual(mgr.get_processed_count(), 0)

            mgr.record_processed_torrent(
                torrent_id="https://720pier.ru/download/file.php?id=101",
                title="Kansas City Chiefs vs Denver Broncos",
                week="Week 5",
            )

            self.assertTrue(mgr.is_torrent_processed("https://720pier.ru/download/file.php?id=101"))
            self.assertEqual(mgr.get_processed_count(), 1)
            self.assertEqual(mgr.data["last_processed_week"], "Week 5")

            # Reload state from disk
            mgr_reloaded = StateManager(state_path)
            self.assertTrue(mgr_reloaded.is_torrent_processed("https://720pier.ru/download/file.php?id=101"))
            self.assertEqual(mgr_reloaded.get_processed_count(), 1)

    def test_scraper_find_latest_week(self):
        sample_html = """
        <html>
        <body>
            <div class="postbody">
                <div class="spoiler">
                    <strong>Week 1</strong>
                    <a href="viewtopic.php?t=1001">Match 1</a>
                </div>
                <div class="spoiler">
                    <strong>Week 4</strong>
                    <a href="viewtopic.php?t=1004">Match 4</a>
                </div>
                <div class="spoiler">
                    <strong>Week 5</strong>
                    <div class="content">
                        [100] <a href="viewtopic.php?t=5001">KC Chiefs @ Baltimore Ravens</a><br/>
                        [96] <a href="download/file.php?id=5002">Buffalo Bills @ Miami Dolphins</a><br/>
                        [85] <a href="download/file.php?id=5003">Detroit Lions @ Green Bay Packers</a><br/>
                    </div>
                </div>
                <div class="spoiler">
                    <strong>Week 2</strong>
                    <a href="viewtopic.php?t=1002">Match 2</a>
                </div>
            </div>
        </body>
        </html>
        """
        scraper = PierScraper(thread_url="https://720pier.ru/viewtopic.php?t=76272")
        soup = BeautifulSoup(sample_html, "lxml")
        week_title, week_elem = scraper.find_latest_week_section(soup)

        self.assertEqual(week_title, "Week 5")
        self.assertIn("KC Chiefs", week_elem.get_text())

    def test_scraper_extract_top_two_torrents_direct(self):
        sample_week_html = """
        <div class="spoiler">
            <strong>Week 5</strong>
            <div class="content">
                100 pts - <a href="download/file.php?id=5001">KC Chiefs vs Baltimore Ravens (1080p)</a><br/>
                96 pts - <a href="download/file.php?id=5002">Buffalo Bills vs Miami Dolphins</a><br/>
                85 pts - <a href="download/file.php?id=5003">Detroit Lions vs Green Bay Packers</a><br/>
                72 pts - <a href="download/file.php?id=5004">Philadelphia Eagles vs Dallas Cowboys</a><br/>
            </div>
        </div>
        """
        scraper = PierScraper(thread_url="https://720pier.ru/viewtopic.php?t=76272")
        soup = BeautifulSoup(sample_week_html, "lxml")
        top_links = scraper.extract_top_torrent_links(soup, limit=2)

        self.assertEqual(len(top_links), 2)
        self.assertIn("5001", top_links[0]["torrent_url"])
        self.assertIn("5002", top_links[1]["torrent_url"])
        self.assertEqual(top_links[0]["rating"], "100")
        self.assertEqual(top_links[1]["rating"], "96")

    def test_scraper_resolves_game_topic_page(self):
        sample_week_html = """
        <div class="spoiler">
            <strong>Week 5</strong>
            <div class="content">
                98 pts - <a href="viewtopic.php?t=9001">KC Chiefs vs Denver Broncos</a><br/>
                94 pts - <a href="download/file.php?id=9002">Buffalo Bills vs Jets</a><br/>
            </div>
        </div>
        """
        game_topic_html = """
        <html>
        <head><title>NFL Week 5 - KC Chiefs vs Denver Broncos 1080p</title></head>
        <body>
            <h2 class="topic-title">KC Chiefs vs Denver Broncos</h2>
            <div class="content">
                <a href="download/file.php?id=9999">Download 1080p 60fps Torrent</a>
            </div>
        </body>
        </html>
        """
        scraper = PierScraper(thread_url="https://720pier.ru/viewtopic.php?t=76272")

        # Mock the request to viewtopic.php?t=9001
        with patch.object(scraper.session, "get") as mock_get:
            mock_resp = MagicMock()
            mock_resp.status_code = 200
            mock_resp.text = game_topic_html
            mock_get.return_value = mock_resp

            soup = BeautifulSoup(sample_week_html, "lxml")
            top_links = scraper.extract_top_torrent_links(soup, limit=2)

            self.assertEqual(len(top_links), 2)
            self.assertIn("id=9999", top_links[0]["torrent_url"])
            self.assertEqual(top_links[0]["rating"], "98")
            self.assertEqual(top_links[0]["source"], "game_topic")

    def test_matches_favorite_team(self):
        scraper = PierScraper(thread_url="https://720pier.ru/viewtopic.php?t=76272")
        teams = ["Kansas City Chiefs", "KC", "Chiefs"]

        self.assertTrue(scraper.matches_favorite_team("Denver Broncos at Kansas City Chiefs", teams))
        self.assertTrue(scraper.matches_favorite_team("KC Chiefs vs Las Vegas Raiders", teams))
        self.assertTrue(scraper.matches_favorite_team("KC @ LAC", teams))
        self.assertTrue(scraper.matches_favorite_team("Kansas City at Miami", teams))
        self.assertTrue(scraper.matches_favorite_team("Chiefs vs Bills", teams))

        self.assertFalse(scraper.matches_favorite_team("Buffalo Bills at Los Angeles Rams", teams))
        self.assertFalse(scraper.matches_favorite_team("San Francisco 49ers at Seattle Seahawks", teams))
        self.assertFalse(scraper.matches_favorite_team("Philadelphia Eagles at Jacksonville Jaguars", teams))

    def test_scraper_extracts_favorite_team_outside_top_limit(self):
        sample_week_html = """
        <div class="spoiler">
            <strong>Week 4</strong>
            <div class="content">
                99 pts - <a href="download/file.php?id=4001">Dallas Cowboys at Houston Texans</a><br/>
                97 pts - <a href="download/file.php?id=4002">New England Patriots at Buffalo Bills</a><br/>
                97 pts - <a href="download/file.php?id=4003">Los Angeles Rams at Philadelphia Eagles</a><br/>
                94 pts - <a href="download/file.php?id=4004">Detroit Lions at Carolina Panthers</a><br/>
                93 pts - <a href="download/file.php?id=4005">Kansas City Chiefs at Las Vegas Raiders</a><br/>
                77 pts - <a href="download/file.php?id=4006">Jacksonville Jaguars at Cincinnati Bengals</a><br/>
            </div>
        </div>
        """
        scraper = PierScraper(thread_url="https://720pier.ru/viewtopic.php?t=76272")
        soup = BeautifulSoup(sample_week_html, "lxml")
        results = scraper.extract_top_torrent_links(
            soup,
            limit=2,
            favorite_teams=["Kansas City Chiefs", "KC", "Chiefs"],
        )

        # Should extract top 2 (4001, 4002) PLUS the favorite team match at #5 (4005) = 3 total
        self.assertEqual(len(results), 3)
        self.assertIn("4001", results[0]["torrent_url"])
        self.assertIn("4002", results[1]["torrent_url"])
        self.assertIn("4005", results[2]["torrent_url"])
        self.assertEqual(results[0]["selection_reason"], "top")
        self.assertEqual(results[1]["selection_reason"], "top")
        self.assertEqual(results[2]["selection_reason"], "favorite")
        self.assertTrue(results[2]["is_favorite_team"])

    def test_extract_top_torrent_links_limit_1_plus_favorite(self):
        sample_week_html = """
        <div class="spoiler">
            <summary>Week 08</summary>
            <div class="content">
                100 pts - <a href="download/file.php?id=4001">Tennessee Titans at Cincinnati Bengals</a><br/>
                91 pts - <a href="download/file.php?id=4002">Arizona Cardinals at Dallas Cowboys</a><br/>
                78 pts - <a href="download/file.php?id=4005">Kansas City Chiefs at Denver Broncos</a><br/>
            </div>
        </div>
        """
        scraper = PierScraper(thread_url="https://720pier.ru/viewtopic.php?t=76272")
        soup = BeautifulSoup(sample_week_html, "lxml")

        # When limit is 1, only top 1 (4001) PLUS favorite team (4005) should be extracted (2 total), skipping 4002
        results = scraper.extract_top_torrent_links(
            soup,
            limit=1,
            favorite_teams=["Kansas City Chiefs", "KC", "Chiefs"],
        )
        self.assertEqual(len(results), 2)
        self.assertIn("4001", results[0]["torrent_url"])
        self.assertEqual(results[0]["selection_reason"], "top")
        self.assertEqual(results[0]["rating"], "100")
        self.assertFalse(results[0]["is_favorite_team"])

        self.assertIn("4005", results[1]["torrent_url"])
        self.assertEqual(results[1]["selection_reason"], "favorite")
        self.assertEqual(results[1]["rating"], "78")
        self.assertTrue(results[1]["is_favorite_team"])

        # Also test default limit is 1
        default_results = scraper.extract_top_torrent_links(
            soup,
            favorite_teams=["Kansas City Chiefs", "KC", "Chiefs"],
        )
        self.assertEqual(len(default_results), 2)
        self.assertEqual(default_results[0]["torrent_url"], results[0]["torrent_url"])
        self.assertEqual(default_results[1]["torrent_url"], results[1]["torrent_url"])

    def test_notifier_formatting(self):
        notifier = Notifier(discord_webhook_url="https://discord.com/api/webhooks/mock")
        with patch("requests.post") as mock_post:
            mock_post.return_value.status_code = 204
            notifier.notify_torrents_added("Week 5", [
                {"title": "Chiefs vs Ravens", "rating": "100"},
                {"title": "Bills vs Dolphins", "rating": "96"},
            ])
            self.assertTrue(mock_post.called)
            call_kwargs = mock_post.call_args[1]
            self.assertIn("Chiefs vs Ravens", call_kwargs["json"]["content"])
            self.assertIn("[100/100]", call_kwargs["json"]["content"])

    def test_config_loader(self):
        config = Config.load()
        self.assertIsNotNone(config.pier_thread_url)
        self.assertIsNotNone(config.qbit_host)
        self.assertEqual(config.qbit_save_path, "/nfl")
        self.assertEqual(config.schedule_days, ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"])
        self.assertEqual(config.top_matches_days, ["Mon", "Tue", "Wed"])
        self.assertEqual(config.top_matches_limit, 1)
        self.assertEqual(config.schedule_times, ["09:00", "15:00", "21:00"])
        self.assertFalse(config.run_on_startup)
        self.assertIsInstance(config.check_interval_hours, float)

    def test_normalize_schedule_time(self):
        from src.config import normalize_schedule_time

        self.assertEqual(normalize_schedule_time("9 AM"), "09:00")
        self.assertEqual(normalize_schedule_time("9am"), "09:00")
        self.assertEqual(normalize_schedule_time("3 PM"), "15:00")
        self.assertEqual(normalize_schedule_time("3pm"), "15:00")
        self.assertEqual(normalize_schedule_time("9 PM"), "21:00")
        self.assertEqual(normalize_schedule_time("9pm"), "21:00")
        self.assertEqual(normalize_schedule_time("09:00"), "09:00")
        self.assertEqual(normalize_schedule_time("15:00"), "15:00")
        self.assertEqual(normalize_schedule_time("21:00"), "21:00")
        self.assertEqual(normalize_schedule_time("12 AM"), "00:00")
        self.assertEqual(normalize_schedule_time("12 PM"), "12:00")
        self.assertIsNone(normalize_schedule_time("invalid"))
        self.assertIsNone(normalize_schedule_time("25:00"))

    def test_is_scheduled_day(self):
        from datetime import datetime
        from src.main import is_scheduled_day

        active_days = ["Mon", "Tue", "Wed"]

        # Monday 2026-10-12
        self.assertTrue(is_scheduled_day(active_days, datetime(2026, 10, 12, 10, 0)))
        # Tuesday 2026-10-13
        self.assertTrue(is_scheduled_day(active_days, datetime(2026, 10, 13, 15, 30)))
        # Wednesday 2026-10-14
        self.assertTrue(is_scheduled_day(active_days, datetime(2026, 10, 14, 23, 59)))

        # Thursday 2026-10-15
        self.assertFalse(is_scheduled_day(active_days, datetime(2026, 10, 15, 8, 0)))
        # Friday 2026-10-16
        self.assertFalse(is_scheduled_day(active_days, datetime(2026, 10, 16, 12, 0)))
        # Saturday 2026-10-17
        self.assertFalse(is_scheduled_day(active_days, datetime(2026, 10, 17, 18, 0)))
        # Sunday 2026-10-18
        self.assertFalse(is_scheduled_day(active_days, datetime(2026, 10, 18, 20, 0)))

        # Empty / None means every day
        self.assertTrue(is_scheduled_day([], datetime(2026, 10, 15)))
        self.assertTrue(is_scheduled_day(None, datetime(2026, 10, 16)))

    def test_qbittorrent_client_save_path(self):
        from src.qbittorrent import QBittorrentClient
        client = QBittorrentClient(
            host="http://localhost:8080",
            username="admin",
            password="password",
            category="NFL",
            tags="720pier,thuuz",
            save_path="/nfl",
            auto_start=True,
        )
        mock_api = MagicMock()
        with patch.object(client, "get_client", return_value=mock_api):
            success = client.add_torrent_file(b"dummy_content", "match.torrent")
            self.assertTrue(success)
            mock_api.torrents_create_category.assert_called_once_with(name="NFL", save_path="/nfl")
            mock_api.torrents_add.assert_called_once_with(
                torrent_files={"match.torrent": b"dummy_content"},
                save_path="/nfl",
                category="NFL",
                tags="720pier,thuuz",
                is_paused=False,
            )

    def test_qbittorrent_client_api_key(self):
        from src.qbittorrent import QBittorrentClient
        client = QBittorrentClient(
            host="http://localhost:8080",
            api_key="qbt_test1234567890",
            category="NFL",
            save_path="/nfl",
        )
        with patch("qbittorrentapi.Client") as mock_client_cls:
            mock_instance = MagicMock()
            mock_instance.app.version = "v5.2.3"
            mock_instance.app.web_api_version = "2.15.1"
            mock_client_cls.return_value = mock_instance

            # Test get_client
            api = client.get_client()
            self.assertEqual(api, mock_instance)
            mock_client_cls.assert_called_once_with(
                host="http://localhost:8080",
                EXTRA_HEADERS={"Authorization": "Bearer qbt_test1234567890"},
                REQUESTS_ARGS={"timeout": (10, 30)},
            )
            # auth_log_in should NOT be called when using API key
            self.assertFalse(mock_instance.auth_log_in.called)

            # Test connection test
            self.assertTrue(client.test_connection())

    def test_format_match_name(self):
        from src.main import format_match_name
        t = {
            "matchup": "Buffalo Bills at Los Angeles Rams",
            "title": "NFL 2026-2027 / Week 05 / 12.10.2026 / Buffalo Bills @ Los Angeles Rams [Football, WEB-DL HD/720p/60fps, MKV/H.264, EN/ESPN]",
        }
        res = format_match_name("Week 5", t)
        self.assertEqual(res, "Week 05 - Buffalo Bills at Los Angeles Rams (2026)")

        # Test with @ in matchup
        t2 = {
            "matchup": "KC Chiefs @ Denver Broncos",
            "title": "NFL 2026-2027 / Week 01 / 08.09.2026 / KC Chiefs @ Denver Broncos [1080p]",
        }
        res2 = format_match_name("Week 1", t2)
        self.assertEqual(res2, "Week 01 - KC Chiefs at Denver Broncos (2026)")

    def test_qbittorrent_rename_content(self):
        from src.qbittorrent import QBittorrentClient
        client = QBittorrentClient(host="http://localhost:8080", api_key="qbt_test")
        mock_api = MagicMock()
        mock_file = MagicMock()
        mock_file.name = "NFL-2026-10-12.W05_BUF@LAR.mkv"
        mock_api.torrents_files.return_value = [mock_file]

        with patch.object(client, "get_client", return_value=mock_api):
            success = client.rename_torrent_content(
                torrent_hash="mock_hash_123",
                custom_name="Week 05 - Buffalo Bills at Los Angeles Rams (2026)",
            )
            self.assertTrue(success)
            mock_api.torrents_rename_file.assert_called_once_with(
                torrent_hash="mock_hash_123",
                old_path="NFL-2026-10-12.W05_BUF@LAR.mkv",
                new_path="Week 05 - Buffalo Bills at Los Angeles Rams (2026).mkv",
            )
            mock_api.torrents_rename.assert_called_once_with(
                torrent_hash="mock_hash_123",
                new_torrent_name="Week 05 - Buffalo Bills at Los Angeles Rams (2026)",
            )

    def test_qbittorrent_rename_content_retry_on_404(self):
        import qbittorrentapi
        from src.qbittorrent import QBittorrentClient
        client = QBittorrentClient(host="http://localhost:8080", api_key="qbt_test")
        mock_api = MagicMock()
        mock_file = MagicMock()
        mock_file.name = "NFL-2026-10-18.W06_ARI@LAR.mkv"

        # First call raises NotFound404Error (simulating qBittorrent asynchronous registration)
        # Second call returns the files list
        mock_api.torrents_files.side_effect = [
            qbittorrentapi.NotFound404Error("Torrent hash(es): mock_hash_456"),
            [mock_file],
        ]

        with patch.object(client, "get_client", return_value=mock_api):
            success = client.rename_torrent_content(
                torrent_hash="mock_hash_456",
                custom_name="Week 06 - Arizona Cardinals at Los Angeles Rams (2026)",
                max_retries=3,
                delay_seconds=0.01,
            )
            self.assertTrue(success)
            self.assertEqual(mock_api.torrents_files.call_count, 2)
            mock_api.torrents_rename_file.assert_called_once_with(
                torrent_hash="mock_hash_456",
                old_path="NFL-2026-10-18.W06_ARI@LAR.mkv",
                new_path="Week 06 - Arizona Cardinals at Los Angeles Rams (2026).mkv",
            )
            mock_api.torrents_rename.assert_called_once_with(
                torrent_hash="mock_hash_456",
                new_torrent_name="Week 06 - Arizona Cardinals at Los Angeles Rams (2026)",
            )

    def test_qbittorrent_rename_content_exhausts_retries(self):
        import qbittorrentapi
        from src.qbittorrent import QBittorrentClient
        client = QBittorrentClient(host="http://localhost:8080", api_key="qbt_test")
        mock_api = MagicMock()
        mock_api.torrents_files.side_effect = qbittorrentapi.NotFound404Error("Torrent hash(es): mock_hash_456")

        with patch.object(client, "get_client", return_value=mock_api):
            success = client.rename_torrent_content(
                torrent_hash="mock_hash_456",
                custom_name="Week 06 - Arizona Cardinals at Los Angeles Rams (2026)",
                max_retries=2,
                delay_seconds=0.01,
            )
            self.assertFalse(success)
            self.assertEqual(mock_api.torrents_files.call_count, 2)


    def test_notifier_error_discord_embed(self):
        notifier = Notifier(discord_webhook_url="https://discord.com/api/webhooks/mock")
        with patch("requests.post") as mock_post:
            mock_post.return_value.status_code = 204
            dispatched = notifier.notify_error(
                title="720pier Authentication Failure",
                details="HTTP 403 Forbidden: Session cookie has expired.",
                suggestion="Update PIER_COOKIE in .env.",
                context={"URL": "https://720pier.ru"},
            )
            self.assertTrue(dispatched)
            self.assertTrue(mock_post.called)
            payload = mock_post.call_args[1]["json"]
            self.assertIn("content", payload)
            self.assertIn("embeds", payload)
            embed = payload["embeds"][0]
            self.assertIn("720pier Authentication Failure", embed["title"])
            self.assertEqual(embed["color"], 15158332)
            self.assertEqual(embed["description"], "HTTP 403 Forbidden: Session cookie has expired.")
            field_names = [f["name"] for f in embed["fields"]]
            self.assertIn("URL", field_names)
            self.assertIn("💡 Recommended Action", field_names)

    def test_notifier_error_cooldown(self):
        notifier = Notifier(discord_webhook_url="https://discord.com/api/webhooks/mock", cooldown_seconds=60)
        with patch("requests.post") as mock_post:
            mock_post.return_value.status_code = 204
            # First send: should dispatch
            res1 = notifier.notify_error(title="Test Error", details="Details A")
            self.assertTrue(res1)
            self.assertEqual(mock_post.call_count, 1)

            # Second send within cooldown: should throttle
            res2 = notifier.notify_error(title="Test Error", details="Details A")
            self.assertFalse(res2)
            self.assertEqual(mock_post.call_count, 1)

            # Third send with force=True: should bypass cooldown
            res3 = notifier.notify_error(title="Test Error", details="Details A", force=True)
            self.assertTrue(res3)
            self.assertEqual(mock_post.call_count, 2)

    def test_execute_grabber_cycle_qbit_auth_failure(self):
        from src.main import execute_grabber_cycle
        import qbittorrentapi

        config = MagicMock()
        config.qbit_host = "http://192.168.1.100:8087"
        config.qbit_api_key = "bad_key"
        config.qbit_username = None
        config.qbit_password = None
        config.qbit_category = "NFL"
        config.qbit_tags = "720pier"
        config.qbit_save_path = "/nfl"
        config.qbit_auto_start = True

        state = MagicMock()
        notifier = MagicMock()

        with patch("src.main.QBittorrentClient") as mock_qbit_cls:
            mock_qbit_inst = MagicMock()
            mock_qbit_inst.api_key = "bad_key"
            mock_qbit_inst.get_client.side_effect = qbittorrentapi.LoginFailed("Invalid credentials")
            mock_qbit_cls.return_value = mock_qbit_inst

            result = execute_grabber_cycle(config, state, notifier, dry_run=False)
            self.assertEqual(result, 0)
            notifier.notify_error.assert_called_once()
            call_kwargs = notifier.notify_error.call_args[1]
            self.assertEqual(call_kwargs["title"], "qBittorrent Authentication Failure")
            self.assertIn("Host", call_kwargs["context"])

    def test_execute_grabber_cycle_qbit_connection_failure(self):
        from src.main import execute_grabber_cycle

        config = MagicMock()
        config.qbit_host = "http://192.168.1.100:8087"
        config.qbit_api_key = "qbt_key"

        state = MagicMock()
        notifier = MagicMock()

        with patch("src.main.QBittorrentClient") as mock_qbit_cls:
            mock_qbit_inst = MagicMock()
            mock_qbit_inst.api_key = "qbt_key"
            mock_qbit_inst.get_client.side_effect = Exception("Connection refused on port 8087")
            mock_qbit_cls.return_value = mock_qbit_inst

            result = execute_grabber_cycle(config, state, notifier, dry_run=False)
            self.assertEqual(result, 0)
            notifier.notify_error.assert_called_once()
            call_kwargs = notifier.notify_error.call_args[1]
            self.assertEqual(call_kwargs["title"], "qBittorrent Connection Failure")

    def test_execute_grabber_cycle_pier_auth_failure(self):
        from src.main import execute_grabber_cycle

        config = MagicMock()
        config.pier_thread_url = "https://720pier.ru/viewtopic.php?t=76272"
        state = MagicMock()
        notifier = MagicMock()

        with patch("src.main.PierScraper") as mock_scraper_cls, \
             patch("src.main.QBittorrentClient") as mock_qbit_cls:
            mock_scraper = MagicMock()
            mock_scraper.fetch_thread_html.side_effect = Exception("HTTP 403 Forbidden: Access denied")
            mock_scraper_cls.return_value = mock_scraper

            mock_qbit = MagicMock()
            mock_qbit.api_key = "key"
            mock_qbit_cls.return_value = mock_qbit

            result = execute_grabber_cycle(config, state, notifier, dry_run=False)
            self.assertEqual(result, 0)
            notifier.notify_error.assert_called_once()
            call_kwargs = notifier.notify_error.call_args[1]
            self.assertEqual(call_kwargs["title"], "720pier Authentication Failure")
            self.assertIn("PIER_COOKIE", call_kwargs["suggestion"])

    def test_execute_grabber_cycle_pier_connection_failure(self):
        from src.main import execute_grabber_cycle

        config = MagicMock()
        config.pier_thread_url = "https://720pier.ru/viewtopic.php?t=76272"
        state = MagicMock()
        notifier = MagicMock()

        with patch("src.main.PierScraper") as mock_scraper_cls, \
             patch("src.main.QBittorrentClient") as mock_qbit_cls:
            mock_scraper = MagicMock()
            mock_scraper.fetch_thread_html.side_effect = Exception("Failed to establish a new connection: [Errno 61] Connection refused")
            mock_scraper_cls.return_value = mock_scraper

            mock_qbit = MagicMock()
            mock_qbit.api_key = "key"
            mock_qbit_cls.return_value = mock_qbit

            result = execute_grabber_cycle(config, state, notifier, dry_run=False)
            self.assertEqual(result, 0)
            notifier.notify_error.assert_called_once()
            call_kwargs = notifier.notify_error.call_args[1]
            self.assertEqual(call_kwargs["title"], "720pier Connection Failure")

    def test_execute_grabber_cycle_torrent_download_failure(self):
        from src.main import execute_grabber_cycle

        config = MagicMock()
        config.pier_thread_url = "https://720pier.ru/viewtopic.php?t=76272"
        config.rename_torrent_files = False
        config.favorite_teams = None
        config.check_interval_hours = 6.0
        config.schedule_days = ["Mon", "Tue", "Wed"]

        state = MagicMock()
        state.is_torrent_processed.return_value = False
        notifier = MagicMock()

        with patch("src.main.PierScraper") as mock_scraper_cls, \
             patch("src.main.QBittorrentClient") as mock_qbit_cls:
            mock_scraper = MagicMock()
            mock_scraper.fetch_thread_html.return_value = "<html><body><div>Week 5</div></body></html>"
            mock_scraper.find_latest_week_section.return_value = ("Week 5", MagicMock())
            mock_scraper.extract_top_torrent_links.return_value = [
                {"title": "Match 1", "rating": "100", "torrent_url": "https://720pier.ru/download/file.php?id=101"}
            ]
            mock_scraper.download_torrent.side_effect = Exception("Connection reset by peer")
            mock_scraper_cls.return_value = mock_scraper

            mock_qbit = MagicMock()
            mock_qbit.api_key = "key"
            mock_qbit_cls.return_value = mock_qbit

            result = execute_grabber_cycle(config, state, notifier, dry_run=False)
            self.assertEqual(result, 0)
            notifier.notify_error.assert_called_once()
            call_kwargs = notifier.notify_error.call_args[1]
            self.assertEqual(call_kwargs["title"], "Torrent Download Failure")

    def test_execute_grabber_cycle_qbit_forwarding_failure(self):
        from src.main import execute_grabber_cycle

        config = MagicMock()
        config.pier_thread_url = "https://720pier.ru/viewtopic.php?t=76272"
        config.rename_torrent_files = False
        config.favorite_teams = None
        config.qbit_save_path = "/nfl"
        config.check_interval_hours = 6.0
        config.schedule_days = ["Mon", "Tue", "Wed"]

        state = MagicMock()
        state.is_torrent_processed.return_value = False
        notifier = MagicMock()

        with patch("src.main.PierScraper") as mock_scraper_cls, \
             patch("src.main.QBittorrentClient") as mock_qbit_cls:
            mock_scraper = MagicMock()
            mock_scraper.fetch_thread_html.return_value = "<html><body><div>Week 5</div></body></html>"
            mock_scraper.find_latest_week_section.return_value = ("Week 5", MagicMock())
            mock_scraper.extract_top_torrent_links.return_value = [
                {"title": "Match 1", "rating": "100", "torrent_url": "https://720pier.ru/download/file.php?id=101"}
            ]
            mock_scraper.download_torrent.return_value = (b"dummy_bytes", "Match1.torrent")
            mock_scraper_cls.return_value = mock_scraper

            mock_qbit = MagicMock()
            mock_qbit.api_key = "key"
            mock_qbit.add_torrent_file.return_value = False  # qBittorrent rejects
            mock_qbit_cls.return_value = mock_qbit

            result = execute_grabber_cycle(config, state, notifier, dry_run=False)
            self.assertEqual(result, 0)
            notifier.notify_error.assert_called_once()
            call_kwargs = notifier.notify_error.call_args[1]
            self.assertEqual(call_kwargs["title"], "qBittorrent Forwarding Failure")


    def test_database_manager_operations(self):
        from src.database import DatabaseManager

        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "test.db")
            db = DatabaseManager(db_path=db_path, legacy_json_path=None)

            self.assertFalse(db.is_torrent_processed("https://720pier.ru/download/101"))
            self.assertEqual(db.get_processed_count(), 0)

            # Insert new record
            inserted = db.record_processed_torrent(
                torrent_id="https://720pier.ru/download/101",
                title="Kansas City Chiefs at Denver Broncos",
                week="Week 5",
                rating="98",
            )
            self.assertTrue(inserted)
            self.assertTrue(db.is_torrent_processed("https://720pier.ru/download/101"))
            self.assertEqual(db.get_processed_count(), 1)
            self.assertEqual(db.get_last_processed_week(), "Week 5")

            # Duplicate insert should return False and not increment count
            duplicate = db.record_processed_torrent(
                torrent_id="https://720pier.ru/download/101",
                title="Kansas City Chiefs at Denver Broncos",
                week="Week 5",
            )
            self.assertFalse(duplicate)
            self.assertEqual(db.get_processed_count(), 1)

            # Insert another record without rating
            db.record_processed_torrent(
                torrent_id="https://720pier.ru/download/102",
                title="LAC at KC",
                week="Week 6",
                rating=None,
            )
            records = {r["torrent_url"]: r for r in db.get_processed_torrents()}
            self.assertIsNone(records["https://720pier.ru/download/102"]["rating"])

            # Test update_torrent_rating
            updated = db.update_torrent_rating("https://720pier.ru/download/102", "29")
            self.assertTrue(updated)
            records = {r["torrent_url"]: r for r in db.get_processed_torrents()}
            self.assertEqual(records["https://720pier.ru/download/102"]["rating"], "29")

            # Duplicate insert with rating backfill
            db.record_processed_torrent(
                torrent_id="https://720pier.ru/download/103",
                title="ARI at LAR",
                week="Week 6",
            )
            # Duplicate call passes rating="100"
            res = db.record_processed_torrent(
                torrent_id="https://720pier.ru/download/103",
                title="ARI at LAR",
                week="Week 6",
                rating="100",
            )
            self.assertFalse(res)
            records = {r["torrent_url"]: r for r in db.get_processed_torrents()}
            self.assertEqual(records["https://720pier.ru/download/103"]["rating"], "100")

            db.close()

    def test_database_manager_migration_from_json(self):
        from src.database import DatabaseManager

        with tempfile.TemporaryDirectory() as tmpdir:
            json_path = os.path.join(tmpdir, "state.json")
            db_path = os.path.join(tmpdir, "migrated.db")

            # Create existing legacy state.json
            legacy_content = {
                "last_processed_week": "Week 4",
                "last_run_timestamp": "2026-10-10T12:00:00Z",
                "processed_torrents": [
                    {
                        "id": "https://720pier.ru/download/201",
                        "title": "Match 1",
                        "week": "Week 4",
                        "added_at": "2026-10-10T12:00:00Z",
                    },
                    {
                        "id": "https://720pier.ru/download/202",
                        "title": "Match 2",
                        "week": "Week 4",
                        "added_at": "2026-10-10T12:00:00Z",
                    },
                ],
            }
            with open(json_path, "w", encoding="utf-8") as f:
                json.dump(legacy_content, f)

            # Initialize DatabaseManager pointing to this legacy json
            db = DatabaseManager(db_path=db_path, legacy_json_path=json_path)

            self.assertEqual(db.get_processed_count(), 2)
            self.assertTrue(db.is_torrent_processed("https://720pier.ru/download/201"))
            self.assertTrue(db.is_torrent_processed("https://720pier.ru/download/202"))
            self.assertEqual(db.get_last_processed_week(), "Week 4")

            # Verify backup file created
            bak_path = f"{json_path}.bak"
            self.assertTrue(os.path.exists(bak_path))

            db.close()

    def test_database_manager_run_history(self):
        from src.database import DatabaseManager

        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "history.db")
            db = DatabaseManager(db_path=db_path, legacy_json_path=None)

            run_id = db.record_run_start(week_title="Week 5")
            self.assertIsInstance(run_id, int)

            db.record_run_completion(
                run_id=run_id,
                status="SUCCESS",
                week_title="Week 5",
                torrents_added_count=2,
                next_run_at="2026-10-19T06:00:00",
            )

            runs = db.get_recent_runs(limit=5)
            self.assertEqual(len(runs), 1)
            self.assertEqual(runs[0]["id"], run_id)
            self.assertEqual(runs[0]["status"], "SUCCESS")
            self.assertEqual(runs[0]["torrents_added_count"], 2)
            self.assertEqual(runs[0]["next_run_at"], "2026-10-19T06:00:00")
            self.assertEqual(db.get_next_run_at(), "2026-10-19T06:00:00")

            db.close()

    def test_database_manager_delete_and_list(self):
        from src.database import DatabaseManager

        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "delete_test.db")
            db = DatabaseManager(db_path=db_path, legacy_json_path=None)

            db.record_processed_torrent("https://720pier.ru/download/1", "Match 1", "Week 1", "95")
            db.record_processed_torrent("https://720pier.ru/download/2", "Match 2", "Week 1", "90")
            db.record_processed_torrent("https://720pier.ru/download/3", "Match 3", "Week 2", "88")

            torrents = db.get_processed_torrents()
            self.assertEqual(len(torrents), 3)

            # Delete by torrent URL
            del_url = db.delete_processed_torrent("https://720pier.ru/download/1")
            self.assertTrue(del_url)
            self.assertFalse(db.is_torrent_processed("https://720pier.ru/download/1"))
            self.assertEqual(len(db.get_processed_torrents()), 2)

            # Delete by ID
            remaining = db.get_processed_torrents()
            target_id = remaining[0]["id"]
            del_id = db.delete_processed_torrent(str(target_id))
            self.assertTrue(del_id)
            self.assertEqual(len(db.get_processed_torrents()), 1)

            # Non-existent delete
            del_none = db.delete_processed_torrent("https://720pier.ru/download/999")
            self.assertFalse(del_none)

            db.close()

    def test_notifier_send_test_notification(self):
        from src.notifier import Notifier

        # Unconfigured notifier
        unconfigured = Notifier()
        results = unconfigured.send_test_notification()
        self.assertEqual(results["discord"], "Not configured")
        self.assertEqual(results["telegram"], "Not configured")

        # Configured notifier with mock
        configured = Notifier(
            discord_webhook_url="https://discord.com/api/webhooks/mock",
            telegram_bot_token="tok",
            telegram_chat_id="123",
        )
        with patch.object(configured, "send_discord", return_value=True), \
             patch.object(configured, "send_telegram", return_value=True):
            res = configured.send_test_notification()
            self.assertTrue(res["discord"])
            self.assertTrue(res["telegram"])

    def test_web_coordinator_locking_and_trigger(self):
        from src.web import run_cycle_synchronized, trigger_cycle_async, _service_context, _cycle_lock

        mock_runner = MagicMock()
        _service_context["cycle_runner"] = mock_runner

        # Normal run
        success, msg = run_cycle_synchronized(dry_run=True, caller="test")
        self.assertTrue(success)
        mock_runner.assert_called_once_with(dry_run=True, favorite_only=None)

        # Verify collision lock
        with _cycle_lock:
            # While lock is held, new triggers should fail with 409-style message
            fail_sync, fail_msg = run_cycle_synchronized(dry_run=False, caller="test2")
            self.assertFalse(fail_sync)
            self.assertIn("already in progress", fail_msg)

            fail_async, async_msg = trigger_cycle_async(dry_run=False)
            self.assertFalse(fail_async)
            self.assertIn("already in progress", async_msg)

    def test_calculate_next_run_time(self):
        from datetime import datetime
        from src.main import calculate_next_run_time

        allowed_days = ["Mon", "Tue", "Wed"]
        schedule_times = ["09:00", "15:00", "21:00"]

        # Wednesday 15:31:56 -> Wed 21:00
        t_wed_mid = datetime(2026, 10, 21, 15, 31, 56)
        next_wed = calculate_next_run_time(allowed_days, schedule_times=schedule_times, current_dt=t_wed_mid)
        self.assertEqual(next_wed, datetime(2026, 10, 21, 21, 0, 0))

        # Wednesday 21:00:01 -> Next allowed day is Monday 09:00
        t_wed_late = datetime(2026, 10, 21, 21, 0, 1)
        next_mon = calculate_next_run_time(allowed_days, schedule_times=schedule_times, current_dt=t_wed_late)
        self.assertEqual(next_mon, datetime(2026, 10, 26, 9, 0, 0))

        # Sunday 14:00 (non-active day) -> Monday 09:00
        t_sun = datetime(2026, 10, 25, 14, 0, 0)
        next_from_sun = calculate_next_run_time(allowed_days, schedule_times=schedule_times, current_dt=t_sun)
        self.assertEqual(next_from_sun, datetime(2026, 10, 26, 9, 0, 0))

        # Monday 08:30 -> Monday 09:00
        t_mon_early = datetime(2026, 10, 26, 8, 30, 0)
        next_mon_early = calculate_next_run_time(allowed_days, schedule_times=schedule_times, current_dt=t_mon_early)
        self.assertEqual(next_mon_early, datetime(2026, 10, 26, 9, 0, 0))

        # Monday 10:00 -> Monday 15:00
        t_mon_mid = datetime(2026, 10, 26, 10, 0, 0)
        next_mon_afternoon = calculate_next_run_time(allowed_days, schedule_times=schedule_times, current_dt=t_mon_mid)
        self.assertEqual(next_mon_afternoon, datetime(2026, 10, 26, 15, 0, 0))

        # No day restrictions -> next tick directly (e.g. Wednesday 21:05 -> Thursday 09:00)
        next_daily = calculate_next_run_time([], schedule_times=schedule_times, current_dt=t_wed_late)
        self.assertEqual(next_daily, datetime(2026, 10, 22, 9, 0, 0))

        # Fallback interval mode (no schedule_times provided):
        # Monday 10:00 with 6 hour interval -> Monday 16:00
        t1 = datetime(2026, 10, 12, 10, 0, 0)
        next1 = calculate_next_run_time(allowed_days, 6.0, current_dt=t1)
        self.assertEqual(next1, datetime(2026, 10, 12, 16, 0, 0))

        # Wednesday 20:00 with 6 hour interval -> Thu 02:00 (skip) -> Thu 08:00 (skip) ... -> Mon 02:00
        t2 = datetime(2026, 10, 14, 20, 0, 0)
        next2 = calculate_next_run_time(allowed_days, 6.0, current_dt=t2)
        self.assertEqual(next2.strftime("%A"), "Monday")
        self.assertEqual(next2, datetime(2026, 10, 19, 2, 0, 0))

        # No day restrictions with interval -> next tick directly
        next_any = calculate_next_run_time([], 6.0, current_dt=t2)
        self.assertEqual(next_any, datetime(2026, 10, 15, 2, 0, 0))

    def test_format_relative_time(self):
        from datetime import datetime, timedelta
        from src.main import format_relative_time

        base = datetime(2026, 10, 14, 12, 0, 0)

        # 30 minutes ahead
        t1 = base + timedelta(minutes=30)
        self.assertEqual(format_relative_time(t1, base_dt=base), "in 30 minutes")

        # 4 hours ahead
        t2 = base + timedelta(hours=4)
        self.assertEqual(format_relative_time(t2, base_dt=base), "in 4 hours")

        # 2 days, 3 hours ahead
        t3 = base + timedelta(days=2, hours=3)
        self.assertEqual(format_relative_time(t3, base_dt=base), "in 2 days, 3 hours")

    def test_scraper_extract_favorite_only(self):
        sample_week_html = """
        <div class="spoiler">
            <strong>Week 6</strong>
            <div class="content">
                100 pts - <a href="download/file.php?id=6001">Baltimore Ravens vs Buffalo Bills</a><br/>
                96 pts - <a href="download/file.php?id=6002">Philadelphia Eagles vs Dallas Cowboys</a><br/>
                92 pts - <a href="download/file.php?id=6003">Detroit Lions vs Green Bay Packers</a><br/>
                88 pts - <a href="download/file.php?id=6004">Kansas City Chiefs vs Denver Broncos</a><br/>
            </div>
        </div>
        """
        scraper = PierScraper(thread_url="https://720pier.ru/viewtopic.php?t=76272")
        soup = BeautifulSoup(sample_week_html, "lxml")

        # When favorite_only is True, top matches should be ignored and only Chiefs should be extracted
        fav_links = scraper.extract_top_torrent_links(
            soup,
            limit=2,
            favorite_teams=["Kansas City Chiefs", "KC", "Chiefs"],
            favorite_only=True,
        )
        self.assertEqual(len(fav_links), 1)
        self.assertIn("6004", fav_links[0]["torrent_url"])
        self.assertEqual(fav_links[0]["rating"], "88")
        self.assertTrue(fav_links[0]["is_favorite_team"])

        # When favorite_only is False, top 2 matches (6001, 6002) + favorite team (6004) should be extracted
        all_links = scraper.extract_top_torrent_links(
            soup,
            limit=2,
            favorite_teams=["Kansas City Chiefs", "KC", "Chiefs"],
            favorite_only=False,
        )
        self.assertEqual(len(all_links), 3)

    def test_web_ui_template_and_status_api(self):
        from src.web import HTML_TEMPLATE, LogRequestHandler
        import io

        # 1. Verify HTML template has no Live Logs tab or log stream
        self.assertNotIn("data-tab=\"tab-logs\"", HTML_TEMPLATE)
        self.assertNotIn("id=\"log-stream\"", HTML_TEMPLATE)
        self.assertNotIn("id=\"tab-logs\"", HTML_TEMPLATE)

        # 2. Verify Grabbed Matches is active and default view
        self.assertIn("data-tab=\"tab-matches\"", HTML_TEMPLATE)
        self.assertNotIn("data-tab=\"tab-history\"", HTML_TEMPLATE)
        self.assertIn("tab-pane active\" id=\"tab-matches\"", HTML_TEMPLATE)

        # 3. Test HTTP handler status endpoint
        class DummyRequest:
            def makefile(self, *args, **kwargs):
                return io.BytesIO(b"")

        handler = LogRequestHandler.__new__(LogRequestHandler)
        handler.rfile = io.BytesIO()
        handler.wfile = io.BytesIO()
        handler.headers = {}
        handler.command = "GET"
        handler.requestline = "GET /api/status HTTP/1.1"
        handler.request_version = "HTTP/1.1"

        # Test /api/status
        handler.path = "/api/status"
        handler.do_GET()
        output = handler.wfile.getvalue().decode("utf-8")
        self.assertIn("200 OK", output)
        self.assertIn('"status":', output)
        self.assertIn('"total_torrents":', output)

        # Test /logs informational message
        handler.wfile = io.BytesIO()
        handler.path = "/logs"
        handler.requestline = "GET /logs HTTP/1.1"
        handler.do_GET()
        logs_output = handler.wfile.getvalue().decode("utf-8")
        self.assertIn("200 OK", logs_output)
        self.assertIn("docker logs", logs_output)

        # 4. Verify new tabs exist in HTML_TEMPLATE
        self.assertIn("data-tab=\"tab-browser\"", HTML_TEMPLATE)
        self.assertIn("data-tab=\"tab-settings\"", HTML_TEMPLATE)
        self.assertIn("id=\"tab-browser\"", HTML_TEMPLATE)
        self.assertIn("id=\"tab-settings\"", HTML_TEMPLATE)

    def test_database_is_match_or_url_processed(self):
        from src.database import DatabaseManager

        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "test_match_search.db")
            db = DatabaseManager(db_path=db_path)

            # Record a match with full release title
            db.record_processed_torrent(
                torrent_id="https://720pier.ru/download/torrent?id=12345",
                title="NFL 2026-2027 / Week 08 / 01.11.2026 / Tennessee Titans @ Cincinnati Bengals [Football, WEB-DL HD/1080p/60fps, MKV/H.264, EN/CBS]",
                week="Week 8",
                rating="100",
            )

            # 1. Match by exact torrent URL
            self.assertTrue(db.is_match_or_url_processed("https://720pier.ru/download/torrent?id=12345"))

            # 2. Match by matchup team names with topic URL
            self.assertTrue(db.is_match_or_url_processed(
                url="https://720pier.ru/viewtopic.php?t=99999",
                matchup="Tennessee Titans at Cincinnati Bengals",
                week="Week 8",
            ))

            # 3. Match with 'vs' instead of 'at'
            self.assertTrue(db.is_match_or_url_processed(
                url="https://720pier.ru/viewtopic.php?t=88888",
                matchup="Tennessee Titans vs Cincinnati Bengals",
                week="Week 8",
            ))

            # 4. Non-matching teams
            self.assertFalse(db.is_match_or_url_processed(
                url="https://720pier.ru/viewtopic.php?t=77777",
                matchup="Green Bay Packers at Chicago Bears",
                week="Week 8",
            ))

    def test_config_update_env_and_masked_settings(self):
        from src.config import Config, update_env_file, get_masked_settings

        with tempfile.TemporaryDirectory() as tmpdir:
            env_file = os.path.join(tmpdir, ".env")
            initial_content = """# Comment line
PIER_USERNAME=original_user
PIER_PASSWORD=secret_password_123
TOP_MATCHES_LIMIT=1
FAVORITE_TEAMS=Chiefs
"""
            with open(env_file, "w", encoding="utf-8") as f:
                f.write(initial_content)

            # Test 1: Update with masked password should NOT overwrite the secret
            updates = {
                "PIER_USERNAME": "new_user",
                "PIER_PASSWORD": "********",  # Masked!
                "TOP_MATCHES_LIMIT": "2",
                "SCHEDULE_TIMES": "10:00,16:00",
            }
            success = update_env_file(updates, env_path=env_file)
            self.assertTrue(success)

            with open(env_file, "r", encoding="utf-8") as f:
                updated_content = f.read()

            self.assertIn("PIER_USERNAME=new_user", updated_content)
            self.assertIn("PIER_PASSWORD=secret_password_123", updated_content)  # Kept!
            self.assertIn("TOP_MATCHES_LIMIT=2", updated_content)
            self.assertIn("SCHEDULE_TIMES=10:00,16:00", updated_content)

            # Test 2: Masked settings serialization
            cfg = Config.load(env_path=env_file)
            masked = get_masked_settings(cfg)
            self.assertEqual(masked["pier_username"], "new_user")
            self.assertEqual(masked["pier_password"], "********")
            self.assertTrue(masked["has_pier_password"])
            self.assertEqual(masked["top_matches_limit"], 2)

    def test_web_basic_auth(self):
        from src.web import LogRequestHandler, _service_context
        import io
        import base64

        handler = LogRequestHandler.__new__(LogRequestHandler)
        handler.requestline = "GET / HTTP/1.1"
        handler.request_version = "HTTP/1.1"
        handler.command = "GET"
        handler.rfile = io.BytesIO()
        handler.wfile = io.BytesIO()
        handler.headers = {}

        # 1. No credentials configured -> check_auth() is True
        mock_cfg = MagicMock()
        mock_cfg.web_username = None
        mock_cfg.web_password = None
        _service_context["config"] = mock_cfg
        self.assertTrue(handler.check_auth())

        # 2. Credentials configured but no header -> check_auth() is False and sends 401
        mock_cfg.web_username = "admin"
        mock_cfg.web_password = "supersecretpassword"
        handler.wfile = io.BytesIO()
        handler.headers = {}
        self.assertFalse(handler.check_auth())
        output = handler.wfile.getvalue().decode("utf-8")
        self.assertIn("401 Unauthorized", output)
        self.assertIn("WWW-Authenticate: Basic", output)

        # 3. Invalid credentials -> check_auth() is False and sends 401
        bad_auth = base64.b64encode(b"admin:wrongpassword").decode("utf-8")
        handler.wfile = io.BytesIO()
        handler.headers = {"Authorization": f"Basic {bad_auth}"}
        self.assertFalse(handler.check_auth())

        # 4. Valid credentials -> check_auth() is True
        good_auth = base64.b64encode(b"admin:supersecretpassword").decode("utf-8")
        handler.wfile = io.BytesIO()
        handler.headers = {"Authorization": f"Basic {good_auth}"}
        self.assertTrue(handler.check_auth())

    def test_web_matches_and_settings_endpoints(self):
        from src.web import LogRequestHandler, _service_context, update_cached_matches
        from src.config import Config
        import io
        import json

        cfg = Config(
            pier_thread_url="https://720pier.ru/viewtopic.php?t=76272",
            pier_username=None,
            pier_password=None,
            pier_cookie=None,
            quality_preference="720p",
            favorite_teams=["KC"],
            qbit_host="http://localhost:8080",
            qbit_api_key=None,
            qbit_username="admin",
            qbit_password="password",
            qbit_category="NFL",
            qbit_tags="720pier",
            qbit_save_path="/nfl",
            qbit_auto_start=True,
            rename_torrent_files=True,
            check_interval_hours=6,
            schedule_days=["mon"],
            top_matches_days=["tue"],
            top_matches_limit=1,
            schedule_times=["08:00"],
            run_on_startup=True,
            state_file_path="data/state.json",
            db_path="data/nfl_grabber.db",
            discord_webhook_url=None,
            telegram_bot_token=None,
            telegram_chat_id=None,
            proxy_url=None,
            web_port=5020,
            web_enabled=True,
            web_username=None,
            web_password=None,
        )
        _service_context["config"] = cfg

        update_cached_matches("Week 8", [
            {"title": "Titans at Bengals", "rating": "100", "url": "https://720pier.ru/1", "is_grabbed": False, "is_favorite": False},
            {"title": "Chiefs at Broncos", "rating": "78", "url": "https://720pier.ru/2", "is_grabbed": True, "is_favorite": True},
        ])

        handler = LogRequestHandler.__new__(LogRequestHandler)
        handler.requestline = "GET /api/matches HTTP/1.1"
        handler.request_version = "HTTP/1.1"
        handler.command = "GET"
        handler.rfile = io.BytesIO()
        handler.wfile = io.BytesIO()
        handler.headers = {}

        # 1. Test GET /api/matches
        handler.path = "/api/matches"
        handler.do_GET()
        res_text = handler.wfile.getvalue().decode("utf-8")
        self.assertIn("200 OK", res_text)
        self.assertIn("Titans at Bengals", res_text)
        self.assertIn('"count": 2', res_text)

        # 2. Test GET /api/settings
        handler.wfile = io.BytesIO()
        handler.requestline = "GET /api/settings HTTP/1.1"
        handler.path = "/api/settings"
        handler.do_GET()
        settings_text = handler.wfile.getvalue().decode("utf-8")
        self.assertIn("200 OK", settings_text)
        self.assertIn('"settings":', settings_text)

        # 3. Test POST /api/matches/download validation
        handler.wfile = io.BytesIO()
        handler.rfile = io.BytesIO(b"{}")
        handler.headers = {"Content-Length": "2"}
        handler.requestline = "POST /api/matches/download HTTP/1.1"
        handler.path = "/api/matches/download"
        handler.do_POST()
        dl_res = handler.wfile.getvalue().decode("utf-8")
        self.assertIn("400 Bad Request", dl_res)

        # 4. Test POST /api/settings validation (empty)
        handler.wfile = io.BytesIO()
        handler.rfile = io.BytesIO(b"{}")
        handler.headers = {"Content-Length": "2"}
        handler.requestline = "POST /api/settings HTTP/1.1"
        handler.path = "/api/settings"
        handler.do_POST()
        cfg_res = handler.wfile.getvalue().decode("utf-8")
        self.assertIn("400 Bad Request", cfg_res)

    def test_web_manual_match_download(self):
        from src.web import download_single_match, _service_context

        mock_cfg = MagicMock()
        mock_cfg.pier_thread_url = "https://720pier.ru/viewtopic.php?t=76272"
        mock_cfg.rename_torrent_files = True
        mock_cfg.favorite_teams = ["Chiefs"]
        mock_cfg.qbit_save_path = "/nfl"

        mock_state = MagicMock()
        mock_notifier = MagicMock()

        _service_context["config"] = mock_cfg
        _service_context["state"] = mock_state
        _service_context["notifier"] = mock_notifier

        with patch("src.scraper.PierScraper.download_torrent") as mock_dl, \
             patch("src.scraper.PierScraper._extract_torrent_from_game_topic") as mock_extract, \
             patch("src.qbittorrent.QBittorrentClient.add_torrent_file") as mock_add:

            mock_extract.return_value = {
                "title": "Tennessee Titans at Cincinnati Bengals",
                "torrent_url": "https://720pier.ru/download/file.php?id=9999",
            }
            mock_dl.return_value = (b"fake_torrent_bytes", "titans.torrent")
            mock_add.return_value = True

            success, msg = download_single_match(
                url="https://720pier.ru/viewtopic.php?t=55555",
                title="Tennessee Titans at Cincinnati Bengals",
                rating="100",
                week="Week 8",
            )

            self.assertTrue(success)
            self.assertIn("Successfully pushed", msg)
            mock_dl.assert_called_once()
            mock_add.assert_called_once()
            mock_state.record_processed_torrent.assert_called_once()
            mock_notifier.notify_torrents_added.assert_called_once()

    def test_web_static_logos_endpoint(self):
        from src.web import LogRequestHandler, get_team_logo, _LOGO_CACHE
        import io

        # 1. Verify all 33 logos are loaded in cache
        self.assertGreaterEqual(len(_LOGO_CACHE), 33)
        self.assertIn("kc.png", _LOGO_CACHE)
        self.assertIn("nfl.png", _LOGO_CACHE)

        # 2. Test get_team_logo helper
        kc_data, kc_etag = get_team_logo("kc.png")
        self.assertIsNotNone(kc_data)
        self.assertTrue(kc_data.startswith(b"\x89PNG\r\n\x1a\n"))
        self.assertTrue(kc_etag.startswith('"') and kc_etag.endswith('"'))

        handler = LogRequestHandler.__new__(LogRequestHandler)
        handler.request_version = "HTTP/1.1"
        handler.command = "GET"
        handler.rfile = io.BytesIO()

        # 3. Test GET /static/logos/kc.png -> 200 OK with caching headers
        handler.wfile = io.BytesIO()
        handler.headers = {}
        handler.path = "/static/logos/kc.png"
        handler.requestline = "GET /static/logos/kc.png HTTP/1.1"
        handler.do_GET()

        res_val = handler.wfile.getvalue()
        self.assertIn(b"200 OK", res_val)
        self.assertIn(b"Content-Type: image/png", res_val)
        self.assertIn(b"Cache-Control: public, max-age=31536000, immutable", res_val)
        self.assertIn(f"ETag: {kc_etag}".encode(), res_val)

        # 4. Test conditional GET with matching ETag -> 304 Not Modified
        handler.wfile = io.BytesIO()
        handler.headers = {"If-None-Match": kc_etag}
        handler.do_GET()
        res_304 = handler.wfile.getvalue()
        self.assertIn(b"304 Not Modified", res_304)

        # 5. Test alias route /logos/nfl.png
        handler.wfile = io.BytesIO()
        handler.headers = {}
        handler.path = "/logos/nfl.png"
        handler.requestline = "GET /logos/nfl.png HTTP/1.1"
        handler.do_GET()
        res_alias = handler.wfile.getvalue()
        self.assertIn(b"200 OK", res_alias)
        self.assertIn(b"Content-Type: image/png", res_alias)

        # 6. Test /favicon.ico serves NFL shield
        handler.wfile = io.BytesIO()
        handler.headers = {}
        handler.path = "/favicon.ico"
        handler.requestline = "GET /favicon.ico HTTP/1.1"
        handler.do_GET()
        res_fav = handler.wfile.getvalue()
        self.assertIn(b"200 OK", res_fav)

        # 7. Non-existent file returns 404
        handler.wfile = io.BytesIO()
        handler.headers = {}
        handler.path = "/static/logos/not_a_team_logo_xyz.txt"
        handler.requestline = "GET /static/logos/not_a_team_logo_xyz.txt HTTP/1.1"
        handler.do_GET()
        res_404 = handler.wfile.getvalue()
        self.assertIn(b"404 Not Found", res_404)

    def test_download_torrent_validates_bencoded_payload(self):
        from src.scraper import PierScraper
        scraper = PierScraper()

        # 1. Topic URL rejection
        with self.assertRaises(ValueError) as ctx:
            scraper.download_torrent("https://720pier.ru/viewtopic.php?t=12345")
        self.assertIn("forum topic page URL", str(ctx.exception))

        # 2. HTML payload rejection
        with patch.object(scraper.session, "get") as mock_get:
            mock_resp = MagicMock()
            mock_resp.status_code = 200
            mock_resp.content = b"<!DOCTYPE html><html><body>Login required</body></html>"
            mock_resp.headers = {"Content-Disposition": 'attachment; filename="test.torrent"'}
            mock_get.return_value = mock_resp

            with self.assertRaises(ValueError) as ctx:
                scraper.download_torrent("https://720pier.ru/download/file.php?id=999")
            self.assertIn("HTML webpage", str(ctx.exception))
            self.assertIn("PIER_COOKIE", str(ctx.exception))

        # 3. Valid bencoded payload passes
        with patch.object(scraper.session, "get") as mock_get:
            mock_resp = MagicMock()
            mock_resp.status_code = 200
            mock_resp.content = b"d8:announce27:http://tracker.example.com4:infod4:name4:testee"
            mock_resp.headers = {"Content-Disposition": 'attachment; filename="valid.torrent"'}
            mock_get.return_value = mock_resp

            payload, fn = scraper.download_torrent("https://720pier.ru/download/file.php?id=999")
            self.assertTrue(payload.startswith(b"d"))
            self.assertEqual(fn, "valid.torrent")

    def test_extract_top_torrent_links_skips_topics_without_attachment(self):
        from src.scraper import PierScraper
        from bs4 import BeautifulSoup

        sample_week_html = """
        <div class="spoiler">
            <strong>Week 10</strong>
            <div class="content">
                16 pts - <a href="viewtopic.php?t=77850">Kansas City Chiefs at Atlanta Falcons</a><br/>
                90 pts - <a href="download/file.php?id=9002">Buffalo Bills vs Jets</a><br/>
            </div>
        </div>
        """
        scraper = PierScraper(thread_url="https://720pier.ru/viewtopic.php?t=76272")

        # Mock the request to viewtopic.php?t=77850 to return HTML without any torrent attachment (e.g. guest view)
        with patch.object(scraper.session, "get") as mock_get:
            mock_resp = MagicMock()
            mock_resp.status_code = 200
            mock_resp.text = "<html><body><h2>Topic Title</h2><p>Please register or login to view attachments.</p></body></html>"
            mock_get.return_value = mock_resp

            soup = BeautifulSoup(sample_week_html, "lxml")
            links = scraper.extract_top_torrent_links(soup, limit=1, favorite_teams=["Chiefs", "KC"])

            # Chiefs topic had no attachment, so it must NOT be returned as a candidate with viewtopic.php URL
            for item in links:
                self.assertNotIn("viewtopic.php", item["torrent_url"])
                self.assertIn("download/file.php", item["torrent_url"])

    def test_scraper_session_auth_check(self):
        from src.scraper import PierScraper
        scraper = PierScraper()

        # Logged-in page markers
        self.assertTrue(scraper.is_session_authenticated("<html><body><a href='./ucp.php?mode=logout'>Logout</a></body></html>"))
        self.assertTrue(scraper.is_session_authenticated("<html><body>Выход [ username ]</body></html>"))

        # Guest / unauthenticated markers
        self.assertFalse(scraper.is_session_authenticated("<html><body><a href='./ucp.php?mode=login'>Login</a></body></html>"))
        self.assertFalse(scraper.is_session_authenticated("<html><body>Вход на форум</body></html>"))


if __name__ == "__main__":
    unittest.main()
