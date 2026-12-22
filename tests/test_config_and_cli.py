import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from aiohttp import web

ROOT_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT_DIR / "src"))

from crawler.cli import build_config_from_args, build_parser, run_cli
from crawler.config import CrawlerConfig
from crawler.logging_config import close_logger_handlers, setup_logging
from crawler.progress import ProgressMonitor


class ConfigLoggingProgressTest(unittest.TestCase):
    def test_load_yaml_and_json_configs(self):
        with tempfile.TemporaryDirectory() as tmp:
            yaml_path = Path(tmp) / "cfg.yaml"
            yaml_path.write_text(
                "start_urls:\n"
                "  - https://example.test\n"
                "max_concurrent: 4\n"
                "max_pages: 25\n"
                "max_depth: 1\n"
                "rate_limit: 3.5\n"
                "respect_robots: false\n"
                "filters:\n"
                "  exclude_patterns:\n"
                "    - /admin\n"
                "storage:\n"
                "  type: csv\n"
                "  output: out.csv\n"
                "  batch_size: 5\n",
                encoding="utf-8",
            )
            cfg = CrawlerConfig.from_file(yaml_path)
            self.assertEqual(cfg.start_urls, ["https://example.test"])
            self.assertEqual(cfg.max_concurrent, 4)
            self.assertEqual(cfg.max_pages, 25)
            self.assertEqual(cfg.rate_limit, 3.5)
            self.assertFalse(cfg.respect_robots)
            self.assertEqual(cfg.filters.exclude_patterns, ["/admin"])
            self.assertEqual(cfg.storage.type, "csv")
            self.assertEqual(cfg.storage.batch_size, 5)

            json_path = Path(tmp) / "cfg.json"
            json_path.write_text(
                json.dumps({"urls": ["https://a.test"], "output": "res.db", "max_pages": 10}),
                encoding="utf-8",
            )
            jcfg = CrawlerConfig.from_file(json_path)
            self.assertEqual(jcfg.start_urls, ["https://a.test"])
            self.assertEqual(jcfg.storage.type, "sqlite")
            self.assertEqual(jcfg.max_pages, 10)

    def test_config_validation_errors(self):
        with self.assertRaises(ValueError):
            CrawlerConfig.from_dict({"storage": {"type": "xml"}})
        with self.assertRaises(ValueError):
            CrawlerConfig.from_dict({"logging": {"level": "VERBOSE"}})
        with self.assertRaises(ValueError):
            CrawlerConfig.from_dict({"max_pages": 0})

    def test_rotating_file_logging(self):
        with tempfile.TemporaryDirectory() as tmp:
            log_file = Path(tmp) / "logs" / "app.log"
            log = setup_logging(
                level="DEBUG",
                log_file=log_file,
                max_bytes=256,
                backup_count=2,
                console=False,
                logger_name="crawler.test.rotation",
            )
            for idx in range(30):
                log.info("Log entry number %d with extra payload to trigger rotation", idx)
            close_logger_handlers(log)

            self.assertTrue(log_file.exists())
            rotated = Path(f"{log_file}.1")
            self.assertTrue(rotated.exists())

    def test_progress_monitor_formatting(self):
        buf = io.StringIO()
        monitor = ProgressMonitor(total=10, stream=buf, width=10, enabled=True, min_interval=0.0)
        line = monitor.update({"processed": 4, "failed": 1, "pages_per_second": 2.5, "active_tasks": 3})
        self.assertIn("50.0%", line)
        self.assertIn("(5/10)", line)
        self.assertIn("speed=2.50 p/s", line)
        self.assertIn("active=3", line)
        self.assertIn("failed=1", line)
        monitor.finish()
        self.assertTrue(buf.getvalue().endswith("\n"))


class CliEndToEndTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        app = web.Application()

        async def root_handler(request: web.Request) -> web.Response:
            return web.Response(
                text="<html><head><title>Home</title></head><body><a href='/p1'>P1</a></body></html>",
                content_type="text/html",
            )

        async def p1_handler(request: web.Request) -> web.Response:
            return web.Response(
                text="<html><head><title>Page 1</title></head><body><p>Hello CLI</p></body></html>",
                content_type="text/html",
            )

        app.router.add_get("/", root_handler)
        app.router.add_get("/p1", p1_handler)

        self.runner = web.AppRunner(app)
        await self.runner.setup()
        self.site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await self.site.start()
        port = self.site._server.sockets[0].getsockname()[1]
        self.base_url = f"http://127.0.0.1:{port}"

    async def asyncTearDown(self):
        await self.runner.cleanup()

    async def test_cli_run_with_outputs_and_reports(self):
        with tempfile.TemporaryDirectory() as tmp:
            out_json = Path(tmp) / "results.json"
            stats_json = Path(tmp) / "stats.json"
            html_report = Path(tmp) / "report.html"
            log_file = Path(tmp) / "cli.log"

            stats = await run_cli([
                "--urls",
                f"{self.base_url}/",
                "--max-pages",
                "5",
                "--max-depth",
                "1",
                "--output",
                str(out_json),
                "--stats-json",
                str(stats_json),
                "--html-report",
                str(html_report),
                "--log-file",
                str(log_file),
                "--no-respect-robots",
                "--no-progress",
            ])

            self.assertEqual(stats["successful"], 2)
            self.assertTrue(out_json.exists())
            saved = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(len(saved), 2)
            self.assertTrue(stats_json.exists())
            self.assertTrue(html_report.exists())
            self.assertTrue(log_file.exists())

            proc = subprocess.run(
                [sys.executable, str(ROOT_DIR / "crawler.py"), "--help"],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0)
            self.assertIn("--urls", proc.stdout)
            self.assertIn("--respect-robots", proc.stdout)
            self.assertIn("--preset", proc.stdout)
            self.assertIn("--open", proc.stdout)

    async def test_cli_positional_url_generates_default_reports_and_presets(self):
        parser = build_parser()
        demo_cfg = build_config_from_args(parser.parse_args(["--preset", "demo"]))
        self.assertGreaterEqual(len(demo_cfg.start_urls), 1)
        self.assertEqual(demo_cfg.reports.html_report, "output/report.html")

        polite_cfg = build_config_from_args(parser.parse_args(["--preset", "polite", f"{self.base_url}/"]))
        self.assertTrue(polite_cfg.respect_robots)
        self.assertEqual(polite_cfg.storage.type, "sqlite")
        self.assertEqual(polite_cfg.start_urls, [f"{self.base_url}/"])

        zero_arg_cfg = build_config_from_args(parser.parse_args([]))
        self.assertGreaterEqual(len(zero_arg_cfg.start_urls), 1)
        self.assertEqual(zero_arg_cfg.reports.html_report, "output/report.html")

        with tempfile.TemporaryDirectory() as tmp:
            old_cwd = Path.cwd()
            try:
                os.chdir(tmp)
                with patch("crawler.cli.webbrowser.open") as mock_open:
                    stats = await run_cli([f"{self.base_url}/", "--open", "--no-progress"])
                self.assertEqual(stats["successful"], 2)
                self.assertTrue((Path(tmp) / "output" / "results.json").exists())
                self.assertTrue((Path(tmp) / "output" / "stats.json").exists())
                self.assertTrue((Path(tmp) / "output" / "report.html").exists())
                mock_open.assert_called_once()
            finally:
                os.chdir(old_cwd)

        with tempfile.TemporaryDirectory() as tmp:
            cfg_path = Path(tmp) / "config.yaml"
            out_path = Path(tmp) / "out.json"
            rep_path = Path(tmp) / "auto_report.html"
            cfg_path.write_text(
                f"start_urls:\n"
                f"  - {self.base_url}/\n"
                f"max_pages: 5\n"
                f"max_depth: 1\n"
                f"respect_robots: false\n"
                f"show_progress: false\n"
                f"storage:\n"
                f"  type: json\n"
                f"  output: {out_path}\n"
                f"reports:\n"
                f"  html_report: {rep_path}\n"
                f"  stats_json: null\n",
                encoding="utf-8",
            )
            old_cwd = Path.cwd()
            try:
                os.chdir(tmp)
                stats = await run_cli([])
                self.assertEqual(stats["successful"], 2)
                self.assertTrue(out_path.exists())
                self.assertTrue(rep_path.exists())
            finally:
                os.chdir(old_cwd)


if __name__ == "__main__":
    unittest.main()
