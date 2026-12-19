import io
import json
import sys
import tempfile
import unittest
from pathlib import Path

from aiohttp import web

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from crawler import AdvancedCrawler, SQLiteStorage


class AdvancedCrawlerIntegrationTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        app = web.Application()

        async def robots_handler(request: web.Request) -> web.Response:
            return web.Response(text="User-agent: *\nDisallow: /secret\n", content_type="text/plain")

        async def sitemap_handler(request: web.Request) -> web.Response:
            base = f"http://{request.host}"
            xml = (
                '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
                f"<url><loc>{base}/doc/1</loc></url>"
                f"<url><loc>{base}/doc/2</loc></url>"
                f"<url><loc>{base}/secret</loc></url>"
                f"<url><loc>{base}/missing</loc></url>"
                "</urlset>"
            )
            return web.Response(text=xml, content_type="application/xml")

        async def doc_handler(request: web.Request) -> web.Response:
            doc_id = request.match_info["doc_id"]
            html = (
                f"<html><head><title>Doc {doc_id}</title></head>"
                f"<body><h1>Document {doc_id}</h1><a href='/doc/3'>Next</a><a href='/skip/me'>Skip</a></body></html>"
            )
            return web.Response(text=html, content_type="text/html")

        async def missing_handler(request: web.Request) -> web.Response:
            raise web.HTTPNotFound(text="Not Found")

        app.router.add_get("/robots.txt", robots_handler)
        app.router.add_get("/sitemap.xml", sitemap_handler)
        app.router.add_get("/doc/{doc_id}", doc_handler)
        app.router.add_get("/missing", missing_handler)

        self.runner = web.AppRunner(app)
        await self.runner.setup()
        self.site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await self.site.start()
        port = self.site._server.sockets[0].getsockname()[1]
        self.base_url = f"http://127.0.0.1:{port}"

    async def asyncTearDown(self):
        await self.runner.cleanup()

    async def test_from_config_full_pipeline_with_sitemap_sqlite_and_reports(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            db_path = tmp_dir / "crawl.db"
            log_path = tmp_dir / "crawler.log"
            cfg_path = tmp_dir / "config.yaml"
            report_path = tmp_dir / "report.html"
            stats_path = tmp_dir / "stats.json"

            cfg_path.write_text(
                f"sitemap_urls:\n"
                f"  - {self.base_url}/sitemap.xml\n"
                f"max_concurrent: 4\n"
                f"max_pages: 10\n"
                f"max_depth: 1\n"
                f"respect_robots: true\n"
                f"show_progress: true\n"
                f"filters:\n"
                f"  same_domain_only: true\n"
                f"  exclude_patterns:\n"
                f"    - /skip/\n"
                f"storage:\n"
                f"  type: sqlite\n"
                f"  output: {db_path}\n"
                f"  batch_size: 2\n"
                f"logging:\n"
                f"  level: INFO\n"
                f"  file: {log_path}\n"
                f"  console: false\n"
                f"retry:\n"
                f"  enabled: true\n"
                f"  max_retries: 1\n"
                f"  base_delay: 0.01\n",
                encoding="utf-8",
            )

            progress_stream = io.StringIO()
            crawler = AdvancedCrawler.from_config(cfg_path, progress_stream=progress_stream)
            async with crawler:
                results = await crawler.crawl()
                stats = crawler.get_stats()
                crawler.export_to_json(stats_path)
                crawler.export_to_html_report(report_path)

            self.assertEqual(
                set(results.keys()),
                {
                    f"{self.base_url}/doc/1",
                    f"{self.base_url}/doc/2",
                    f"{self.base_url}/doc/3",
                },
            )
            self.assertEqual(stats["successful"], 3)
            self.assertEqual(stats["failed"], 1)
            self.assertEqual(stats["blocked"], 1)
            self.assertEqual(stats["status_codes"].get("200"), 3)
            self.assertEqual(stats["status_codes"].get("404"), 1)
            self.assertTrue(report_path.exists())
            self.assertTrue(stats_path.exists())
            self.assertTrue(log_path.exists())
            self.assertIn("speed=", progress_stream.getvalue())

            saved_stats = json.loads(stats_path.read_text(encoding="utf-8"))
            self.assertEqual(saved_stats["successful"], 3)

            reader = SQLiteStorage(db_path)
            await reader.init_db()
            rows = await reader.read_all()
            await reader.close()
            self.assertEqual(len(rows), 3)


if __name__ == "__main__":
    unittest.main()
