import sys
import unittest
from pathlib import Path

from aiohttp import web

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from crawler.robots_parser import RobotsParser


class RobotsParserTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.robots_hits = 0
        self.robots_status = 200
        self.robots_body = (
            "User-agent: *\n"
            "Disallow: /private/\n"
            "Allow: /private/public\n"
            "Crawl-delay: 0.2\n"
            "\n"
            "User-agent: SpecialBot\n"
            "Disallow: /special-blocked\n"
            "Crawl-delay: 0.5\n"
            "\n"
            "Sitemap: https://example.test/sitemap.xml\n"
        )

        app = web.Application()
        app.router.add_get("/robots.txt", self._handle_robots)
        self.runner = web.AppRunner(app)
        await self.runner.setup()
        self.site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await self.site.start()
        port = self.site._server.sockets[0].getsockname()[1]
        self.base_url = f"http://127.0.0.1:{port}"

    async def asyncTearDown(self):
        await self.runner.cleanup()

    async def _handle_robots(self, request: web.Request) -> web.Response:
        self.robots_hits += 1
        return web.Response(status=self.robots_status, text=self.robots_body, content_type="text/plain")

    async def test_fetch_parse_and_cache_robots(self):
        parser = RobotsParser()
        rules1 = await parser.fetch_robots(self.base_url)
        rules2 = await parser.fetch_robots(f"{self.base_url}/some/page")

        self.assertEqual(self.robots_hits, 1)
        self.assertTrue(rules1["fetched"])
        self.assertEqual(rules1, rules2)
        self.assertEqual(rules1["sitemaps"], ["https://example.test/sitemap.xml"])
        self.assertTrue(parser.is_cached(self.base_url))

        self.assertTrue(parser.can_fetch(f"{self.base_url}/open", "*"))
        self.assertFalse(parser.can_fetch(f"{self.base_url}/private/secret", "*"))
        self.assertTrue(parser.can_fetch(f"{self.base_url}/private/public", "*"))
        self.assertAlmostEqual(parser.get_crawl_delay("*"), 0.2, places=4)

        self.assertFalse(parser.can_fetch(f"{self.base_url}/special-blocked", "SpecialBot/1.0"))
        self.assertTrue(parser.can_fetch(f"{self.base_url}/private/secret", "SpecialBot/1.0"))
        self.assertAlmostEqual(parser.get_crawl_delay("SpecialBot/1.0", self.base_url), 0.5, places=4)

    async def test_missing_robots_allows_all(self):
        self.robots_status = 404
        self.robots_body = "Not Found"
        parser = RobotsParser()
        rules = await parser.fetch_robots(self.base_url)

        self.assertFalse(rules["fetched"])
        self.assertTrue(parser.can_fetch(f"{self.base_url}/anything", "*"))
        self.assertEqual(parser.get_crawl_delay("*", self.base_url), 0.0)

    async def test_forbidden_robots_disallows_all(self):
        self.robots_status = 403
        self.robots_body = "Forbidden"
        parser = RobotsParser()
        await parser.fetch_robots(self.base_url)

        self.assertFalse(parser.can_fetch(f"{self.base_url}/anything", "*"))


if __name__ == "__main__":
    unittest.main()
