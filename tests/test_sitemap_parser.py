import gzip
import sys
import unittest
from pathlib import Path

from aiohttp import web

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from crawler.sitemap_parser import SitemapParser


class SitemapParserTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        app = web.Application()

        async def index_handler(request: web.Request) -> web.Response:
            base = f"http://{request.host}"
            xml = (
                '<?xml version="1.0" encoding="UTF-8"?>'
                '<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
                f"<sitemap><loc>{base}/sitemap-a.xml</loc></sitemap>"
                f"<sitemap><loc>{base}/sitemap-b.xml.gz</loc></sitemap>"
                f"<sitemap><loc>{base}/sitemap-index.xml</loc></sitemap>"
                f"<sitemap><loc>{base}/missing.xml</loc></sitemap>"
                "</sitemapindex>"
            )
            return web.Response(text=xml, content_type="application/xml")

        async def sitemap_a(request: web.Request) -> web.Response:
            base = f"http://{request.host}"
            xml = (
                '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
                f"<url><loc>{base}/page/1</loc></url>"
                f"<url><loc>{base}/page/2</loc></url>"
                "</urlset>"
            )
            return web.Response(text=xml, content_type="application/xml")

        async def sitemap_b_gz(request: web.Request) -> web.Response:
            base = f"http://{request.host}"
            xml = (
                "<urlset>"
                f"<url><loc>{base}/page/2</loc></url>"
                f"<url><loc>{base}/page/3</loc></url>"
                "</urlset>"
            ).encode("utf-8")
            return web.Response(body=gzip.compress(xml), content_type="application/x-gzip")

        app.router.add_get("/sitemap-index.xml", index_handler)
        app.router.add_get("/sitemap-a.xml", sitemap_a)
        app.router.add_get("/sitemap-b.xml.gz", sitemap_b_gz)

        self.runner = web.AppRunner(app)
        await self.runner.setup()
        self.site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await self.site.start()
        port = self.site._server.sockets[0].getsockname()[1]
        self.base_url = f"http://127.0.0.1:{port}"

    async def asyncTearDown(self):
        await self.runner.cleanup()

    def test_parse_urlset_and_gzip(self):
        parser = SitemapParser()
        xml = (
            '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
            "<url><loc>https://example.com/a</loc></url>"
            "<url><loc>javascript:void(0)</loc></url>"
            "<url><loc>https://example.com/b</loc></url>"
            "</urlset>"
        )
        pages, children = parser.parse_sitemap_xml(xml)
        self.assertEqual(pages, ["https://example.com/a", "https://example.com/b"])
        self.assertEqual(children, [])

        gz_pages, gz_children = parser.parse_sitemap_xml(gzip.compress(xml.encode("utf-8")))
        self.assertEqual(gz_pages, pages)
        self.assertEqual(gz_children, [])

    async def test_fetch_regular_and_recursive_index_with_cycle_protection(self):
        parser = SitemapParser(timeout=5.0, max_depth=3)
        simple_urls = await parser.fetch_sitemap(f"{self.base_url}/sitemap-a.xml")
        self.assertEqual(simple_urls, [f"{self.base_url}/page/1", f"{self.base_url}/page/2"])

        all_urls = await parser.fetch_sitemap(f"{self.base_url}/sitemap-index.xml")
        self.assertEqual(
            all_urls,
            [
                f"{self.base_url}/page/1",
                f"{self.base_url}/page/2",
                f"{self.base_url}/page/3",
            ],
        )

    async def test_invalid_sitemap_url_raises(self):
        parser = SitemapParser()
        with self.assertRaises(ValueError):
            await parser.fetch_sitemap("not-a-url")


if __name__ == "__main__":
    unittest.main()
