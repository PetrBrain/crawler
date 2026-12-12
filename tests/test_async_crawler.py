import asyncio
import logging
import socket
import sys
import time
import unittest
from pathlib import Path

from aiohttp import web

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from crawler.async_crawler import AsyncCrawler


class AsyncCrawlerTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.active_delay_requests = 0
        self.peak_delay_requests = 0

        app = web.Application()
        app.router.add_get("/page/{name}", self._handle_page)
        app.router.add_get("/delay/{seconds}", self._handle_delay)
        app.router.add_get("/status/{code}", self._handle_status)

        self.runner = web.AppRunner(app)
        await self.runner.setup()
        self.site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await self.site.start()
        port = self.site._server.sockets[0].getsockname()[1]
        self.base_url = f"http://127.0.0.1:{port}"

    async def asyncTearDown(self):
        await self.runner.cleanup()

    async def _handle_page(self, request: web.Request) -> web.Response:
        name = request.match_info["name"]
        return web.Response(
            text=(
                f"<html><head><title>{name}</title>"
                f"<meta name='description' content='Page {name}'></head>"
                f"<body><h1>{name}</h1><a href='/page/next'>Next</a>"
                f"<img src='/img/{name}.png' alt='{name}'></body></html>"
            ),
            content_type="text/html",
        )

    async def _handle_delay(self, request: web.Request) -> web.Response:
        seconds = float(request.match_info["seconds"])
        self.active_delay_requests += 1
        self.peak_delay_requests = max(self.peak_delay_requests, self.active_delay_requests)
        try:
            await asyncio.sleep(seconds)
            return web.Response(text=f"delayed {seconds}")
        finally:
            self.active_delay_requests -= 1

    async def _handle_status(self, request: web.Request) -> web.Response:
        code = int(request.match_info["code"])
        return web.Response(status=code, text=f"status {code}")

    def test_invalid_init_parameters(self):
        for bad_concurrent in (0, -5, True, 1.5, "2"):
            with self.subTest(max_concurrent=bad_concurrent), self.assertRaises(ValueError):
                AsyncCrawler(max_concurrent=bad_concurrent)
        for bad_timeout in (0, -1, True, float("inf"), float("nan"), "10"):
            with self.subTest(connect_timeout=bad_timeout), self.assertRaises(ValueError):
                AsyncCrawler(connect_timeout=bad_timeout)
            with self.subTest(read_timeout=bad_timeout), self.assertRaises(ValueError):
                AsyncCrawler(read_timeout=bad_timeout)

    async def test_fetch_valid_url_and_logging(self):
        url = f"{self.base_url}/page/home"
        async with AsyncCrawler(max_concurrent=2) as crawler:
            with self.assertLogs("crawler.async_crawler", level=logging.INFO) as logs:
                content = await crawler.fetch_url(url)

        self.assertIn("<h1>home</h1>", content)
        output = "\n".join(logs.output)
        self.assertIn("Fetching URL:", output)
        self.assertIn("Fetched URL:", output)

    async def test_fetch_http_errors_return_none(self):
        async with AsyncCrawler(max_concurrent=2) as crawler:
            for code in (404, 500):
                url = f"{self.base_url}/status/{code}"
                with self.subTest(code=code), self.assertLogs("crawler.async_crawler", level=logging.ERROR) as logs:
                    content = await crawler.fetch_url(url)
                self.assertIsNone(content)
                self.assertIn("ClientResponseError", "\n".join(logs.output))

    async def test_fetch_network_error_returns_none(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            unused_port = sock.getsockname()[1]
        unreachable_url = f"http://127.0.0.1:{unused_port}/missing"

        async with AsyncCrawler(max_concurrent=2, connect_timeout=1.0) as crawler:
            with self.assertLogs("crawler.async_crawler", level=logging.ERROR) as logs:
                content = await crawler.fetch_url(unreachable_url)

        self.assertIsNone(content)
        self.assertIn("Failed to fetch URL:", "\n".join(logs.output))

    async def test_fetch_timeout_returns_none(self):
        url = f"{self.base_url}/delay/0.3"
        async with AsyncCrawler(max_concurrent=2, read_timeout=0.05) as crawler:
            with self.assertLogs("crawler.async_crawler", level=logging.ERROR) as logs:
                content = await crawler.fetch_url(url)

        self.assertIsNone(content)
        self.assertIn("Failed to fetch URL:", "\n".join(logs.output))

    async def test_fetch_urls_returns_only_successful_pages(self):
        ok1 = f"{self.base_url}/page/one"
        ok2 = f"{self.base_url}/page/two"
        bad404 = f"{self.base_url}/status/404"
        bad500 = f"{self.base_url}/status/500"
        slow = f"{self.base_url}/delay/0.3"

        async with AsyncCrawler(max_concurrent=5, read_timeout=0.08) as crawler:
            results = await crawler.fetch_urls([ok1, bad404, ok2, ok1, bad500, slow])

        self.assertEqual(set(results), {ok1, ok2})
        self.assertIn("<h1>one</h1>", results[ok1])
        self.assertIn("<h1>two</h1>", results[ok2])

    async def test_concurrent_is_faster_than_sequential_and_respects_limit(self):
        urls = [f"{self.base_url}/delay/0.1?i={index}" for index in range(6)]

        start_seq = time.perf_counter()
        async with AsyncCrawler(max_concurrent=1) as seq_crawler:
            seq_results = await seq_crawler.fetch_urls(urls)
        seq_elapsed = time.perf_counter() - start_seq

        self.peak_delay_requests = 0
        start_conc = time.perf_counter()
        async with AsyncCrawler(max_concurrent=3) as conc_crawler:
            conc_results = await conc_crawler.fetch_urls(urls)
        conc_elapsed = time.perf_counter() - start_conc

        self.assertEqual(len(seq_results), 6)
        self.assertEqual(len(conc_results), 6)
        self.assertLessEqual(self.peak_delay_requests, 3)
        self.assertGreaterEqual(self.peak_delay_requests, 2)
        self.assertLess(conc_elapsed, seq_elapsed * 0.7)

    async def test_close_is_idempotent_and_session_reopens_if_needed(self):
        crawler = AsyncCrawler(max_concurrent=2)
        first = await crawler.fetch_url(f"{self.base_url}/page/a")
        self.assertIsNotNone(first)
        await crawler.close()
        await crawler.close()
        second = await crawler.fetch_url(f"{self.base_url}/page/b")
        self.assertIsNotNone(second)
        await crawler.close()

    async def test_fetch_and_parse_valid_and_error_urls(self):
        valid_url = f"{self.base_url}/page/home"
        missing_url = f"{self.base_url}/status/404"

        async with AsyncCrawler(max_concurrent=2) as crawler:
            parsed = await crawler.fetch_and_parse(valid_url)
            with self.assertLogs("crawler.async_crawler", level=logging.ERROR):
                failed = await crawler.fetch_and_parse(missing_url)

        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["url"], valid_url)
        self.assertEqual(parsed["title"], "home")
        self.assertEqual(parsed["metadata"]["description"], "Page home")
        self.assertEqual(parsed["links"], [f"{self.base_url}/page/next"])
        self.assertEqual(parsed["images"], [{"src": f"{self.base_url}/img/home.png", "alt": "home"}])
        self.assertEqual(parsed["headings"]["h1"], ["home"])
        self.assertIsNone(failed)


if __name__ == "__main__":
    unittest.main()
