import asyncio
import logging
import sys
import time
import tracemalloc
import unittest
from pathlib import Path
from urllib.request import urlopen

from aiohttp import web

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from crawler import AsyncCrawler


def _sync_crawl(urls: list[str]) -> int:
    count = 0
    for url in urls:
        with urlopen(url, timeout=5.0) as resp:
            resp.read()
            count += 1
    return count


class PerformanceBenchmarkTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        app = web.Application()

        async def fast_page(request: web.Request) -> web.Response:
            idx = request.match_info["idx"]
            body = f"<html><head><title>Page {idx}</title></head><body><p>Content {idx}</p></body></html>"
            return web.Response(text=body, content_type="text/html")

        async def slow_page(request: web.Request) -> web.Response:
            idx = request.match_info["idx"]
            await asyncio.sleep(0.015)
            body = f"<html><head><title>Slow {idx}</title></head><body><p>Delayed {idx}</p></body></html>"
            return web.Response(text=body, content_type="text/html")

        app.router.add_get("/fast/{idx}", fast_page)
        app.router.add_get("/slow/{idx}", slow_page)

        self.runner = web.AppRunner(app)
        await self.runner.setup()
        self.site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await self.site.start()
        port = self.site._server.sockets[0].getsockname()[1]
        self.base_url = f"http://127.0.0.1:{port}"

        self.quiet_logger = logging.getLogger("crawler.test.perf")
        self.quiet_logger.setLevel(logging.CRITICAL)

    async def asyncTearDown(self):
        await self.runner.cleanup()

    async def test_async_faster_than_sync_crawler(self):
        urls = [f"{self.base_url}/slow/{i}" for i in range(30)]

        sync_start = time.perf_counter()
        sync_count = await asyncio.to_thread(_sync_crawl, urls)
        sync_elapsed = time.perf_counter() - sync_start

        async_start = time.perf_counter()
        async with AsyncCrawler(max_concurrent=15, log=self.quiet_logger) as crawler:
            async_results = await crawler.crawl(start_urls=urls, max_pages=30, max_depth=0)
        async_elapsed = time.perf_counter() - async_start

        self.assertEqual(sync_count, 30)
        self.assertEqual(len(async_results), 30)
        self.assertGreater(sync_elapsed / max(async_elapsed, 1e-6), 3.0)

    async def test_scalability_and_memory_100_500_1000_pages(self):
        metrics: dict[int, dict[str, float]] = {}

        for total in (100, 500, 1000):
            urls = [f"{self.base_url}/fast/{i}" for i in range(total)]
            tracemalloc.start()
            start = time.perf_counter()
            async with AsyncCrawler(max_concurrent=50, log=self.quiet_logger) as crawler:
                results = await crawler.crawl(start_urls=urls, max_pages=total, max_depth=0)
            elapsed = time.perf_counter() - start
            _, peak_bytes = tracemalloc.get_traced_memory()
            tracemalloc.stop()

            self.assertEqual(len(results), total)
            self.assertEqual(len(crawler.failed_urls), 0)
            peak_mb = peak_bytes / (1024 * 1024)
            self.assertLess(peak_mb, 150.0)
            metrics[total] = {
                "elapsed_s": round(elapsed, 3),
                "pages_per_sec": round(total / max(elapsed, 1e-6), 1),
                "peak_mb": round(peak_mb, 2),
            }

        self.assertEqual(set(metrics.keys()), {100, 500, 1000})


if __name__ == "__main__":
    unittest.main()
