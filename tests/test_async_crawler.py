import asyncio
import logging
import socket
import sys
import tempfile
import time
import unittest
from pathlib import Path

from aiohttp import web

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from crawler.async_crawler import AsyncCrawler
from crawler.errors import NetworkError, PermanentError, TransientError
from crawler.retry_strategy import CircuitBreaker, RetryStrategy
from crawler.storage import DataStorage, JSONStorage, SQLiteStorage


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


class AsyncCrawlerCrawlTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.hit_counts: dict[str, int] = {}
        self.pages: dict[str, str] = {}

        app1 = web.Application()
        app1.router.add_get("/{tail:.*}", self._handle_site1)
        self.runner1 = web.AppRunner(app1)
        await self.runner1.setup()
        self.site1 = web.TCPSite(self.runner1, "127.0.0.1", 0)
        await self.site1.start()
        port1 = self.site1._server.sockets[0].getsockname()[1]
        self.base1 = f"http://127.0.0.1:{port1}"

        app2 = web.Application()
        app2.router.add_get("/{tail:.*}", self._handle_site2)
        self.runner2 = web.AppRunner(app2)
        await self.runner2.setup()
        self.site2 = web.TCPSite(self.runner2, "127.0.0.1", 0)
        await self.site2.start()
        port2 = self.site2._server.sockets[0].getsockname()[1]
        self.base2 = f"http://127.0.0.1:{port2}"

        self.pages = {
            "/": (
                "<html><head><title>Root</title></head><body>"
                "<a href='/blog/1'>Blog 1</a>"
                "<a href='/blog/1#section'>Blog 1 Dup</a>"
                "<a href='/admin/secret'>Admin</a>"
                f"<a href='{self.base2}/ext'>External</a>"
                "<a href='/broken'>Broken</a>"
                "</body></html>"
            ),
            "/blog/1": (
                "<html><head><title>Blog 1</title></head><body>"
                "<a href='/'>Back Root</a>"
                "<a href='/blog/2'>Blog 2</a>"
                "</body></html>"
            ),
            "/blog/2": (
                "<html><head><title>Blog 2</title></head><body>"
                "<a href='/blog/3'>Blog 3</a>"
                "</body></html>"
            ),
            "/blog/3": (
                "<html><head><title>Blog 3</title></head><body>"
                "<p>Deep leaf</p>"
                "</body></html>"
            ),
            "/admin/secret": (
                "<html><head><title>Admin</title></head><body>Admin</body></html>"
            ),
        }

    async def asyncTearDown(self):
        await self.runner1.cleanup()
        await self.runner2.cleanup()

    async def _handle_site1(self, request: web.Request) -> web.Response:
        path = request.path
        self.hit_counts[f"site1:{path}"] = self.hit_counts.get(f"site1:{path}", 0) + 1
        if path == "/broken":
            return web.Response(status=404, text="Not Found")
        html = self.pages.get(path)
        if html is None:
            return web.Response(status=404, text="Missing")
        return web.Response(text=html, content_type="text/html")

    async def _handle_site2(self, request: web.Request) -> web.Response:
        path = request.path
        self.hit_counts[f"site2:{path}"] = self.hit_counts.get(f"site2:{path}", 0) + 1
        return web.Response(
            text="<html><head><title>External</title></head><body>External site</body></html>",
            content_type="text/html",
        )

    async def test_crawl_respects_max_depth_and_no_duplicates(self):
        async with AsyncCrawler(max_concurrent=4, max_depth=1) as crawler:
            results = await crawler.crawl(
                start_urls=[f"{self.base1}/"],
                max_pages=20,
                same_domain_only=True,
                exclude_patterns=[r"/admin/"],
            )

        self.assertIn(f"{self.base1}/", results)
        self.assertIn(f"{self.base1}/blog/1", results)
        self.assertNotIn(f"{self.base1}/blog/2", results)
        self.assertNotIn(f"{self.base1}/blog/3", results)
        self.assertNotIn(f"{self.base1}/admin/secret", results)
        self.assertNotIn(f"{self.base2}/ext", results)

        self.assertIn(f"{self.base1}/broken", crawler.failed_urls)
        self.assertEqual(crawler.visited_urls, set(results) | set(crawler.failed_urls))
        for key, count in self.hit_counts.items():
            self.assertEqual(count, 1, f"URL {key} was fetched {count} times")

    async def test_crawl_depth_two_reaches_blog2_not_blog3(self):
        async with AsyncCrawler(max_concurrent=4, max_depth=2) as crawler:
            results = await crawler.crawl(
                start_urls=[f"{self.base1}/"],
                max_pages=20,
                same_domain_only=True,
                exclude_patterns=[r"/admin/", r"/broken"],
            )

        self.assertEqual(
            set(results),
            {f"{self.base1}/", f"{self.base1}/blog/1", f"{self.base1}/blog/2"},
        )
        self.assertEqual(results[f"{self.base1}/"]["depth"], 0)
        self.assertEqual(results[f"{self.base1}/blog/1"]["depth"], 1)
        self.assertEqual(results[f"{self.base1}/blog/2"]["depth"], 2)

    async def test_crawl_filters_include_exclude_and_external_domain(self):
        async with AsyncCrawler(max_concurrent=4, max_depth=3) as crawler:
            results = await crawler.crawl(
                start_urls=[f"{self.base1}/"],
                max_pages=20,
                same_domain_only=False,
                include_patterns=[r"(/$|/blog/|/ext$)"],
                exclude_patterns=[r"/blog/3"],
            )

        self.assertIn(f"{self.base1}/", results)
        self.assertIn(f"{self.base1}/blog/1", results)
        self.assertIn(f"{self.base1}/blog/2", results)
        self.assertIn(f"{self.base2}/ext", results)
        self.assertNotIn(f"{self.base1}/blog/3", results)
        self.assertNotIn(f"{self.base1}/admin/secret", results)
        self.assertNotIn(f"{self.base1}/broken", crawler.failed_urls)

    async def test_crawl_max_pages_and_progress_callback(self):
        progress_events: list[dict] = []
        async with AsyncCrawler(max_concurrent=4, max_per_domain=2, max_depth=3) as crawler:
            results = await crawler.crawl(
                start_urls=[f"{self.base1}/"],
                max_pages=2,
                same_domain_only=True,
                exclude_patterns=[r"/broken"],
                progress_callback=progress_events.append,
            )

        self.assertEqual(len(crawler.visited_urls), 2)
        self.assertEqual(len(results), 2)
        self.assertEqual(len(progress_events), 2)
        self.assertEqual(progress_events[-1]["processed"], 2)
        self.assertGreaterEqual(progress_events[-1]["pages_per_second"], 0.0)
        self.assertLessEqual(crawler.semaphore_manager.get_stats()["peak_active_tasks"], 2)

    async def test_crawl_invalid_parameters(self):
        async with AsyncCrawler(max_concurrent=2) as crawler:
            with self.assertRaises(ValueError):
                await crawler.crawl([f"{self.base1}/"], max_pages=0)
            with self.assertRaises(ValueError):
                await crawler.crawl([f"{self.base1}/"], max_depth=-1)
            with self.assertRaises(ValueError):
                await crawler.crawl([f"{self.base1}/"], include_patterns=["[invalid"])


class AsyncCrawlerPolitenessTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.hits: dict[str, int] = {}
        self.seen_user_agents: list[str] = []
        self.robots_txt = (
            "User-agent: *\n"
            "Disallow: /blocked\n"
            "Crawl-delay: 0.05\n"
            "\n"
            "User-agent: RestrictedBot\n"
            "Disallow: /only-for-others\n"
        )

        app = web.Application()
        app.router.add_get("/robots.txt", self._handle_robots)
        app.router.add_get("/{tail:.*}", self._handle_page)
        self.runner = web.AppRunner(app)
        await self.runner.setup()
        self.site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await self.site.start()
        port = self.site._server.sockets[0].getsockname()[1]
        self.base_url = f"http://127.0.0.1:{port}"

    async def asyncTearDown(self):
        await self.runner.cleanup()

    async def _handle_robots(self, request: web.Request) -> web.Response:
        self.hits["/robots.txt"] = self.hits.get("/robots.txt", 0) + 1
        return web.Response(text=self.robots_txt, content_type="text/plain")

    async def _handle_page(self, request: web.Request) -> web.Response:
        path = request.path
        self.hits[path] = self.hits.get(path, 0) + 1
        self.seen_user_agents.append(request.headers.get("User-Agent", ""))
        if path == "/fail":
            return web.Response(status=500, text="Error")
        if path == "/":
            return web.Response(
                text=(
                    "<html><head><title>Home</title></head><body>"
                    "<a href='/allowed'>Allowed</a>"
                    "<a href='/blocked'>Blocked</a>"
                    "<a href='/only-for-others'>Others</a>"
                    "</body></html>"
                ),
                content_type="text/html",
            )
        return web.Response(
            text=f"<html><head><title>{path}</title></head><body>{path}</body></html>",
            content_type="text/html",
        )

    def test_invalid_politeness_init_params(self):
        with self.assertRaises(ValueError):
            AsyncCrawler(respect_robots="yes")
        with self.assertRaises(ValueError):
            AsyncCrawler(user_agent="   ")
        with self.assertRaises(ValueError):
            AsyncCrawler(user_agents=[])
        with self.assertRaises(ValueError):
            AsyncCrawler(user_agents=["Valid/1.0", ""])

    async def test_crawl_respects_robots_and_blocks_disallowed_urls(self):
        progress_events: list[dict] = []
        async with AsyncCrawler(
            max_concurrent=4,
            requests_per_second=20.0,
            respect_robots=True,
            user_agent="MyBot/1.0",
            max_depth=1,
        ) as crawler:
            with self.assertLogs("crawler.async_crawler", level=logging.WARNING) as logs:
                results = await crawler.crawl(
                    start_urls=[f"{self.base_url}/"],
                    max_pages=10,
                    same_domain_only=True,
                    progress_callback=progress_events.append,
                )

            stats = crawler.get_politeness_stats()

        self.assertEqual(self.hits.get("/robots.txt"), 1)
        self.assertIn(f"{self.base_url}/", results)
        self.assertIn(f"{self.base_url}/allowed", results)
        self.assertIn(f"{self.base_url}/only-for-others", results)
        self.assertNotIn(f"{self.base_url}/blocked", results)
        self.assertEqual(self.hits.get("/blocked", 0), 0)
        self.assertIn(f"{self.base_url}/blocked", crawler.blocked_urls)
        self.assertEqual(stats["blocked_by_robots"], 1)
        self.assertGreater(stats["avg_delay"], 0.0)
        self.assertIn("Blocked by robots.txt", "\n".join(logs.output))
        self.assertTrue(all(ua == "MyBot/1.0" for ua in self.seen_user_agents))
        self.assertEqual(progress_events[-1]["blocked_by_robots"], 1)

    async def test_user_agent_specific_robots_and_rotation(self):
        async with AsyncCrawler(
            max_concurrent=1,
            respect_robots=True,
            user_agent="RestrictedBot/2.0",
        ) as crawler:
            blocked = await crawler.fetch_url(f"{self.base_url}/only-for-others")
            allowed = await crawler.fetch_url(f"{self.base_url}/blocked")

        self.assertIsNone(blocked)
        self.assertIsNotNone(allowed)
        self.assertEqual(self.hits.get("/only-for-others", 0), 0)

        self.seen_user_agents.clear()
        agents = ["BotA/1.0", "BotB/1.0"]
        async with AsyncCrawler(max_concurrent=1, user_agents=agents) as crawler:
            await crawler.fetch_url(f"{self.base_url}/p1")
            await crawler.fetch_url(f"{self.base_url}/p2")
            await crawler.fetch_url(f"{self.base_url}/p3")

        self.assertEqual(self.seen_user_agents, ["BotA/1.0", "BotB/1.0", "BotA/1.0"])

    async def test_min_delay_and_error_backoff(self):
        start = time.monotonic()
        async with AsyncCrawler(
            max_concurrent=1,
            requests_per_second=100.0,
            min_delay=0.05,
            backoff_factor=2.0,
            max_backoff=0.2,
        ) as crawler:
            await crawler.fetch_url(f"{self.base_url}/a")
            await crawler.fetch_url(f"{self.base_url}/fail")
            self.assertGreater(crawler.rate_limiter.get_backoff_delay(self.base_url), 0.0)
            await crawler.fetch_url(f"{self.base_url}/b")
            self.assertEqual(crawler.rate_limiter.get_backoff_delay(self.base_url), 0.0)

        elapsed = time.monotonic() - start
        self.assertGreaterEqual(elapsed, 0.09)


class AsyncCrawlerRetryTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.hits: dict[str, int] = {}

        app = web.Application()
        app.router.add_get("/flaky-503", self._handle_flaky_503)
        app.router.add_get("/flaky-429", self._handle_flaky_429)
        app.router.add_get("/flaky-timeout", self._handle_flaky_timeout)
        app.router.add_get("/always-500", self._handle_always_500)
        app.router.add_get("/always-503", self._handle_always_503)
        app.router.add_get("/status/{code}", self._handle_status)

        self.runner = web.AppRunner(app)
        await self.runner.setup()
        self.site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await self.site.start()
        port = self.site._server.sockets[0].getsockname()[1]
        self.base_url = f"http://127.0.0.1:{port}"

    async def asyncTearDown(self):
        await self.runner.cleanup()

    def _hit(self, path: str) -> int:
        count = self.hits.get(path, 0) + 1
        self.hits[path] = count
        return count

    async def _handle_flaky_503(self, request: web.Request) -> web.Response:
        count = self._hit("/flaky-503")
        if count <= 2:
            return web.Response(status=503, text="Temporarily unavailable")
        return web.Response(text="<html><title>Recovered 503</title><body>ok</body></html>", content_type="text/html")

    async def _handle_flaky_429(self, request: web.Request) -> web.Response:
        count = self._hit("/flaky-429")
        if count == 1:
            return web.Response(status=429, text="Too Many Requests", headers={"Retry-After": "0.04"})
        return web.Response(text="<html><title>Recovered 429</title><body>ok</body></html>", content_type="text/html")

    async def _handle_flaky_timeout(self, request: web.Request) -> web.Response:
        count = self._hit("/flaky-timeout")
        if count == 1:
            await asyncio.sleep(0.09)
        return web.Response(text="<html><title>Recovered Timeout</title><body>ok</body></html>", content_type="text/html")

    async def _handle_always_500(self, request: web.Request) -> web.Response:
        self._hit("/always-500")
        return web.Response(status=500, text="Server Error")

    async def _handle_always_503(self, request: web.Request) -> web.Response:
        self._hit("/always-503")
        return web.Response(status=503, text="Unavailable")

    async def _handle_status(self, request: web.Request) -> web.Response:
        code = int(request.match_info["code"])
        self._hit(f"/status/{code}")
        return web.Response(status=code, text=f"status {code}")

    async def test_retry_on_503_429_and_timeout_with_scaling(self):
        strategy = RetryStrategy(
            max_retries=3,
            backoff_factor=2.0,
            retry_on=[TransientError, NetworkError],
            base_delay=0.01,
            max_delay=0.1,
            timeout_multiplier=3.0,
        )
        async with AsyncCrawler(
            max_concurrent=2,
            connect_timeout=1.0,
            read_timeout=0.04,
            total_timeout=1.0,
            retry_strategy=strategy,
        ) as crawler:
            r503 = await crawler.fetch_url(f"{self.base_url}/flaky-503")
            r429 = await crawler.fetch_url(f"{self.base_url}/flaky-429")
            rtimeout = await crawler.fetch_url(f"{self.base_url}/flaky-timeout")
            stats = crawler.get_error_stats()

        self.assertIn("Recovered 503", r503)
        self.assertIn("Recovered 429", r429)
        self.assertIn("Recovered Timeout", rtimeout)
        self.assertEqual(self.hits["/flaky-503"], 3)
        self.assertEqual(self.hits["/flaky-429"], 2)
        self.assertEqual(self.hits["/flaky-timeout"], 2)
        self.assertEqual(stats["successful_retries"], 3)
        self.assertEqual(stats["total_retries"], 4)
        self.assertGreater(stats["avg_retry_delay"], 0.0)

    async def test_no_retry_on_404_403_and_limited_retry_on_500(self):
        strategy = RetryStrategy(
            max_retries=4,
            backoff_factor=2.0,
            base_delay=0.01,
            status_max_retries={500: 1},
        )
        async with AsyncCrawler(max_concurrent=2, retry_strategy=strategy) as crawler:
            r404 = await crawler.fetch_url(f"{self.base_url}/status/404")
            r403 = await crawler.fetch_url(f"{self.base_url}/status/403")
            r500 = await crawler.fetch_url(f"{self.base_url}/always-500")
            stats = crawler.get_error_stats()

        self.assertIsNone(r404)
        self.assertIsNone(r403)
        self.assertIsNone(r500)
        self.assertEqual(self.hits["/status/404"], 1)
        self.assertEqual(self.hits["/status/403"], 1)
        self.assertEqual(self.hits["/always-500"], 2)
        self.assertEqual(
            stats["permanent_error_urls"],
            sorted([f"{self.base_url}/status/403", f"{self.base_url}/status/404"]),
        )
        self.assertEqual(stats["errors_by_type"]["PermanentError"], 2)
        self.assertEqual(stats["errors_by_type"]["TransientError"], 2)

    async def test_circuit_breaker_blocks_domain_after_threshold(self):
        strategy = RetryStrategy(max_retries=0, base_delay=0.01)
        breaker = CircuitBreaker(failure_threshold=2, recovery_timeout=5.0)
        async with AsyncCrawler(
            max_concurrent=1,
            retry_strategy=strategy,
            circuit_breaker=breaker,
        ) as crawler:
            await crawler.fetch_url(f"{self.base_url}/always-503")
            await crawler.fetch_url(f"{self.base_url}/always-503")
            blocked = await crawler.fetch_url(f"{self.base_url}/always-503")
            stats = crawler.get_error_stats()

        self.assertIsNone(blocked)
        self.assertEqual(self.hits["/always-503"], 2)
        self.assertEqual(stats["errors_by_type"]["CircuitBreakerOpenError"], 1)
        self.assertEqual(breaker.get_state(self.base_url), "open")

    async def test_external_execute_with_retry_on_fetch_url(self):
        strategy = RetryStrategy(
            max_retries=3,
            backoff_factor=2.0,
            retry_on=[TransientError, NetworkError],
            base_delay=0.01,
            max_delay=0.1,
            timeout_multiplier=3.0,
        )
        async with AsyncCrawler(
            max_concurrent=2,
            connect_timeout=1.0,
            read_timeout=0.04,
            total_timeout=1.0,
        ) as crawler:
            result_503 = await strategy.execute_with_retry(
                crawler.fetch_url,
                f"{self.base_url}/flaky-503",
            )
            result_timeout = await strategy.execute_with_retry(
                crawler.fetch_url,
                f"{self.base_url}/flaky-timeout",
            )
            with self.assertRaises(PermanentError):
                await strategy.execute_with_retry(
                    crawler.fetch_url,
                    f"{self.base_url}/status/404",
                )

        self.assertIn("Recovered 503", result_503)
        self.assertIn("Recovered Timeout", result_timeout)
        self.assertEqual(self.hits["/flaky-503"], 3)
        self.assertEqual(self.hits["/flaky-timeout"], 2)
        self.assertEqual(self.hits["/status/404"], 1)
        stats = strategy.get_stats()
        self.assertEqual(stats["successful_retries"], 2)
        self.assertEqual(stats["permanent_error_urls"], [f"{self.base_url}/status/404"])


class BrokenStorage(DataStorage):
    async def save(self, data: dict) -> None:
        raise OSError("write denied")

    async def save_batch(self, items: list[dict]) -> None:
        raise OSError("batch write denied")

    async def read_all(self) -> list[dict]:
        return []

    async def close(self) -> None:
        pass


class AsyncCrawlerStorageTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp_dir.name)

        app = web.Application()
        app.router.add_get("/", self._handle_root)
        app.router.add_get("/p/{name}", self._handle_page)
        self.runner = web.AppRunner(app)
        await self.runner.setup()
        self.site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await self.site.start()
        port = self.site._server.sockets[0].getsockname()[1]
        self.base_url = f"http://127.0.0.1:{port}"

    async def asyncTearDown(self):
        await self.runner.cleanup()
        self.tmp_dir.cleanup()

    async def _handle_root(self, request: web.Request) -> web.Response:
        return web.Response(
            text="<html><head><title>Root</title></head><body><a href='/p/one'>1</a><a href='/p/two'>2</a></body></html>",
            content_type="text/html",
        )

    async def _handle_page(self, request: web.Request) -> web.Response:
        name = request.match_info["name"]
        return web.Response(
            text=f"<html><head><title>{name}</title></head><body>Page {name}</body></html>",
            content_type="text/html",
        )

    async def test_crawl_auto_saves_to_json_and_sqlite_batch(self):
        json_path = self.root / "out.json"
        json_storage = JSONStorage(json_path)
        async with AsyncCrawler(max_concurrent=3, max_depth=1, storage=json_storage) as crawler:
            pages = await crawler.crawl([f"{self.base_url}/"], max_pages=10)

        self.assertEqual(len(pages), 3)
        saved_json = await json_storage.read_all()
        self.assertEqual(len(saved_json), 3)
        self.assertTrue(all(r["status_code"] == 200 for r in saved_json))
        self.assertTrue(all("text/html" in r["content_type"] for r in saved_json))
        self.assertTrue(all(bool(r["crawled_at"]) for r in saved_json))

        db_path = self.root / "out.db"
        db_storage = SQLiteStorage(db_path)
        async with AsyncCrawler(
            max_concurrent=3,
            max_depth=1,
            storage=db_storage,
            storage_batch_size=2,
        ) as crawler:
            await crawler.crawl([f"{self.base_url}/"], max_pages=10)

        reopened = SQLiteStorage(db_path)
        saved_db = await reopened.read_all()
        await reopened.close()
        self.assertEqual(len(saved_db), 3)

    async def test_crawl_continues_on_storage_error(self):
        broken = BrokenStorage()
        async with AsyncCrawler(max_concurrent=2, max_depth=1, storage=broken) as crawler:
            with self.assertLogs("crawler.async_crawler", level=logging.ERROR):
                pages = await crawler.crawl([f"{self.base_url}/"], max_pages=10)
            self.assertEqual(len(pages), 3)
            self.assertEqual(crawler.storage_errors, 3)


if __name__ == "__main__":
    unittest.main()
