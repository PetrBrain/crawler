import asyncio
import sys
import time
import unittest
from pathlib import Path

import aiohttp
from aiohttp import RequestInfo
from multidict import CIMultiDict, CIMultiDictProxy
from yarl import URL

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from crawler.errors import (
    CircuitBreakerOpenError,
    NetworkError,
    ParseError,
    PermanentError,
    TransientError,
    classify_error,
)
from crawler.retry_strategy import CircuitBreaker, RetryStrategy


def _make_response_error(status: int, headers: dict[str, str] | None = None) -> aiohttp.ClientResponseError:
    url = URL("https://example.test/item")
    req_info = RequestInfo(url=url, method="GET", headers=CIMultiDictProxy(CIMultiDict()), real_url=url)
    hdrs = CIMultiDictProxy(CIMultiDict(headers or {}))
    return aiohttp.ClientResponseError(request_info=req_info, history=(), status=status, message=f"HTTP {status}", headers=hdrs)


class RetryStrategyTest(unittest.IsolatedAsyncioTestCase):
    def test_error_classification(self):
        self.assertIsInstance(classify_error(asyncio.TimeoutError(), "https://a.test"), TransientError)
        err_429 = classify_error(_make_response_error(429, {"Retry-After": "1.5"}), "https://a.test")
        self.assertIsInstance(err_429, TransientError)
        self.assertEqual(err_429.status_code, 429)
        self.assertEqual(err_429.retry_after, 1.5)

        for status in (503, 502, 504, 500):
            err = classify_error(_make_response_error(status), "https://a.test")
            self.assertIsInstance(err, TransientError)
            self.assertEqual(err.status_code, status)

        for status in (404, 403, 401, 400):
            err = classify_error(_make_response_error(status), "https://a.test")
            self.assertIsInstance(err, PermanentError)
            self.assertEqual(err.status_code, status)

        self.assertIsInstance(classify_error(aiohttp.ClientError("conn failed"), "https://a.test"), NetworkError)

    def test_invalid_init(self):
        for bad in (-1, True, 1.5, "3"):
            with self.assertRaises(ValueError):
                RetryStrategy(max_retries=bad)
        with self.assertRaises(ValueError):
            RetryStrategy(backoff_factor=0.5)
        with self.assertRaises(ValueError):
            RetryStrategy(base_delay=-1)
        with self.assertRaises(ValueError):
            RetryStrategy(timeout_multiplier=0.5)
        with self.assertRaises(ValueError):
            CircuitBreaker(failure_threshold=0)
        with self.assertRaises(ValueError):
            CircuitBreaker(recovery_timeout=0)

    def test_exponential_backoff_and_per_type_rules(self):
        strategy = RetryStrategy(
            max_retries=3,
            backoff_factor=2.0,
            base_delay=0.1,
            max_delay=1.0,
            per_type_backoff={NetworkError: 3.0},
            status_backoff_multiplier={429: 2.5},
        )
        t_err = TransientError("503", status_code=503)
        self.assertAlmostEqual(strategy.compute_delay(t_err, 0), 0.1, places=4)
        self.assertAlmostEqual(strategy.compute_delay(t_err, 1), 0.2, places=4)
        self.assertAlmostEqual(strategy.compute_delay(t_err, 2), 0.4, places=4)

        n_err = NetworkError("dns")
        self.assertAlmostEqual(strategy.compute_delay(n_err, 0), 0.1, places=4)
        self.assertAlmostEqual(strategy.compute_delay(n_err, 1), 0.3, places=4)
        self.assertAlmostEqual(strategy.compute_delay(n_err, 2), 0.9, places=4)

        rate_err = TransientError("429", status_code=429, retry_after=0.6)
        self.assertAlmostEqual(strategy.compute_delay(rate_err, 0), 0.6, places=4)

    async def test_retries_transient_and_succeeds(self):
        strategy = RetryStrategy(max_retries=3, backoff_factor=2.0, base_delay=0.02, max_delay=0.2)
        calls = 0

        async def flaky(url: str) -> str:
            nonlocal calls
            calls += 1
            if calls < 3:
                raise TransientError("Service Unavailable", url=url, status_code=503)
            return "ok"

        start = time.monotonic()
        result = await strategy.execute_with_retry(flaky, "https://example.test/a")
        elapsed = time.monotonic() - start

        self.assertEqual(result, "ok")
        self.assertEqual(calls, 3)
        self.assertGreaterEqual(elapsed, 0.05)

        stats = strategy.get_stats()
        self.assertEqual(stats["errors_by_type"]["TransientError"], 2)
        self.assertEqual(stats["total_retries"], 2)
        self.assertEqual(stats["successful_retries"], 1)
        self.assertAlmostEqual(stats["avg_retry_delay"], 0.03, places=3)

    async def test_no_retry_on_permanent_or_parse_error(self):
        strategy = RetryStrategy(max_retries=3, base_delay=0.01)
        calls = 0

        async def missing(url: str) -> str:
            nonlocal calls
            calls += 1
            raise PermanentError("Not Found", url=url, status_code=404)

        with self.assertRaises(PermanentError):
            await strategy.execute_with_retry(missing, "https://example.test/missing")

        self.assertEqual(calls, 1)
        stats = strategy.get_stats()
        self.assertEqual(stats["total_retries"], 0)
        self.assertEqual(stats["permanent_error_urls"], ["https://example.test/missing"])

        parse_calls = 0

        async def bad_parse(url: str) -> str:
            nonlocal parse_calls
            parse_calls += 1
            raise ParseError("bad html", url=url)

        with self.assertRaises(ParseError):
            await strategy.execute_with_retry(bad_parse, "https://example.test/bad")
        self.assertEqual(parse_calls, 1)

    async def test_circuit_breaker_lifecycle(self):
        breaker = CircuitBreaker(failure_threshold=2, recovery_timeout=0.06)
        domain = "https://unstable.test/page"

        self.assertEqual(breaker.get_state(domain), "closed")
        self.assertTrue(breaker.can_execute(domain))

        breaker.record_failure(domain)
        self.assertEqual(breaker.get_state(domain), "closed")
        breaker.record_failure(domain)
        self.assertEqual(breaker.get_state(domain), "open")
        self.assertFalse(breaker.can_execute(domain))

        await asyncio.sleep(0.07)
        self.assertEqual(breaker.get_state(domain), "half_open")
        self.assertTrue(breaker.can_execute(domain))

        breaker.record_success(domain)
        self.assertEqual(breaker.get_state(domain), "closed")
        stats = breaker.get_stats()
        self.assertEqual(stats["domains"]["unstable.test"]["open_count"], 1)
        self.assertEqual(stats["domains"]["unstable.test"]["failures"], 0)


if __name__ == "__main__":
    unittest.main()
